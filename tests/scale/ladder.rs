//! Closed-loop PostgreSQL controls and full operations on the same pool.
use super::*;
use calcugator::leases::ReservationId;

const COUNT: u32 = 2048;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Stage {
    Ping,
    Counter,
    Conditional,
    Pair,
    Receipt,
    Hold,
    Consume,
    Lease,
    ConsumeFresh,
    LeaseFresh,
}

#[derive(QueryableByName)]
struct ResultRow {
    #[diesel(sql_type = BigInt)]
    n: i64,
}

async fn control(probe: &Probe, stage: Stage, payer: i64, id: i64) {
    let mut conn = probe.pool.get().await.unwrap();
    let result: ResultRow = match stage {
        Stage::Ping => {
            sql_query("SELECT 1::bigint AS n")
                .get_result(&mut conn)
                .await
        }
        Stage::Counter | Stage::Conditional => {
            let query = if stage == Stage::Counter {
                "UPDATE ladder_balance SET spent=spent+7 WHERE payer=$1 RETURNING 1::bigint AS n"
            } else {
                "UPDATE ladder_balance SET spent=spent+7 WHERE payer=$1
                     AND spent+held+7<=capacity RETURNING 1::bigint AS n"
            };
            sql_query(query)
                .bind::<BigInt, _>(payer)
                .get_result(&mut conn)
                .await
        }
        Stage::Pair => {
            sql_query("SELECT ladder_charge($1,NULL,false) AS n")
                .bind::<BigInt, _>(payer)
                .get_result(&mut conn)
                .await
        }
        Stage::Receipt | Stage::Hold => {
            sql_query("SELECT ladder_charge($1,$2,$3) AS n")
                .bind::<BigInt, _>(payer)
                .bind::<BigInt, _>(id)
                .bind::<diesel::sql_types::Bool, _>(stage == Stage::Hold)
                .get_result(&mut conn)
                .await
        }
        _ => unreachable!(),
    }
    .unwrap();
    assert_eq!(result.n, 1);
    if stage == Stage::Hold {
        drop(conn);
        let done: ResultRow = sql_query("SELECT ladder_finish($1) AS n")
            .bind::<BigInt, _>(id)
            .get_result(&mut probe.pool.get().await.unwrap())
            .await
            .unwrap();
        assert_eq!(done.n, 1);
    }
}

fn costs(i: usize) -> BTreeMap<Payer, u64> {
    BTreeMap::from([
        (Payer(format!("a:{i}"), false), 7),
        (Payer(format!("b:{i}"), false), 7),
    ])
}

async fn writer(
    probe: &Probe,
    stage: Stage,
    shared: bool,
    i: usize,
    count: u32,
    base: u64,
) -> Vec<Duration> {
    let tenant = if shared { 0 } else { i };
    let payer = i64::try_from(tenant * 2).unwrap();
    let amounts = costs(tenant);
    let mut samples = Vec::with_capacity(count as usize / probe.writers);
    let mut cached = None;
    for seq in (i..count as usize).step_by(probe.writers) {
        let start = Instant::now();
        let nonce = u128::from(base) + seq as u128;
        match stage {
            Stage::Consume | Stage::Lease | Stage::ConsumeFresh | Stage::LeaseFresh => {
                let issued_ms = match cached {
                    Some((at, ms))
                        if matches!(stage, Stage::Consume | Stage::Lease)
                            && start.duration_since(at) < Duration::from_secs(1) =>
                    {
                        ms
                    }
                    _ => {
                        let ms = probe.store.issue(nonce).await.unwrap().issued_ms;
                        cached = Some((start, ms));
                        ms
                    }
                };
                let id = ReservationId { issued_ms, nonce };
                if matches!(stage, Stage::Consume | Stage::ConsumeFresh) {
                    probe.store.consume(id, &amounts).await.unwrap();
                } else {
                    let request = Request {
                        id,
                        ttl: Duration::from_secs(30),
                        amounts: amounts.clone(),
                        configs: BTreeMap::new(),
                    };
                    assert!(matches!(
                        probe.store.reserve(&request).await.unwrap(),
                        Status::Open { .. }
                    ));
                    assert_eq!(
                        probe.store.settle(&request, &amounts).await.unwrap(),
                        Outcome::Settled
                    );
                }
            }
            _ => control(probe, stage, payer, i64::try_from(nonce).unwrap()).await,
        }
        samples.push(start.elapsed());
    }
    samples
}

async fn verify(probe: &mut Probe, stage: Stage, tenants: usize, count: u32) {
    let expected = 7 * u64::from(count) / u64::try_from(tenants).unwrap();
    if matches!(
        stage,
        Stage::Consume | Stage::ConsumeFresh | Stage::Lease | Stage::LeaseFresh
    ) {
        for i in 0..tenants {
            for key in costs(i).keys() {
                assert_eq!(
                    probe.store.usage(key).await.unwrap(),
                    Usage::Balance {
                        capacity: key.policy().capacity(),
                        spent: expected,
                        held: 0,
                    }
                );
            }
        }
        let phase = if matches!(stage, Stage::Consume | Stage::ConsumeFresh) {
            "consume"
        } else {
            "settle"
        };
        probe
            .db
            .batch_execute(&format!(
                "DO $$ BEGIN
            IF (SELECT count(*) FROM quota_receipt WHERE phase='{phase}') <> {count}
                OR EXISTS (SELECT FROM quota_receipt WHERE phase<>'{phase}')
            THEN RAISE EXCEPTION 'receipt count'; END IF; END $$;"
            ))
            .await
            .unwrap();
    } else {
        let even = if stage == Stage::Ping { 0 } else { expected };
        let odd = if matches!(stage, Stage::Pair | Stage::Receipt | Stage::Hold) {
            expected
        } else {
            0
        };
        let receipts = if matches!(stage, Stage::Receipt | Stage::Hold) {
            count
        } else {
            0
        };
        probe
            .db
            .batch_execute(&format!(
                "DO $$ BEGIN
            IF EXISTS (SELECT FROM ladder_balance WHERE held<>0 OR
                       spent<>CASE WHEN payer%2=0 THEN {even} ELSE {odd} END)
                OR (SELECT count(*) FROM ladder_receipt) <> {receipts}
                OR EXISTS (SELECT FROM ladder_receipt WHERE NOT settled)
            THEN RAISE EXCEPTION 'control accounting'; END IF; END $$;"
            ))
            .await
            .unwrap();
    }
}

async fn measure(probe: &mut Probe, stage: Stage, shared: bool, round: u32, base: u64) {
    let tenants = if shared { 1 } else { probe.writers };
    probe.reset().await;
    probe
        .db
        .batch_execute(&format!(
            "TRUNCATE ladder_balance,ladder_receipt;
        INSERT INTO ladder_balance(payer) SELECT generate_series(0,{});",
            2 * tenants - 1
        ))
        .await
        .unwrap();
    join_all((0..probe.writers).map(|i| writer(probe, stage, shared, i, 128, base))).await;
    let before = snapshot(&mut probe.db).await;
    let region = Region::new(ALLOCATOR);
    let start = Instant::now();
    let results =
        join_all((0..probe.writers).map(|i| writer(probe, stage, shared, i, COUNT, base + 128)))
            .await;
    let elapsed = start.elapsed().as_secs_f64();
    let stats = region.change();
    let after = snapshot(&mut probe.db).await;
    let mut samples: Vec<_> = results.into_iter().flatten().collect();
    samples.sort_unstable();
    assert_eq!(samples.len(), COUNT as usize);
    verify(probe, stage, tenants, COUNT + 128).await;
    let pct = |p: usize| samples[(p * samples.len()).div_ceil(100) - 1].as_secs_f64() * 1e6;
    println!(
        "csv,{stage:?},{},{},{round},{:.0},{:.1},{:.1},{:.1},{},{},{}",
        probe.writers,
        if shared { "shared" } else { "independent" },
        f64::from(COUNT) / elapsed,
        pct(50),
        pct(95),
        pct(99),
        stats.allocations / COUNT as usize,
        stats.bytes_allocated / COUNT as usize,
        (after.wal - before.wal) / i64::from(COUNT)
    );
}

pub(super) async fn run(fast: bool) {
    let mut stages = [
        Stage::Ping,
        Stage::Counter,
        Stage::Conditional,
        Stage::Pair,
        Stage::Receipt,
        Stage::Hold,
        Stage::Consume,
        Stage::Lease,
        Stage::ConsumeFresh,
        Stage::LeaseFresh,
    ];
    let mut base = 0;
    println!(
        "csv,stage,writers,scope,round,operations_s,p50_us,p95_us,p99_us,allocs,alloc_bytes,wal_bytes"
    );
    for writers in [1, 16, 32] {
        let recycling = if fast {
            RecyclingMethod::Fast
        } else {
            RecyclingMethod::Verified
        };
        let mut probe = Probe::with_recycling(writers, 4, false, recycling).await;
        if writers == 1 {
            probe
                .db
                .batch_execute(include_str!("ladder.sql"))
                .await
                .unwrap();
        }
        for round in 1..=3 {
            for shared in [true, false] {
                if writers == 1 && !shared {
                    continue;
                }
                for stage in stages {
                    measure(&mut probe, stage, shared, round, base).await;
                    base += u64::from(COUNT + 128);
                }
            }
            stages.rotate_left(3);
        }
    }
}
