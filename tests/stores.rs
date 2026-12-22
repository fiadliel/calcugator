//! Run only via bench/stores.py, which owns the disposable databases.
#![cfg(all(feature = "postgres", feature = "redis"))]

use calcugator::{
    Bucket, Policy, QuotaStore, Usage,
    leases::{Outcome, Request, ReservationId, Status},
    postgres::{PostgresKey, PostgresStore},
    redis::{RedisConfig, RedisKey, RedisStore},
};
use diesel::{QueryableByName, sql_query, sql_types::BigInt};
use diesel_async::{
    AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection,
    pooled_connection::{AsyncDieselConnectionManager, bb8::Pool},
};
use futures::future::join_all;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::{
    alloc::System,
    borrow::Cow,
    collections::BTreeMap,
    env,
    time::{Duration, Instant},
};

#[global_allocator]
static ALLOCATOR: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const WARM: u32 = 64;
const COUNT: u32 = 1024;
const CAP: u64 = 100_000;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Payer(String, bool);

impl Bucket for Payer {
    fn policy(&self) -> Policy {
        if self.1 {
            Policy::Concurrent { capacity: 64 }
        } else {
            Policy::Allowance { capacity: CAP }
        }
    }
}

impl RedisKey for Payer {
    fn redis_key(&self) -> String {
        self.0.clone()
    }
}

impl PostgresKey for Payer {
    fn postgres_key(&self) -> Cow<'_, str> {
        self.0.as_str().into()
    }
}

trait Client: QuotaStore<Payer> {
    async fn fresh(&self, nonce: u128) -> ReservationId;
    async fn balance(&self, payer: &Payer) -> Usage;
}

impl Client for PostgresStore {
    async fn fresh(&self, nonce: u128) -> ReservationId {
        self.issue(nonce).await.unwrap()
    }
    async fn balance(&self, payer: &Payer) -> Usage {
        self.usage(payer).await.unwrap()
    }
}

impl Client for RedisStore {
    async fn fresh(&self, nonce: u128) -> ReservationId {
        self.issue(nonce).await.unwrap()
    }
    async fn balance(&self, payer: &Payer) -> Usage {
        self.usage(payer).await.unwrap()
    }
}

#[derive(Clone, Copy)]
struct Case {
    clients: u32,
    shared: bool,
    slots: bool,
}

impl Case {
    fn amounts(self, writer: u32, cost: u64) -> BTreeMap<Payer, u64> {
        let i = if self.shared { 0 } else { writer };
        let mut amounts = BTreeMap::from([(Payer(format!("credit:{i}"), false), cost)]);
        if self.slots {
            amounts.insert(Payer(format!("slot:{i}"), true), 1);
        }
        amounts
    }
}

struct Sample {
    admit: Duration,
    settle: Duration,
    full: Duration,
}

async fn writer(
    store: &impl Client,
    case: Case,
    index: u32,
    count: u32,
    base: u128,
) -> Vec<Sample> {
    let amounts = case.amounts(index, 10);
    let used = case.amounts(index, 7);
    let mut samples = Vec::with_capacity((count / case.clients) as usize);
    for i in (index..count).step_by(case.clients as usize) {
        let start = Instant::now();
        let req = Request {
            id: store.fresh(base + u128::from(i)).await,
            ttl: Duration::from_secs(30),
            amounts: amounts.clone(),
            configs: BTreeMap::new(),
        };
        assert!(matches!(
            store.reserve(&req).await.unwrap(),
            Status::Open { .. }
        ));
        let admit = start.elapsed();
        assert_eq!(store.settle(&req, &used).await.unwrap(), Outcome::Settled);
        let full = start.elapsed();
        samples.push(Sample {
            admit,
            settle: full.checked_sub(admit).unwrap(),
            full,
        });
    }
    samples
}

#[derive(QueryableByName)]
struct Size {
    #[diesel(sql_type = BigInt)]
    log_bytes: i64,
    #[diesel(sql_type = BigInt)]
    retained: i64,
}

async fn pg_size(conn: &mut AsyncPgConnection) -> Size {
    sql_query(
        "SELECT (pg_current_wal_insert_lsn() - '0/0'::pg_lsn)::bigint AS log_bytes,
        pg_total_relation_size('quota_clock') + pg_total_relation_size('quota_balance')
        + pg_total_relation_size('quota_receipt') AS retained",
    )
    .get_result(conn)
    .await
    .unwrap()
}

async fn redis_size(conn: &mut redis::aio::MultiplexedConnection, namespace: &str) -> Size {
    let info: String = redis::cmd("INFO")
        .arg("persistence")
        .query_async(conn)
        .await
        .unwrap();
    let log_bytes = info
        .lines()
        .find_map(|s| s.strip_prefix("aof_current_size:"))
        .unwrap()
        .parse()
        .unwrap();
    let mut retained = 0;
    for suffix in [
        "buckets",
        "records",
        "deadlines",
        "clock",
        "cleanup",
        "configs",
        "refs",
        "schedules",
    ] {
        let size: Option<i64> = redis::cmd("MEMORY")
            .arg("USAGE")
            .arg(format!("calcugator:{{{namespace}}}:v1:{suffix}"))
            .arg("SAMPLES")
            .arg(0)
            .query_async(conn)
            .await
            .unwrap();
        retained += size.unwrap_or_default();
    }
    Size {
        log_bytes,
        retained,
    }
}

fn percentiles(samples: &[Sample], field: fn(&Sample) -> Duration) -> String {
    let mut values: Vec<_> = samples.iter().map(field).collect();
    values.sort_unstable();
    [50, 95, 99]
        .map(|p| {
            let d = values[(p * values.len()).div_ceil(100) - 1];
            format!("{:.1}", d.as_secs_f64() * 1e6)
        })
        .join(",")
}

async fn run<C: Client>(
    clients: &[&C],
    case: Case,
    name: &str,
    round: u32,
    mut size: impl AsyncFnMut() -> Size,
) {
    let base = rand::random::<u128>() & !0xffff;
    let batch = |count, nonce| {
        join_all((0..case.clients).map(|i| writer(clients[i as usize], case, i, count, nonce)))
    };
    batch(WARM, base).await;
    let before = size().await;
    let region = Region::new(ALLOCATOR);
    let start = Instant::now();
    let results = batch(COUNT, base + u128::from(WARM)).await;
    let elapsed = start.elapsed();
    let stats = region.change();
    let after = size().await;
    let samples: Vec<_> = results.into_iter().flatten().collect();
    assert_eq!(samples.len(), COUNT as usize);
    let scopes = if case.shared { 1 } else { case.clients };
    for index in 0..scopes {
        for key in case.amounts(index, 10).keys() {
            let spent = if key.1 {
                0
            } else {
                7 * u64::from((COUNT + WARM) / scopes)
            };
            assert_eq!(
                clients[0].balance(key).await,
                Usage::Balance {
                    capacity: key.policy().capacity(),
                    spent,
                    held: 0,
                }
            );
        }
    }
    assert!(after.log_bytes > before.log_bytes);
    let per = |n: i64| n / i64::from(COUNT);
    println!(
        "csv,{name},{round},{},{},{},{:.0},{},{},{},{},{},{},{}",
        case.clients,
        if case.shared { "shared" } else { "independent" },
        if case.slots { 2 } else { 1 },
        f64::from(COUNT) / elapsed.as_secs_f64(),
        percentiles(&samples, |s| s.admit),
        percentiles(&samples, |s| s.settle),
        percentiles(&samples, |s| s.full),
        stats.allocations / COUNT as usize,
        stats.bytes_allocated / COUNT as usize,
        per(after.log_bytes - before.log_bytes),
        per(after.retained - before.retained)
    );
}

async fn postgres(case: Case, round: u32) {
    let url = env::var("BENCH_POSTGRES").unwrap();
    let mut admin = AsyncPgConnection::establish(&url).await.unwrap();
    admin.batch_execute("DO $$ BEGIN
        IF current_schema() !~ '^bench_[0-9a-f]{24}$' OR current_setting('fsync') <> 'on'
          OR current_setting('synchronous_commit') <> 'on' THEN RAISE EXCEPTION 'check benchmark setup'; END IF;
        EXECUTE format('TRUNCATE %1$I.quota_receipt, %1$I.quota_balance',current_schema());
    END $$;").await.unwrap();
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    let pool = Pool::builder()
        .max_size(case.clients)
        .min_idle(Some(case.clients))
        .build(manager)
        .await
        .unwrap();
    let store = PostgresStore::new(pool);
    run(
        &vec![&store; case.clients as usize],
        case,
        "postgres",
        round,
        async || pg_size(&mut admin).await,
    )
    .await;
}

async fn redis(case: Case, round: u32, mode: &str) {
    let url = env::var(format!("BENCH_{mode}")).unwrap();
    let namespace = format!("bench_{:032x}", rand::random::<u128>());
    let mut admin = redis::Client::open(url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let stores: Vec<_> = (0..case.clients)
        .map(|_| {
            RedisStore::new(RedisConfig {
                url: &url,
                namespace: &namespace,
            })
            .unwrap()
        })
        .collect();
    run(
        &stores.iter().collect::<Vec<_>>(),
        case,
        &format!("redis_{}", mode.to_lowercase()),
        round,
        async || redis_size(&mut admin, &namespace).await,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires dedicated databases from mise run stores:bench"]
async fn stores() {
    println!(
        "csv,backend,round,clients,scope,payers,settled_s,admit_p50_us,admit_p95_us,admit_p99_us,settle_p50_us,settle_p95_us,settle_p99_us,full_p50_us,full_p95_us,full_p99_us,allocs,alloc_bytes,log_bytes,retained_bytes"
    );
    let mut order = ["POSTGRES", "ALWAYS", "EVERYSEC"];
    for round in 1..=3 {
        for clients in [1, 4, 16] {
            for shared in [true, false] {
                if clients == 1 && !shared {
                    continue;
                }
                for slots in [false, true] {
                    let case = Case {
                        clients,
                        shared,
                        slots,
                    };
                    for backend in order {
                        if backend == "POSTGRES" {
                            postgres(case, round).await;
                        } else {
                            redis(case, round, backend).await;
                        }
                    }
                }
            }
        }
        order.rotate_left(1);
    }
}
