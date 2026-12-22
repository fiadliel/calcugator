//! Run with mise run postgres:scale. The runner owns a disposable cluster.
#![cfg(feature = "postgres")]

use calcugator::{
    Bucket, Policy, QuotaStore, Usage,
    leases::{Outcome, Request, Status},
    postgres::{PostgresKey, PostgresStore},
};
use diesel::{
    QueryableByName, sql_query,
    sql_types::{BigInt, Text},
};
use diesel_async::{
    AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection,
    pooled_connection::{AsyncDieselConnectionManager, ManagerConfig, RecyclingMethod, bb8::Pool},
};
use futures::future::join_all;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::{
    alloc::System,
    borrow::Cow,
    cell::Cell,
    collections::BTreeMap,
    env,
    num::NonZeroUsize,
    process::{self, Command},
    time::{Duration, Instant},
};

#[path = "scale/ladder.rs"]
mod ladder;

#[global_allocator]
static ALLOCATOR: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Payer(String, bool);

impl Bucket for Payer {
    fn policy(&self) -> Policy {
        if self.1 {
            Policy::Concurrent { capacity: 128 }
        } else {
            Policy::Allowance {
                capacity: 1_000_000_000,
            }
        }
    }
}

impl PostgresKey for Payer {
    fn postgres_key(&self) -> Cow<'_, str> {
        self.0.as_str().into()
    }
}

fn charges(i: usize, cost: u64) -> BTreeMap<Payer, u64> {
    BTreeMap::from([
        (Payer(format!("allowance:{i}"), false), cost),
        (Payer(format!("slot:{i}"), true), 1),
    ])
}

#[derive(Clone, Copy)]
enum Scope {
    Fixed(usize),
    Independent,
    Skew,
}

impl Scope {
    fn label(self) -> String {
        match self {
            Self::Fixed(n) => n.to_string(),
            Self::Independent => "independent".into(),
            Self::Skew => "skew".into(),
        }
    }

    fn payer(self, writer: usize, seq: usize) -> usize {
        match self {
            Self::Independent => writer,
            Self::Fixed(n) => writer % n,
            Self::Skew => {
                // In every 300 requests per writer, 60 go to each of four
                // hot tenants and one goes to each of the other 60.
                let i = seq + 17 * writer;
                if i.is_multiple_of(5) {
                    4 + (i / 5) % 60
                } else {
                    i % 4
                }
            }
        }
    }
}

type Costs = (BTreeMap<Payer, u64>, BTreeMap<Payer, u64>);

struct Probe {
    db: AsyncPgConnection,
    pool: Pool<AsyncPgConnection>,
    store: PostgresStore,
    writers: usize,
    slots: usize,
    pids: String,
    costs: Vec<Costs>,
}

#[derive(QueryableByName)]
struct Snapshot {
    #[diesel(sql_type = BigInt)]
    wal: i64,
    #[diesel(sql_type = BigInt)]
    checkpoints: i64,
    #[diesel(sql_type = BigInt)]
    vacuums: i64,
    #[diesel(sql_type = Text)]
    pids: String,
}

#[derive(QueryableByName, Default)]
struct Activity {
    #[diesel(sql_type = BigInt)]
    active: i64,
    #[diesel(sql_type = BigInt)]
    blocked: i64,
    #[diesel(sql_type = BigInt)]
    lwlock: i64,
    #[diesel(sql_type = BigInt)]
    io: i64,
}

async fn snapshot(db: &mut AsyncPgConnection) -> Snapshot {
    sql_query("SELECT (pg_current_wal_insert_lsn() - '0/0'::pg_lsn)::bigint AS wal,
        (SELECT num_done FROM pg_stat_checkpointer) AS checkpoints,
        (SELECT autovacuum_count FROM pg_stat_user_tables WHERE relid='quota_receipt'::regclass) AS vacuums,
        string_agg(pid::text, ',' ORDER BY pid) AS pids FROM pg_stat_activity WHERE application_name='scale_writer'")
        .get_result(db).await.unwrap()
}

// Both macOS and Linux ps report cumulative process CPU in [days-][hh:]mm:ss.
fn cpu(pids: &str) -> (f64, f64) {
    let output = Command::new("ps")
        .args([
            "-p",
            &format!("{pids},{}", process::id()),
            "-o",
            "pid=,time=",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let mut server = 0.0;
    let mut client = None;
    let lines = String::from_utf8(output.stdout).unwrap();
    assert_eq!(lines.lines().count(), pids.split(',').count() + 1);
    for line in lines.lines() {
        let mut fields = line.split_whitespace();
        let pid = fields.next().unwrap().parse::<u32>().unwrap();
        let value = fields
            .next()
            .unwrap()
            .split(':')
            .fold(0.0, |t, s| t * 60.0 + s.parse::<f64>().unwrap());
        if pid == process::id() {
            client = Some(value);
        } else {
            server += value;
        }
    }
    (server, client.unwrap())
}

struct Work {
    times: Vec<Duration>,
    counts: [u64; 128],
    issued: u64,
}

async fn writer(
    store: &PostgresStore,
    costs: &[Costs],
    index: usize,
    scope: Scope,
    cached: bool,
    end: Instant,
    epoch: u64,
) -> Work {
    let mut work = Work {
        times: Vec::new(),
        counts: [0; 128],
        issued: 0,
    };
    let mut sample = None;
    while Instant::now() < end {
        let seq = work.times.len();
        let payer = scope.payer(index, seq);
        let (amounts, used) = &costs[payer];
        let nonce = (u128::from(epoch) << 64) | ((index as u128) << 48) | seq as u128;
        let start = Instant::now();
        let issued_ms = match sample {
            Some((at, ms)) if cached && start.duration_since(at) < Duration::from_secs(1) => ms,
            _ => {
                let ms = store.issue(nonce).await.unwrap().issued_ms;
                work.issued += 1;
                sample = Some((start, ms));
                ms
            }
        };
        let request = Request {
            id: calcugator::leases::ReservationId { issued_ms, nonce },
            ttl: Duration::from_secs(30),
            amounts: amounts.clone(),
            configs: BTreeMap::new(),
        };
        assert!(matches!(
            store.reserve(&request).await.unwrap(),
            Status::Open { .. }
        ));
        assert_eq!(
            store.settle(&request, used).await.unwrap(),
            Outcome::Settled
        );
        work.times.push(start.elapsed());
        work.counts[payer] += 1;
    }
    work
}

#[derive(Default)]
struct Monitor {
    samples: i64,
    busy: i64,
    activity: Activity,
}

async fn monitor(
    db: &mut AsyncPgConnection,
    pool: &Pool<AsyncPgConnection>,
    done: &Cell<bool>,
) -> Monitor {
    let mut m = Monitor::default();
    while !done.get() {
        let state = pool.state();
        m.busy += i64::from(state.connections - state.idle_connections);
        let row: Activity = sql_query(
            "SELECT count(*) AS active,
            count(*) FILTER(WHERE wait_event_type='Lock') AS blocked,
            count(*) FILTER(WHERE wait_event_type='LWLock') AS lwlock,
            count(*) FILTER(WHERE wait_event_type='IO') AS io
            FROM pg_stat_activity WHERE application_name='scale_writer' AND state='active'",
        )
        .get_result(db)
        .await
        .unwrap();
        m.samples += 1;
        m.activity.active += row.active;
        m.activity.blocked += row.blocked;
        m.activity.lwlock += row.lwlock;
        m.activity.io += row.io;
        tokio::time::sleep(Duration::from_millis(8)).await;
    }
    m
}

async fn cleanup(store: &PostgresStore, done: &Cell<bool>, enabled: bool) -> usize {
    let mut total = 0;
    let mut calls = 0;
    let mut longest = Duration::ZERO;
    while enabled && !done.get() {
        let start = Instant::now();
        let n = store.sweep(NonZeroUsize::MAX).await.unwrap();
        calls += 1;
        longest = longest.max(start.elapsed());
        total += n;
        if n < 256 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    if enabled {
        eprintln!("sweep calls={calls} removed={total} longest={longest:?}");
    }
    total
}

impl Probe {
    async fn new(writers: usize, slots: usize, spare: bool) -> Self {
        Self::with_recycling(writers, slots, spare, RecyclingMethod::Verified).await
    }

    async fn with_recycling(
        writers: usize,
        slots: usize,
        spare: bool,
        recycling: RecyclingMethod<AsyncPgConnection>,
    ) -> Self {
        let url = format!(
            "{}?options=-csearch_path%3Dscale_{slots}",
            env::var("SCALE_URL").unwrap()
        );
        let mut db = AsyncPgConnection::establish(&url).await.unwrap();
        let mut config = ManagerConfig::default();
        config.recycling_method = recycling;
        let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new_with_config(
            format!("{url}&application_name=scale_writer"),
            config,
        );
        let size = u32::try_from(writers).unwrap() + u32::from(spare);
        let pool = Pool::builder()
            .min_idle(Some(size))
            .max_size(size)
            .build(manager)
            .await
            .unwrap();
        let store = PostgresStore::new(pool.clone());
        let pids = snapshot(&mut db).await.pids;
        assert_eq!(pids.split(',').count(), size as usize);
        Self {
            db,
            pool,
            store,
            writers,
            slots,
            pids,
            costs: (0..128).map(|i| (charges(i, 10), charges(i, 7))).collect(),
        }
    }

    async fn reset(&mut self) {
        self.db.batch_execute("DO $$ BEGIN
            IF current_schema() !~ '^scale_[0-9]+$' THEN RAISE EXCEPTION 'expected disposable schema'; END IF;
            EXECUTE format('TRUNCATE %1$I.quota_receipt, %1$I.quota_balance',current_schema());
        END $$;").await.unwrap();
    }

    async fn verify(&mut self, counts: &[u64; 128], removed: usize) {
        for (i, &n) in counts.iter().enumerate().filter(|(_, n)| **n > 0) {
            for key in self.costs[i].0.keys() {
                assert_eq!(
                    self.store.usage(key).await.unwrap(),
                    Usage::Balance {
                        capacity: key.policy().capacity(),
                        spent: if key.1 { 0 } else { 7 * n },
                        held: 0,
                    }
                );
            }
        }
        let remaining = counts.iter().sum::<u64>() - u64::try_from(removed).unwrap();
        self.db
            .batch_execute(&format!(
                "DO $$ BEGIN
            IF (SELECT count(*) FROM quota_receipt WHERE phase='settle') <> {remaining}
              OR EXISTS (SELECT FROM quota_receipt WHERE phase <> 'settle')
            THEN RAISE EXCEPTION 'unexpected receipts'; END IF; END $$;"
            ))
            .await
            .unwrap();
    }
}

#[derive(Default)]
struct Totals {
    removed: usize,
    checkpoints: i64,
    vacuums: i64,
}

#[derive(Clone, Copy)]
struct Case {
    scope: Scope,
    cached: bool,
    sustained: bool,
}

impl Probe {
    fn phase(&self, case: Case) -> &'static str {
        if !case.sustained {
            "matrix"
        } else if self.store.load().is_some() {
            "limited"
        } else if self.pool.state().connections as usize > self.writers {
            "spare"
        } else {
            "sustain"
        }
    }

    async fn run(&mut self, case: Case, epoch: &mut u64) {
        self.reset().await;
        let mut totals = Totals::default();
        let mut counts = [0; 128];
        let rounds = if case.sustained { 6 } else { 3 };
        for round in 0..=rounds {
            let duration = match round {
                0 => Duration::from_millis(100),
                _ if case.sustained => Duration::from_secs(15),
                _ => Duration::from_millis(500),
            };
            *epoch += 1;
            let before = snapshot(&mut self.db).await;
            let cpu_before = cpu(&self.pids);
            let done = Cell::new(false);
            let region = Region::new(ALLOCATOR);
            let start = Instant::now();
            let end = start.checked_add(duration).unwrap();
            let workload = async {
                let results = join_all((0..self.writers).map(|i| {
                    writer(
                        &self.store,
                        &self.costs,
                        i,
                        case.scope,
                        case.cached,
                        end,
                        *epoch,
                    )
                }))
                .await;
                done.set(true);
                (results, start.elapsed(), region.change())
            };
            let ((results, elapsed, stats), m, removed) = tokio::join!(
                workload,
                monitor(&mut self.db, &self.pool, &done),
                cleanup(&self.store, &done, case.sustained)
            );
            let cpu_after = cpu(&self.pids);
            let after = snapshot(&mut self.db).await;
            assert_eq!(after.pids, self.pids);
            let mut times = Vec::new();
            let mut issued = 0;
            for work in results {
                for (n, delta) in counts.iter_mut().zip(work.counts) {
                    *n += delta;
                }
                times.extend(work.times);
                issued += work.issued;
            }
            totals.removed += removed;
            totals.checkpoints += after.checkpoints - before.checkpoints;
            totals.vacuums += after.vacuums - before.vacuums;
            if round == 0 {
                continue;
            }
            times.sort_unstable();
            let n = times.len();
            assert!(n > 0 && m.samples > 0);
            let pct = |p: usize| times[(p * n).div_ceil(100) - 1].as_secs_f64() * 1e6;
            let secs = elapsed.as_secs_f64();
            let rate = f64::from(u32::try_from(n).unwrap()) / secs;
            let activity = m.activity;
            println!(
                "csv,{},{},{},{},{},{round},{secs:.4},{n},{rate:.0},{:.1},{:.1},{:.1},{issued},{},{},{},{:.2},{:.2},{},{},{},{},{},{},{removed},{},{}",
                self.phase(case),
                self.writers,
                case.scope.label(),
                self.slots,
                if case.cached { "cached" } else { "fresh" },
                pct(50),
                pct(95),
                pct(99),
                stats.allocations / n,
                stats.bytes_allocated / n,
                after.wal - before.wal,
                (cpu_after.0 - cpu_before.0) / secs,
                (cpu_after.1 - cpu_before.1) / secs,
                m.samples,
                m.busy,
                activity.active,
                activity.blocked,
                activity.lwlock,
                activity.io,
                after.checkpoints - before.checkpoints,
                after.vacuums - before.vacuums
            );
        }
        self.verify(&counts, totals.removed).await;
        if case.sustained {
            self.report_backlog(totals.removed).await;
            assert!(totals.removed > 0 && totals.vacuums > 0 && totals.checkpoints > 0);
        }
    }
    async fn report_backlog(&mut self, removed: usize) {
        #[derive(QueryableByName)]
        struct Backlog {
            #[diesel(sql_type = BigInt)]
            overdue: i64,
        }
        let Backlog {overdue} = sql_query("SELECT count(*) AS overdue FROM quota_receipt WHERE due <= (SELECT max(observed) FROM quota_clock)")
                .get_result(&mut self.db).await.unwrap();
        eprintln!(
            "connections={} swept={} overdue={overdue}",
            self.pool.state().connections,
            removed
        );
    }
}

#[tokio::test]
#[ignore = "run via mise run postgres:scale"]
async fn scale() {
    let mode = env::var("SCALE_MODE").unwrap();
    if matches!(mode.as_str(), "ladder" | "ladder-fast") {
        return ladder::run(mode == "ladder-fast").await;
    }
    let mut epoch = 0;
    println!(
        "csv,phase,clients,scope,clock_rows,issuance,round,seconds,settled,settled_s,p50_us,p95_us,p99_us,issues,allocs,alloc_bytes,wal_bytes,backend_cores,client_cores,samples,busy,active,locks,lwlocks,io,swept,checkpoints,vacuums"
    );
    if mode == "matrix" || mode == "all" {
        for slots in [4, 1, 16, 64] {
            for writers in [1, 4, 8, 16, 32, 64, 128] {
                if slots != 4 && !matches!(writers, 16 | 64) {
                    continue;
                }
                let mut probe = Probe::new(writers, slots, false).await;
                let mut scopes = vec![Scope::Fixed(1), Scope::Independent];
                if slots == 4 {
                    scopes.push(Scope::Skew);
                    if writers == 128 {
                        scopes.extend([4, 16, 64].map(Scope::Fixed));
                    }
                }
                for scope in scopes {
                    for cached in [false, true] {
                        probe
                            .run(
                                Case {
                                    scope,
                                    cached,
                                    sustained: false,
                                },
                                &mut epoch,
                            )
                            .await;
                    }
                }
            }
        }
    }
    if mode == "limited" {
        let mut probe = Probe::new(32, 4, false).await;
        probe.store = probe
            .store
            .with_limits(calcugator::load::StoreLimits {
                foreground: 16,
                completion: 15,
                maintenance: 1,
                max_queued: 32,
                max_wait: Duration::from_secs(1),
            })
            .unwrap();
        probe
            .run(
                Case {
                    scope: Scope::Skew,
                    cached: true,
                    sustained: true,
                },
                &mut epoch,
            )
            .await;
        let load = probe.store.load().unwrap();
        eprintln!("{load:?}");
        for stats in [load.foreground, load.completion, load.maintenance] {
            assert_eq!(
                (
                    stats.in_flight,
                    stats.queued,
                    stats.rejected,
                    stats.timed_out
                ),
                (0, 0, 0, 0)
            );
        }
        return;
    }
    for kind in ["sustain", "spare"] {
        if mode != kind && mode != "all" && mode != "cleanup" {
            continue;
        }
        Probe::new(32, 4, kind == "spare")
            .await
            .run(
                Case {
                    scope: Scope::Skew,
                    cached: true,
                    sustained: true,
                },
                &mut epoch,
            )
            .await;
    }
}
