//! Opt-in session storage and admission probe. Run serially. See bench/quota.md.
use calcugator::{
    Bucket, MemoryStore, Policy, QuotaAdmin, QuotaStore,
    leases::{Outcome, REPLAY_WINDOW, Request, ReservationId, Status},
};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::{
    alloc::System,
    collections::BTreeMap,
    num::NonZeroUsize,
    time::{Duration, Instant},
};

#[global_allocator]
static ALLOCATOR: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const SESSIONS: usize = 100_000;
const COHORT: usize = 10_000;
const STEP_MS: u64 = 20_000;
const WINDOW_STEPS: usize = 3;

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Session {
    id: usize,
    cutoff: u64,
}

impl Bucket for Session {
    fn policy(&self) -> Policy {
        Policy::Grant {
            capacity: 10,
            create_before_ms: self.cutoff,
        }
    }
}

async fn admit(
    store: &(impl QuotaStore<Session> + QuotaAdmin<Session>),
    issued_ms: u64,
    id: usize,
) -> Duration {
    let key = Session {
        id,
        cutoff: issued_ms + 10_000,
    };
    store.create_grant(key).await.unwrap();
    let request = Request {
        id: ReservationId {
            issued_ms,
            nonce: id as u128,
        },
        ttl: Duration::from_secs(5),
        amounts: BTreeMap::from([(key, 3)]),
        configs: BTreeMap::new(),
    };
    let start = Instant::now();
    let status = store.reserve(&request).await.unwrap();
    let elapsed = start.elapsed();
    assert!(matches!(status, Status::Open { .. }));
    assert_eq!(
        store.settle(&request, &BTreeMap::from([(key, 2)])).await,
        Ok(Outcome::Settled)
    );
    store.close_allowance(key).await.unwrap();
    elapsed
}

async fn sweep(store: &impl QuotaStore<Session>) -> (usize, Duration) {
    let batch = NonZeroUsize::new(256).unwrap();
    let start = Instant::now();
    let mut total = 0;
    loop {
        let n = store.sweep(batch).await.unwrap();
        total += n;
        assert!(total <= 2 * SESSIONS, "cleanup stalled");
        if n < batch.get() {
            return (total, start.elapsed());
        }
    }
}

fn percentiles(samples: &mut [Duration]) -> (u128, u128) {
    samples.sort_unstable();
    (
        samples[samples.len() / 2].as_nanos(),
        samples[samples.len() * 95 / 100].as_nanos(),
    )
}

async fn run(
    store: &(impl QuotaStore<Session> + QuotaAdmin<Session>),
    cohort: usize,
    epoch: u64,
    mut set_clock: impl AsyncFnMut(u64),
    mut storage: impl AsyncFnMut(usize) -> usize,
) {
    assert_eq!(
        REPLAY_WINDOW.as_millis(),
        u128::from(STEP_MS) * WINDOW_STEPS as u128
    );
    let groups = SESSIONS / cohort;
    let mut samples = Vec::with_capacity(SESSIONS);
    let mut checkpoints = Vec::with_capacity(groups + WINDOW_STEPS);
    let mut swept = 0;
    let mut sweeping = Duration::ZERO;
    // Exclude the timing buffers and empty store. Sample between operations.
    let baseline = storage(0).await;
    for step in 0..groups + WINDOW_STEPS {
        let now = epoch + u64::try_from(step).unwrap() * STEP_MS;
        set_clock(now).await;
        let (entries, elapsed) = sweep(store).await;
        swept += entries;
        sweeping += elapsed;
        if step < groups {
            for id in step * cohort..(step + 1) * cohort {
                samples.push(admit(store, now, id).await);
            }
        }
        let expired = (step + 1).saturating_sub(WINDOW_STEPS);
        let retained = ((step + 1).min(groups) - expired) * cohort;
        checkpoints.push(storage(retained).await.checked_sub(baseline).unwrap());
    }
    // Each marker was checked before its receipt expired. The last receipt
    // should remove the grant without scheduling a third sweep entry.
    assert_eq!(swept, 2 * SESSIONS);
    assert!(checkpoints.last().unwrap() < &65_536);
    let first = percentiles(&mut samples[..COHORT]);
    let last = percentiles(&mut samples[SESSIONS - COHORT..]);
    let overall = percentiles(&mut samples);
    println!("cohort={cohort} bytes={checkpoints:?}");
    println!("reserve ns (p50,p95) first={first:?} last={last:?} overall={overall:?}");
    println!(
        "{swept} entries in {sweeping:?}, {} entries/s",
        swept as u128 * 1_000_000_000 / sweeping.as_nanos()
    );
}

#[test]
#[ignore = "release storage probe, requires --test-threads=1"]
fn memory_churn() {
    futures::executor::block_on(async {
        for cohort in [SESSIONS, COHORT] {
            let lifetime = Region::new(ALLOCATOR);
            let store = MemoryStore::default();
            let region = Region::new(ALLOCATOR);
            let mut last = 0;
            run(
                &store,
                cohort,
                0,
                async |now| {
                    store.advance(Duration::from_millis(now - last)).unwrap();
                    last = now;
                },
                async |_| {
                    let stats = region.change();
                    stats.bytes_allocated - stats.bytes_deallocated
                },
            )
            .await;
            drop(store);
            let stats = lifetime.change();
            assert_eq!(stats.bytes_allocated, stats.bytes_deallocated);
        }
    });
}

#[cfg(feature = "redis")]
mod remote {
    use super::*;
    use calcugator::redis::{RedisConfig, RedisKey, RedisStore};

    impl RedisKey for Session {
        fn redis_key(&self) -> String {
            format!("session:{:06}:{}", self.id, self.cutoff)
        }
    }

    async fn storage(
        conn: &mut redis::aio::MultiplexedConnection,
        prefix: &str,
        retained: usize,
    ) -> usize {
        let mut bytes = 0;
        for suffix in [
            "buckets",
            "configs",
            "refs",
            "records",
            "deadlines",
            "cleanup",
        ] {
            let key = format!("{prefix}:{suffix}");
            if matches!(suffix, "buckets" | "configs" | "refs" | "records") {
                let count: usize = redis::cmd("HLEN")
                    .arg(&key)
                    .query_async(conn)
                    .await
                    .unwrap();
                assert_eq!(count, retained, "{suffix}");
            }
            let size: Option<usize> = redis::cmd("MEMORY")
                .arg("USAGE")
                .arg(&key)
                .arg("SAMPLES")
                .arg(0)
                .query_async(conn)
                .await
                .unwrap();
            if retained == 0 {
                assert_eq!(size, None, "{suffix}");
            }
            bytes += size.unwrap_or_default();
        }
        bytes
    }

    #[tokio::test]
    #[ignore = "release storage probe, requires disposable CALCUGATOR_TEST_REDIS_URL"]
    async fn redis_churn() {
        let url = std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap();
        let mut conn = redis::Client::open(url.as_str())
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        for cohort in [SESSIONS, COHORT] {
            let namespace = format!("churn_{}", rand::random::<u128>());
            let store = RedisStore::new(RedisConfig {
                url: &url,
                namespace: &namespace,
            })
            .unwrap();
            let prefix = format!("calcugator:{{{namespace}}}:v1");
            // Only touch this run's private namespace. Keep ahead of wall time
            // so that no creation or receipt expires during a cohort.
            let epoch = store.issue(0).await.unwrap().issued_ms + 3_600_000;
            let mut clock = conn.clone();
            run(
                &store,
                cohort,
                epoch,
                async |now| {
                    redis::cmd("SET")
                        .arg(format!("{prefix}:clock"))
                        .arg(now)
                        .query_async::<()>(&mut clock)
                        .await
                        .unwrap();
                },
                async |retained| storage(&mut conn, &prefix, retained).await,
            )
            .await;
        }
    }
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Visitor(usize);

impl Bucket for Visitor {
    fn policy(&self) -> Policy {
        Policy::TokenBucket {
            capacity: 1,
            refill_per_sec: 1,
        }
    }
}

#[test]
#[ignore = "release storage probe, requires --test-threads=1"]
fn rotating_payers() {
    use calcugator::{Charge, MemoryClient};
    const ROUNDS: usize = 20;
    futures::executor::block_on(async {
        let client = MemoryClient::manual(|_| Charge::Meter(0));
        let mut samples = Vec::with_capacity(COHORT * ROUNDS);
        let mut retained = [0; ROUNDS];
        let region = Region::new(ALLOCATOR);
        let bytes = || {
            let stats = region.change();
            stats.bytes_allocated - stats.bytes_deallocated
        };
        for (round, checkpoint) in retained.iter_mut().enumerate() {
            client.advance(Duration::from_secs(1)).unwrap();
            for offset in 0..COHORT {
                let key = Visitor(round * COHORT + offset);
                let before = Instant::now();
                let hold = client.reserve_one(key, 1).await.unwrap();
                samples.push(before.elapsed());
                hold.dispatch([1]).unwrap();
            }
            *checkpoint = bytes();
            assert_eq!(
                client.usage(&Visitor(round * COHORT)).unwrap().available(),
                0
            );
        }
        // Elapsed time makes every payer eligible, but cleanup has a per-call budget.
        client.advance(Duration::from_secs(1)).unwrap();
        let idle = bytes();
        assert_eq!(client.usage(&Visitor(0)).unwrap().available(), 1);
        for _ in 0..COHORT {
            drop(client.reserve_one(Visitor(usize::MAX), 1).await.unwrap());
        }
        let drained = bytes();
        assert!(drained < 65_536, "retained {drained} bytes after cleanup");
        assert!(
            retained[ROUNDS - 1] < retained[0] * 2,
            "growth: {retained:?}"
        );
        println!("rotating payers: retained bytes {retained:?}, idle {idle}, drained {drained}");
        samples.sort_unstable();
        let ns = [50, 95, 99].map(|p| samples[(samples.len() * p).div_ceil(100) - 1].as_nanos());
        println!("{} admissions p50/95/99 ns {ns:?}", samples.len());
    });
}
