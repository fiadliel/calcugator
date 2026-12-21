//! Opt-in release probes. See bench/quota.md for workload and interpretation.
use calcugator::{Bucket, Charge, MemoryClient, Policy, QuotaReporter, Reservation, Telemetry};
use futures::executor::block_on;
use std::{
    collections::BTreeMap,
    hint::black_box,
    sync::Barrier,
    time::{Duration, Instant},
};

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct Payer(u8);

impl Bucket for Payer {
    fn policy(&self) -> Policy {
        Policy::Allowance { capacity: 100_000 }
    }
}

fn charges(payers: u8) -> BTreeMap<Payer, u64> {
    (0..payers).map(|i| (Payer(i), 100)).collect()
}

fn client() -> MemoryClient<Payer> {
    MemoryClient::new(|_| Charge::Meter(0))
}

fn reserve(client: &MemoryClient<Payer>, payers: u8) -> Reservation<Payer, 1> {
    block_on(client.reserve(charges(payers), [100])).unwrap()
}

fn dispatch(hold: &Reservation<Payer, 1>) {
    hold.dispatch([black_box(1)])
        .unwrap()
        .finish([black_box(0)])
        .unwrap();
}

fn measure(label: &str, count: u128, mut round: impl FnMut() -> Duration) {
    black_box(round());
    let mut samples = [(); 9].map(|()| round().as_nanos() / count);
    print_samples(label, &mut samples);
}

fn print_samples(label: &str, samples: &mut [u128]) {
    samples.sort_unstable();
    println!(
        "{label}: {} ns/op ({}–{})",
        samples[4], samples[0], samples[8]
    );
}

#[test]
#[ignore = "release timing probe"]
fn memory_reporting() {
    let client = client();
    let _hold = reserve(&client, 32);
    for n in [1, 4, 32] {
        let keys: Vec<_> = (0..n).map(Payer).collect();
        for batch in [false, true] {
            let mode = if batch { "report" } else { "serial usage" };
            measure(&format!("Memory {mode}, {n} payers"), 5000, || {
                let start = Instant::now();
                for _ in 0..5000 {
                    if batch {
                        black_box(block_on(client.report(&keys)).unwrap());
                    } else {
                        for key in &keys {
                            black_box(client.usage(key).unwrap());
                        }
                    }
                }
                start.elapsed()
            });
        }
    }
}

#[test]
#[ignore = "release timing probe"]
fn memory_telemetry() {
    let (queue, events) = Telemetry::channel(16_384.try_into().unwrap());
    let (full, _undrained) = Telemetry::channel(std::num::NonZeroUsize::MIN);
    let clients = [
        client(),
        client().with_telemetry(queue.clone()),
        client().with_telemetry(full.clone()),
    ];
    let mut samples = [[0; 9]; 3];
    for round in 0..10 {
        let before = full.dropped();
        for offset in 0..3 {
            let index = (round + offset) % 3;
            let client = &clients[index];
            let start = Instant::now();
            for _ in 0..2000 {
                dispatch(&reserve(client, 4));
            }
            if round > 0 {
                samples[index][round - 1] = start.elapsed().as_nanos() / 2000;
            }
        }
        assert_eq!(queue.dropped(), 0);
        assert!(events.try_iter().count() > 0);
        assert!(full.dropped() > before);
    }
    for (mode, mut times) in ["off", "enqueue", "full"].into_iter().zip(samples) {
        print_samples(&format!("Telemetry {mode}, 4 payers"), &mut times);
    }
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct Customer(u32);

impl Bucket for Customer {
    fn policy(&self) -> Policy {
        Policy::Allowance { capacity: 100 }
    }
}

#[test]
#[ignore = "release timing probe"]
fn idle_allowances() {
    for count in [1_000, 100_000, 1_000_000] {
        let client = MemoryClient::manual(|_| Charge::Meter(0));
        for id in 0..count {
            let hold = block_on(client.reserve_one(Customer(id), 1)).unwrap();
            hold.dispatch([1]).unwrap();
        }
        measure(
            &format!("{count} idle allowances, tick and reserve"),
            1,
            || {
                let start = Instant::now();
                client.advance(Duration::from_secs(1)).unwrap();
                drop(block_on(client.reserve_one(Customer(count), 1)).unwrap());
                start.elapsed()
            },
        );
        assert_eq!(client.usage(&Customer(0)).unwrap().available(), 99);
        assert_eq!(client.usage(&Customer(count)).unwrap().available(), 100);
    }
}

#[test]
#[ignore = "release timing probe"]
fn memory_accounting() {
    for payers in [1, 4] {
        for calls in [0, 1, 10, 100] {
            measure(&format!("{payers} payers, {calls} calls"), 2000, || {
                let client = client();
                let start = Instant::now();
                for _ in 0..2000 {
                    let hold = reserve(&client, payers);
                    for _ in 0..calls {
                        dispatch(&hold);
                    }
                }
                let elapsed = start.elapsed();
                assert_eq!(client.usage(&Payer(0)).unwrap().available(), 100_000);
                elapsed
            });
        }
    }
}

#[test]
#[ignore = "release timing probe"]
fn memory_phases() {
    // Time blocks of holds to amortize clock reads. Keep the same live set for each phase.
    const BATCH: usize = 64;
    const BLOCKS: usize = 100;
    for payers in [1, 4] {
        let client = client();
        let mut holds = Vec::with_capacity(BATCH);
        let mut admission = [0; 9];
        let mut settlement = [0; 9];
        for round in 0..10 {
            let mut opening = Duration::ZERO;
            let mut closing = Duration::ZERO;
            for _ in 0..BLOCKS {
                let start = Instant::now();
                for _ in 0..BATCH {
                    holds.push(reserve(&client, payers));
                }
                opening += start.elapsed();
                let start = Instant::now();
                holds.clear();
                closing += start.elapsed();
            }
            if round > 0 {
                let count = (BLOCKS * BATCH) as u128;
                admission[round - 1] = opening.as_nanos() / count;
                settlement[round - 1] = closing.as_nanos() / count;
            }
            assert_eq!(client.usage(&Payer(0)).unwrap().available(), 100_000);
        }
        print_samples(&format!("Memory admit {payers}"), &mut admission);
        print_samples(&format!("Memory drop {payers}"), &mut settlement);
    }
}

#[test]
#[ignore = "release timing probe"]
fn revision_cost() {
    use calcugator::BucketConfig;
    for payers in [1, 4] {
        for published in [false, true] {
            let client = client();
            let mut plans = BTreeMap::new();
            if published {
                for key in charges(payers).into_keys() {
                    let plan = BucketConfig {
                        revision: 1,
                        policy: key.policy(),
                        charge: Charge::Meter(0),
                    };
                    client.publish(key.clone(), plan).unwrap();
                    plans.insert(key, plan);
                }
            }
            measure(
                &format!("{payers} payers, published={published}"),
                10000,
                || {
                    let start = Instant::now();
                    for _ in 0..10000 {
                        let hold = if published {
                            block_on(client.reserve_configured(
                                charges(payers),
                                [100],
                                plans.clone(),
                            ))
                            .unwrap()
                        } else {
                            reserve(&client, payers)
                        };
                        dispatch(&hold);
                    }
                    start.elapsed()
                },
            );
        }
    }
}

fn parallel(workers: usize, calls: usize, run: impl Fn(usize) + Sync) -> Duration {
    let ready = Barrier::new(workers + 1);
    let start = Barrier::new(workers + 1);

    std::thread::scope(|scope| {
        let mut tasks = Vec::new();
        let (ready, start, run) = (&ready, &start, &run);
        for worker in 0..workers {
            tasks.push(scope.spawn(move || {
                ready.wait();
                start.wait();
                for _ in 0..calls {
                    run(worker);
                }
            }));
        }
        ready.wait();
        let now = Instant::now();
        start.wait();
        for task in tasks {
            task.join().unwrap();
        }
        now.elapsed()
    })
}

#[test]
#[ignore = "release timing probe"]
fn contention() {
    for workers in [1, 4] {
        measure(
            &format!("{workers} workers, shared reservation"),
            100_000,
            || {
                let client = client();
                let hold = reserve(&client, 1);
                parallel(workers, 100_000 / workers, |_| dispatch(&hold))
            },
        );
        for (label, disjoint, separate) in [
            ("shared payers", false, false),
            ("disjoint payers", true, false),
            ("disjoint payers, separate clients", true, true),
        ] {
            measure(&format!("{workers} workers, {label}"), 40_000, || {
                let clients: Vec<_> = (0..workers).map(|_| client()).collect();
                let assignments: Vec<_> = (0..workers)
                    .map(|worker| {
                        let client = &clients[if separate { worker } else { 0 }];
                        let first = if disjoint {
                            u8::try_from(worker * 4).unwrap()
                        } else {
                            0
                        };
                        (client, first)
                    })
                    .collect();
                let elapsed = parallel(workers, 40_000 / workers, |worker| {
                    let (client, first) = assignments[worker];
                    let amounts = (first..first + 4).map(|i| (Payer(i), 100)).collect();
                    let hold = block_on(client.reserve(amounts, [100])).unwrap();
                    dispatch(&hold);
                });
                for (client, first) in assignments {
                    for i in first..first + 4 {
                        assert_eq!(client.usage(&Payer(i)).unwrap().available(), 100_000);
                    }
                }
                elapsed
            });
        }
    }
}

#[cfg(feature = "shadow")]
async fn shadow_cost(
    label: &str,
    live: std::sync::Arc<impl calcugator::QuotaClient<Payer>>,
    count: usize,
) {
    use calcugator::{QuotaClient, ShadowClient};

    async fn run(client: &impl QuotaClient<Payer>, count: usize) -> u128 {
        let start = Instant::now();
        for _ in 0..count {
            let hold = client.reserve(charges(4), [100]).await.unwrap();
            dispatch(&hold);
        }
        start.elapsed().as_nanos() / count as u128
    }

    let mut samples = [[0; 9]; 2];
    for round in 0..10 {
        for index in [round % 2, 1 - round % 2] {
            let time = if index == 0 {
                run(&*live, count).await
            } else {
                // Even a completely stalled worker can buffer this round.
                let (events, receiver) = Telemetry::channel(count.try_into().unwrap());
                let shadow = ShadowClient::new(
                    live.clone(),
                    client(),
                    |key, _| (key.clone(), None),
                    (2 * count).try_into().unwrap(),
                    events,
                )
                .unwrap();
                let elapsed = run(&shadow, count).await;
                drop(shadow);
                // Drain outside the timed interval. Reject partial coverage.
                let mut seen = 0;
                for event in receiver {
                    assert_eq!(event.name, "shadow_allowed");
                    seen += 1;
                }
                assert_eq!(seen, count);
                elapsed
            };
            if round > 0 {
                samples[index][round - 1] = time;
            }
        }
    }
    for (mode, mut times) in ["direct", "shadow"].into_iter().zip(samples) {
        print_samples(&format!("{label} {mode}, 4 payers"), &mut times);
    }
}

#[cfg(feature = "shadow")]
#[tokio::test]
#[ignore = "release timing probe"]
async fn memory_shadow_cost() {
    shadow_cost("Memory", std::sync::Arc::new(client()), 2_000).await;
}

#[cfg(feature = "redis")]
mod remote {
    use super::*;
    use calcugator::redis::{RedisClient, RedisConfig, RedisKey, RedisStore};
    use std::sync::Arc;

    impl RedisKey for Payer {
        fn redis_key(&self) -> String {
            self.0.to_string()
        }
    }

    #[cfg(feature = "shadow")]
    #[tokio::test]
    #[ignore = "release timing probe with disposable CALCUGATOR_TEST_REDIS_URL"]
    async fn redis_shadow_cost() {
        let live = Arc::new(
            RedisClient::new(store(), Duration::from_secs(10), |_| Charge::Meter(0)).unwrap(),
        );
        shadow_cost("Redis", live.clone(), 200).await;
        live.shutdown().await;
    }

    #[tokio::test]
    #[ignore = "release timing probe with disposable CALCUGATOR_TEST_REDIS_URL"]
    async fn handle_dispatch() {
        let memory = client();
        let remote =
            RedisClient::new(store(), Duration::from_secs(60), |_| Charge::Meter(0)).unwrap();
        let local = memory.reserve(charges(4), [100]).await.unwrap();
        let shared = remote.reserve(charges(4), [100]).await.unwrap();
        for (label, hold) in [("Memory dispatch", &local), ("Redis dispatch", &shared)] {
            measure(label, 200_000, || {
                let start = Instant::now();
                for _ in 0..200_000 {
                    dispatch(hold);
                }
                start.elapsed()
            });
            measure(&format!("{label}, 4 workers"), 100_000, || {
                parallel(4, 25_000, |_| dispatch(hold))
            });
        }
        drop(shared);
        remote.shutdown().await;
    }

    #[tokio::test]
    #[ignore = "release timing probe with disposable CALCUGATOR_TEST_REDIS_URL"]
    async fn heartbeat_cost() {
        let memory = client();
        let remote =
            RedisClient::new(store(), Duration::from_secs(60), |_| Charge::Meter(0)).unwrap();
        let local = memory.reserve(charges(4), [100]).await.unwrap();
        let shared = remote.reserve(charges(4), [100]).await.unwrap();
        for (label, hold, calls) in [
            ("Memory renew", &local, 10_000_u64),
            ("Redis renew", &shared, 100),
        ] {
            let mut samples = [0; 9];
            let mut target = Duration::from_secs(120);
            for round in 0..10 {
                let start = Instant::now();
                for _ in 0..calls {
                    target += Duration::from_millis(1);
                    black_box(hold.renew(target).await.unwrap());
                }
                if round > 0 {
                    samples[round - 1] = start.elapsed().as_nanos() / u128::from(calls);
                }
            }
            print_samples(label, &mut samples);
        }
        drop(shared);
        remote.shutdown().await;
    }

    #[tokio::test]
    #[ignore = "release timing probe with disposable CALCUGATOR_TEST_REDIS_URL"]
    async fn redis_reporting() {
        let store = store();
        let client =
            RedisClient::new(store, Duration::from_secs(60), |_| Charge::Meter(0)).unwrap();
        let _hold = client.reserve(charges(32), [100]).await.unwrap();
        for n in [1, 4, 32] {
            let keys: Vec<_> = (0..n).map(Payer).collect();
            let mut samples = [[0; 9]; 2];
            for round in 0..10 {
                for index in [round % 2, 1 - round % 2] {
                    let start = Instant::now();
                    for _ in 0..50 {
                        if index == 1 {
                            black_box(client.report(&keys).await.unwrap());
                        } else {
                            for key in &keys {
                                black_box(client.usage(key).await.unwrap());
                            }
                        }
                    }
                    if round > 0 {
                        samples[index][round - 1] = start.elapsed().as_nanos() / 50;
                    }
                }
            }
            for (mode, mut times) in ["serial usage", "report"].into_iter().zip(samples) {
                print_samples(&format!("Redis {mode}, {n} payers"), &mut times);
            }
        }
    }

    fn store() -> Arc<RedisStore> {
        Arc::new(
            RedisStore::new(RedisConfig {
                url: &std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap(),
                namespace: &format!("timing_{}", rand::random::<u128>()),
            })
            .unwrap(),
        )
    }

    #[tokio::test]
    #[ignore = "release timing probe with disposable CALCUGATOR_TEST_REDIS_URL"]
    async fn redis_admission() {
        let store = store();
        let make_client = || {
            RedisClient::new(store.clone(), Duration::from_secs(10), |_| Charge::Meter(0)).unwrap()
        };
        let client = make_client();
        let mut plans = BTreeMap::new();
        for key in (4..8).map(Payer) {
            let plan = calcugator::BucketConfig {
                revision: 1,
                policy: key.policy(),
                charge: Charge::Meter(0),
            };
            client.publish(key.clone(), plan).await.unwrap();
            plans.insert(key, plan);
        }
        let mut configured = Vec::new();
        let mut issue = Vec::new();
        let mut cold = Vec::new();
        let mut warm = Vec::new();
        for round in 0..10 {
            let mut issue_time = Duration::ZERO;
            let mut totals = [Duration::ZERO; 3];
            for i in 0..50 {
                let start = Instant::now();
                black_box(store.issue(rand::random()).await.unwrap());
                issue_time += start.elapsed();
                let fresh = make_client();
                let clients = [&fresh, &client, &client];
                for index in [i % 3, (i + 1) % 3, (i + 2) % 3] {
                    let start = Instant::now();
                    let hold = if index == 2 {
                        let amounts = (4..8).map(|id| (Payer(id), 100)).collect();
                        client
                            .reserve_configured(amounts, [100], plans.clone())
                            .await
                            .unwrap()
                    } else {
                        clients[index].reserve(charges(4), [100]).await.unwrap()
                    };
                    totals[index] += start.elapsed();
                    drop(hold);
                    tokio::time::timeout(Duration::from_secs(2), async {
                        while store
                            .usage(&Payer(if index == 2 { 4 } else { 0 }))
                            .await
                            .unwrap()
                            .available()
                            != 100_000
                        {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .unwrap();
                }
            }
            if round > 0 {
                issue.push(issue_time.as_nanos() / 50);
                cold.push(totals[0].as_nanos() / 50);
                warm.push(totals[1].as_nanos() / 50);
                configured.push(totals[2].as_nanos() / 50);
            }
        }
        for (label, mut samples) in [
            ("Redis issue", issue),
            ("Fresh client", cold),
            ("Reused client", warm),
            ("Reused client, published", configured),
        ] {
            print_samples(label, &mut samples);
        }
    }
}
