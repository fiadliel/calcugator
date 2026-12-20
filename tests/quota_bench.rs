//! Opt-in release probes. See bench/quota.md for workload and interpretation.
use calcugator::{Bucket, Charge, MemoryClient, Policy, Reservation};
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
    samples.sort_unstable();
    println!(
        "{label}: {} ns/op ({}–{})",
        samples[4], samples[0], samples[8]
    );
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
            let hold = block_on(client.reserve_one(Customer(id), [1])).unwrap();
            hold.dispatch([1]).unwrap();
        }
        measure(
            &format!("{count} idle allowances, tick and reserve"),
            1,
            || {
                let start = Instant::now();
                client.advance(Duration::from_secs(1)).unwrap();
                drop(block_on(client.reserve_one(Customer(count), [1])).unwrap());
                start.elapsed()
            },
        );
        assert_eq!(client.available(&Customer(0)), 99);
        assert_eq!(client.available(&Customer(count)), 100);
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
                assert_eq!(client.available(&Payer(0)), 100_000);
                elapsed
            });
        }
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

fn parallel(workers: usize, calls: usize, run: impl Fn() + Sync) -> Duration {
    let ready = Barrier::new(workers + 1);
    let start = Barrier::new(workers + 1);

    std::thread::scope(|scope| {
        let mut tasks = Vec::new();
        for _ in 0..workers {
            tasks.push(scope.spawn(|| {
                ready.wait();
                start.wait();
                for _ in 0..calls {
                    run();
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
                parallel(workers, 100_000 / workers, || dispatch(&hold))
            },
        );
        measure(&format!("{workers} workers, shared store"), 4000, || {
            let client = client();
            let elapsed = parallel(workers, 4000 / workers, || {
                let hold = reserve(&client, 4);
                dispatch(&hold);
            });
            assert_eq!(client.available(&Payer(0)), 100_000);
            elapsed
        });
    }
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

    #[tokio::test]
    #[ignore = "release timing probe with disposable CALCUGATOR_TEST_REDIS_URL"]
    async fn redis_admission() {
        let store = Arc::new(
            RedisStore::new(RedisConfig {
                url: &std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap(),
                namespace: &format!("timing_{}", rand::random::<u128>()),
            })
            .unwrap(),
        );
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
                            .available(&Payer(if index == 2 { 4 } else { 0 }))
                            .await
                            .unwrap()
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
            samples.sort_unstable();
            println!(
                "{label}: {} ns/op ({}–{})",
                samples[4], samples[0], samples[8]
            );
        }
    }
}
