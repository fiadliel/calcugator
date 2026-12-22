//! Opt-in multi-connection Redis probe. See bench/contention.md.
#![cfg(feature = "redis")]

use calcugator::{
    Bucket, Policy, Precision, QuotaStore, Recovery, ReserveError, Usage,
    leases::{Outcome, Request, Status},
    redis::{RedisConfig, RedisKey, RedisStore},
};
use futures::future::join_all;
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

const BASE: u64 = 4_000_000_000_000;
const ATTEMPTS: u64 = 2048;
const ROUNDS: u64 = 3;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Payer {
    index: u64,
    capacity: u64,
}

impl RedisKey for Payer {
    fn redis_key(&self) -> String {
        format!("payer:{:02}", self.index)
    }
}

impl Bucket for Payer {
    fn policy(&self) -> Policy {
        Policy::SlidingWindow {
            capacity: self.capacity,
            period_secs: 256.try_into().unwrap(),
            precision: Precision::Rotating {
                slices: 256.try_into().unwrap(),
            },
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Case {
    clients: u64,
    occupied: u64,
    shared: bool,
    limited: bool,
    cached: bool,
}

#[derive(Default)]
struct Samples {
    elapsed: Duration,
    admitted: Vec<Duration>,
    settled: Vec<Duration>,
    denied: Vec<Duration>,
    wins: Vec<u64>,
}

async fn writer(store: &RedisStore, case: Case, index: u64, payer: Payer) -> Samples {
    let mut samples = Samples::default();
    let used = BTreeMap::from([(payer, if case.limited { 10 } else { 7 })]);
    for attempt in (index..ATTEMPTS).step_by(usize::try_from(case.clients).unwrap()) {
        let start = Instant::now();
        let nonce = u128::from(ATTEMPTS + attempt);
        let id = if case.cached {
            store.issue_cached(nonce).await
        } else {
            store.issue(nonce).await
        }
        .unwrap();
        let request = Request {
            id,
            ttl: Duration::from_secs(30),
            amounts: BTreeMap::from([(payer, 10)]),
            configs: BTreeMap::new(),
        };
        match store.reserve(&request).await {
            Ok(Status::Open { .. }) => {
                samples.admitted.push(start.elapsed());
                let result = store.settle(&request, &used).await.unwrap();
                samples.settled.push(start.elapsed());
                assert_eq!(result, Outcome::Settled);
            }
            Err(ReserveError::Denied {
                payer: blocked,
                recovery,
            }) if case.limited => {
                samples.denied.push(start.elapsed());
                assert_eq!(blocked, payer);
                assert_eq!(
                    recovery,
                    Recovery::RetryAfter {
                        seconds: 257 - case.occupied
                    }
                );
            }
            other => panic!("{case:?}: unexpected result {other:?}"),
        }
    }
    samples
}

async fn run(url: &str, case: Case, total: &mut Samples) {
    let namespace = format!("load_{:032x}", rand::random::<u128>());
    let prefix = format!("calcugator:{{{namespace}}}:v1:");
    let mut control = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let stores: Vec<_> = (0..case.clients)
        .map(|_| {
            RedisStore::new(RedisConfig {
                url,
                namespace: &namespace,
            })
            .unwrap()
        })
        .collect();
    let count = if case.shared { 1 } else { case.clients };
    let expected = ATTEMPTS / count / if case.limited { 2 } else { 1 };
    let seed = 10 * case.occupied;
    let payers: Vec<_> = (0..count)
        .map(|index| Payer {
            index,
            capacity: seed + expected * 10,
        })
        .collect();
    let store = &stores[0];
    // Use real debits to select sparse or ring storage, then hold time fixed.
    for i in 0..case.occupied {
        redis::cmd("SET")
            .arg(format!("{prefix}clock"))
            .arg(BASE + 1000 * i)
            .query_async::<()>(&mut control)
            .await
            .unwrap();
        let request = Request {
            id: store.issue(i.into()).await.unwrap(),
            ttl: Duration::from_secs(30),
            amounts: payers.iter().map(|&payer| (payer, 10)).collect(),
            configs: BTreeMap::new(),
        };
        assert!(matches!(
            store.reserve(&request).await.unwrap(),
            Status::Open { .. }
        ));
        assert_eq!(
            store.settle(&request, &request.amounts).await.unwrap(),
            Outcome::Settled
        );
    }
    for store in &stores {
        store.issue(0).await.unwrap();
    }
    let writers = stores
        .iter()
        .zip(payers.iter().cycle())
        .zip(0..)
        .map(|((store, &payer), i)| writer(store, case, i, payer));
    let start = Instant::now();
    let results = join_all(writers).await;
    total.elapsed += start.elapsed();
    let mut accepted = 0;
    for samples in results {
        let wins = u64::try_from(samples.admitted.len()).unwrap();
        if !case.shared {
            assert_eq!(wins, expected);
        }
        accepted += wins;
        total.wins.push(wins);
        total.admitted.extend(samples.admitted);
        total.settled.extend(samples.settled);
        total.denied.extend(samples.denied);
    }
    assert_eq!(accepted, expected * count);
    for payer in payers {
        assert_eq!(
            store.usage(&payer).await.unwrap(),
            Usage::Balance {
                capacity: payer.capacity,
                spent: seed + expected * if case.limited { 10 } else { 7 },
                held: 0,
            }
        );
    }
    let keys = [
        "buckets",
        "records",
        "deadlines",
        "clock",
        "cleanup",
        "configs",
        "refs",
        "schedules",
    ]
    .map(|suffix| format!("{prefix}{suffix}"));
    redis::cmd("DEL")
        .arg(&keys)
        .query_async::<u64>(&mut control)
        .await
        .unwrap();
}

fn percentiles(mut values: Vec<Duration>) -> String {
    if values.is_empty() {
        return ",,".to_owned();
    }
    values.sort_unstable();
    [50, 95, 99]
        .map(|p| {
            let t = values[(p * values.len()).div_ceil(100) - 1];
            format!("{:.2}", t.as_secs_f64() * 1e6)
        })
        .join(",")
}

#[tokio::test]
#[ignore = "release contention benchmark on an isolated Redis instance"]
async fn contention() {
    let url = std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap();
    let mut cases = Vec::new();
    for clients in [1, 4, 16, 64] {
        for occupied in [2, 64] {
            for limited in [false, true] {
                for shared in [true, false] {
                    for cached in [false, true] {
                        cases.push(Case {
                            clients,
                            occupied,
                            shared,
                            limited,
                            cached,
                        });
                    }
                }
            }
        }
    }
    let mut totals = BTreeMap::new();
    run(&url, cases[0], &mut Samples::default()).await;
    for round in 0..ROUNDS {
        for &case in &cases {
            run(&url, case, totals.entry(case).or_default()).await;
        }
        cases.rotate_left(21);
        if round == 0 {
            cases.reverse();
        }
    }
    println!(
        "\nclients,occupied,scope,load,issuance,attempts_s,settled_s,admit_p50_us,admit_p95_us,admit_p99_us,complete_p50_us,complete_p95_us,complete_p99_us,deny_p50_us,deny_p95_us,deny_p99_us,min_wins,max_wins"
    );
    for (case, samples) in totals {
        let seconds = samples.elapsed.as_secs_f64();
        assert_eq!(
            samples.admitted.len() + samples.denied.len(),
            usize::try_from(ROUNDS * ATTEMPTS).unwrap()
        );
        println!(
            "{},{},{},{},{},{:.0},{:.0},{},{},{},{},{}",
            case.clients,
            case.occupied,
            if case.shared { "shared" } else { "independent" },
            if case.limited { "limited" } else { "open" },
            if case.cached { "cached" } else { "fresh" },
            f64::from(u32::try_from(ATTEMPTS * ROUNDS).unwrap()) / seconds,
            f64::from(u32::try_from(samples.settled.len()).unwrap()) / seconds,
            percentiles(samples.admitted),
            percentiles(samples.settled),
            percentiles(samples.denied),
            samples.wins.iter().min().unwrap(),
            samples.wins.iter().max().unwrap()
        );
    }
}
