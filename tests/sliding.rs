//! Sliding-window admission, settlement and precision checks.
use calcugator::{Bucket, Charge, MemoryClient, Policy, Precision, Recovery};
use futures::executor::block_on;
use std::{collections::BTreeMap, num::NonZeroU32, time::Duration};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Key {
    Exact,
    Rotating(u32),
    Credits,
    Long,
}
use Key::{Credits, Exact, Long, Rotating};

const CAPACITY: u64 = 20;
const PERIOD: u64 = 10_000;

impl Bucket for Key {
    fn policy(&self) -> Policy {
        let precision = match *self {
            Credits => return Policy::Allowance { capacity: CAPACITY },
            Exact | Long => Precision::Exact,
            Rotating(n) => Precision::Rotating {
                slices: NonZeroU32::new(n).unwrap(),
            },
        };
        Policy::SlidingWindow {
            capacity: CAPACITY,
            period_secs: NonZeroU32::new(if *self == Long { 120 } else { 10 }).unwrap(),
            precision,
        }
    }
}

fn client() -> MemoryClient<Key> {
    MemoryClient::manual(|_| Charge::Meter(0))
}

#[tokio::test]
async fn expiry_uses_admission_time_with_subsecond_boundaries() {
    let store = client();
    store.advance(Duration::from_nanos(1)).unwrap();
    let both = BTreeMap::from([(Exact, CAPACITY), (Rotating(10), CAPACITY)]);
    let old = store.reserve(both, [CAPACITY]).await.unwrap();
    let report = calcugator::QuotaReporter::report(&store, &[Exact, Rotating(10)])
        .await
        .unwrap();
    assert_eq!(report.as_of_ms, 0);
    assert_eq!(report.payers[&Exact].next_expiry_ms, Some(10_001));
    assert_eq!(report.payers[&Rotating(10)].next_expiry_ms, Some(11_000));
    store.advance(Duration::from_nanos(9_999_999_999)).unwrap();
    assert_eq!(
        store.usage(&Exact).unwrap(),
        calcugator::Usage::Balance {
            capacity: CAPACITY,
            spent: 0,
            held: CAPACITY,
        }
    );
    assert_eq!(store.usage(&Exact).unwrap().available(), 0);
    store.advance(Duration::from_nanos(1)).unwrap();
    assert_eq!(store.usage(&Exact).unwrap().available(), CAPACITY);
    let next = store.reserve_one(Exact, CAPACITY).await.unwrap();
    assert_eq!(store.usage(&Rotating(10)).unwrap().available(), 0);
    store.advance(Duration::from_nanos(999_999_999)).unwrap();
    assert_eq!(store.usage(&Rotating(10)).unwrap().available(), CAPACITY);
    let other = store.reserve_one(Rotating(10), CAPACITY).await.unwrap();
    drop(old);
    assert_eq!(store.usage(&Exact).unwrap().available(), 0);
    assert_eq!(store.usage(&Rotating(10)).unwrap().available(), 0);
    drop((next, other));
}

#[tokio::test]
async fn partial_refunds_share_a_slice_and_retry_waits_for_enough_units() {
    for key in [Exact, Rotating(5)] {
        let store = client();
        store.advance(Duration::from_millis(100)).unwrap();
        let first = store.reserve_one(key, 10).await.unwrap();
        store.advance(Duration::from_millis(100)).unwrap();
        let second = store.reserve_one(key, 10).await.unwrap();
        second.dispatch([7]).unwrap();
        drop(second);
        first.dispatch([5]).unwrap();
        drop(first);
        assert_eq!(store.usage(&key).unwrap().available(), 8);
        store.advance(Duration::from_millis(3800)).unwrap();
        let third = store.reserve_one(key, 8).await.unwrap();
        third.dispatch([8]).unwrap();
        drop(third);
        for (requested, wait) in [(12, if key == Exact { 7 } else { 8 }), (13, 10)] {
            let Err(error) = store
                .reserve(
                    BTreeMap::from([(Credits, requested), (key, requested)]),
                    [requested],
                )
                .await
            else {
                panic!("unexpected admission")
            };
            assert_eq!(
                error.recovery(),
                Some(Recovery::RetryAfter { seconds: wait })
            );
            assert_eq!(store.usage(&Credits).unwrap().available(), CAPACITY);
        }
        store.advance(Duration::from_secs(8)).unwrap();
        assert_eq!(store.usage(&key).unwrap().available(), 12);
    }
}

#[tokio::test]
async fn replay_keeps_the_first_admission_timestamp_and_mixed_refunds_are_independent() {
    use calcugator::leases::{MemoryStore, Outcome, QuotaStore, Request, Status};
    let store = MemoryStore::default();
    let request = Request {
        configs: BTreeMap::new(),
        id: store.issue(1).unwrap(),
        ttl: Duration::from_secs(30),
        amounts: BTreeMap::from([(Exact, 5), (Rotating(5), 5), (Credits, 5)]),
    };
    for _ in 0..2 {
        store.advance(Duration::from_millis(500)).unwrap();
        assert!(matches!(
            store.reserve(&request).await,
            Ok(Status::Open { .. })
        ));
    }
    store.advance(Duration::from_secs(9)).unwrap();
    assert_eq!(store.usage(&Exact).unwrap().available(), 15);
    store.advance(Duration::from_millis(500)).unwrap();
    assert_eq!(store.usage(&Exact).unwrap().available(), CAPACITY);
    assert_eq!(store.usage(&Rotating(5)).unwrap().available(), 15);
    let usage = BTreeMap::from([(Exact, 2), (Rotating(5), 2), (Credits, 2)]);
    for _ in 0..2 {
        assert_eq!(
            store.settle(&request, &usage).await.unwrap(),
            Outcome::Settled
        );
        assert_eq!(store.usage(&Exact).unwrap().available(), CAPACITY);
        assert_eq!(store.usage(&Rotating(5)).unwrap().available(), 18);
        assert_eq!(store.usage(&Credits).unwrap().available(), 18);
    }
}

#[tokio::test]
async fn lease_expiry_keeps_the_maximum_until_the_original_window_ends() {
    let store = client();
    let old = store.reserve_one(Long, CAPACITY).await.unwrap();
    store.advance(Duration::from_secs(60)).unwrap();
    drop(old);
    assert_eq!(
        store.usage(&Long).unwrap(),
        calcugator::Usage::Balance {
            capacity: CAPACITY,
            spent: CAPACITY,
            held: 0,
        }
    );
    assert_eq!(store.usage(&Long).unwrap().available(), 0);
    store.advance(Duration::from_secs(60)).unwrap();
    assert_eq!(store.usage(&Long).unwrap().available(), CAPACITY);
}

#[test]
fn compare_precision_on_identical_accepted_history() {
    for slices in [2, 5, 10, 20, 100] {
        let store = client();
        let rounded = Rotating(slices);
        let mut history = Vec::<(u64, u64)>::new();
        let mut now = 0;
        let mut seed = 0x5eed_u64;
        let mut sample = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let mut eligible = 0;
        let mut denied = 0;
        for _ in 0..20_000 {
            let step = sample() % 1200;
            let maximum = 1 + sample() % 5;
            let actual = sample() % (maximum + 1);
            store.advance(Duration::from_millis(step)).unwrap();
            now += step;
            history.retain(|&(at, _)| now - at < PERIOD);
            let remaining = CAPACITY - history.iter().map(|(_, n)| n).sum::<u64>();
            assert_eq!(store.usage(&Exact).unwrap().available(), remaining);
            assert!(store.usage(&rounded).unwrap().available() <= remaining);
            let exact = block_on(store.reserve_one(Exact, maximum));
            let rotating = block_on(store.reserve_one(rounded, maximum));
            assert_eq!(exact.is_ok(), maximum <= remaining);
            for error in [exact.as_ref().err(), rotating.as_ref().err()]
                .into_iter()
                .flatten()
            {
                assert!(matches!(
                    error.recovery(),
                    Some(Recovery::RetryAfter { .. })
                ));
            }
            if let Ok(hold) = exact {
                eligible += 1;
                if let Ok(other) = rotating {
                    for reservation in [hold, other] {
                        reservation
                            .dispatch([maximum])
                            .unwrap()
                            .finish([actual])
                            .unwrap();
                    }
                    history.push((now, actual));
                } else {
                    // The exact-only reservation drops unused to keep histories identical.
                    denied += 1;
                }
            } else {
                assert!(rotating.is_err(), "admitted above the exact limit");
            }
        }
        assert!(denied > 0 && denied < eligible);
        println!("{slices} slices: {denied} extra denials / {eligible} exact-eligible requests");
    }
}

#[cfg(feature = "redis")]
impl calcugator::redis::RedisKey for Key {
    fn redis_key(&self) -> String {
        format!("{self:?}")
    }
}

#[cfg(feature = "redis")]
#[tokio::test]
async fn redis_rejects_unsupported_precision_before_connecting() {
    use calcugator::{
        Error,
        redis::{RedisConfig, RedisStore},
    };
    let store = RedisStore::new(RedisConfig {
        url: "redis://127.0.0.1/",
        namespace: "unsupported",
    })
    .unwrap();
    for key in [Exact, Rotating(3), Rotating(500)] {
        assert!(matches!(store.usage(&key).await, Err(Error::InvalidBucket)));
    }
}

#[test]
fn validate_backend_limits_without_connecting() {
    use calcugator::{Capabilities, MemoryStore, QuotaAdmin};
    let memory = <MemoryStore<Key> as QuotaAdmin<Key>>::CAPABILITIES;
    let redis = Capabilities::REDIS;
    for policy in [
        Exact.policy(),
        Rotating(3).policy(),
        Rotating(500).policy(),
        Policy::Allowance { capacity: u64::MAX },
        Policy::TokenBucket {
            capacity: 1,
            refill_per_sec: u64::MAX,
        },
    ] {
        memory.validate(policy).unwrap();
        assert!(redis.validate(policy).is_err());
    }
    redis.validate(Rotating(10).policy()).unwrap();
    assert_eq!(redis.max_sweep, 256);
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn rotating_redis_matches_memory_through_refunds_replay_and_expiry() {
    use calcugator::{
        BucketConfig, MemoryStore, QuotaAdmin, QuotaStore, ReserveError,
        leases::{Request, Status},
        redis::{RedisConfig, RedisStore},
    };
    let url = std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap();
    let namespace = format!("rotating_{}", rand::random::<u128>());
    let store = RedisStore::new(RedisConfig {
        url: &url,
        namespace: &namespace,
    })
    .unwrap();
    let mut conn = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let memory = MemoryStore::default();
    let start = store.issue(0).await.unwrap().issued_ms.div_ceil(PERIOD) * PERIOD + 60_000;
    memory.advance(Duration::from_millis(start)).unwrap();
    let mut now = start;
    let mut open = std::collections::VecDeque::new();
    let key = Rotating(5);
    let mut configs = BTreeMap::new();
    let mut denied = 0;
    for step in 0..180_u64 {
        // Hit exact boundaries as well as both sides of each slice.
        let at = start
            + step / 6 * 2000
            + [0, 1, 1, 120, 1050, 1999][usize::try_from(step % 6).unwrap()];
        redis::cmd("SET")
            .arg(format!("calcugator:{{{namespace}}}:v1:clock"))
            .arg(at)
            .query_async::<()>(&mut conn)
            .await
            .unwrap();
        memory.advance(Duration::from_millis(at - now)).unwrap();
        now = at;
        if step == 24 || step == 102 {
            let mut policy = key.policy();
            if let Policy::SlidingWindow { capacity, .. } = &mut policy {
                *capacity = if step == 24 { 12 } else { 20 };
            }
            let plan = BucketConfig {
                revision: step,
                policy,
                charge: Charge::Meter(0),
            };
            QuotaAdmin::publish(&store, key, plan).await.unwrap();
            QuotaAdmin::publish(&memory, key, plan).await.unwrap();
            configs.insert(key, plan);
        }
        let req = Request {
            id: store.issue(step.into()).await.unwrap(),
            ttl: Duration::from_secs(if step % 7 == 0 { 3 } else { 40 }),
            amounts: BTreeMap::from([(key, step % 4 + 1), (Rotating(10), 1)]),
            configs: configs.clone(),
        };
        match (store.reserve(&req).await, memory.reserve(&req).await) {
            (Ok(Status::Open { .. }), Ok(Status::Open { .. })) => {
                assert_eq!(
                    store.reserve(&req).await.unwrap(),
                    memory.reserve(&req).await.unwrap()
                );
                open.push_back((step, req));
            }
            (
                Err(actual @ ReserveError::Denied { .. }),
                Err(expected @ ReserveError::Denied { .. }),
            ) => {
                assert_eq!(actual, expected);
                denied += 1;
            }
            other => panic!("step {step}: {other:?}"),
        }
        // Some refunds arrive after the initial slice has aged out.
        while open
            .front()
            .is_some_and(|(issued, _)| step - issued >= if step < 60 { 3 } else { 38 })
        {
            let (issued, old) = open.pop_front().unwrap();
            let usage = BTreeMap::from([(key, issued % 2), (Rotating(10), 0)]);
            assert_eq!(
                store.settle(&old, &usage).await.unwrap(),
                memory.settle(&old, &usage).await.unwrap()
            );
        }
        let limit = 8.try_into().unwrap();
        store.sweep(limit).await.unwrap();
        memory.sweep(limit).await.unwrap();
        for payer in [key, Rotating(10)] {
            let snapshot = store.usage(&payer).await.unwrap();
            assert_eq!(snapshot, memory.usage(&payer).unwrap(), "step {step}");
        }
    }
    assert!(denied > 0);
}

// A report that fits by itself must leave room for every other held debit.
async fn aggregate_limit(
    store: &(impl calcugator::QuotaStore<Key> + calcugator::QuotaReporter<Key>),
    issued_ms: u64,
    limits: calcugator::Capabilities,
    key: Key,
) {
    use calcugator::{
        Error, Usage,
        leases::{Outcome, Request, ReservationId, Status},
    };
    let peer = if key == Credits { Rotating(5) } else { Credits };
    let request = |nonce, amounts| Request {
        id: ReservationId { issued_ms, nonce },
        ttl: Duration::from_secs(8),
        amounts,
        configs: BTreeMap::new(),
    };
    let other = request(1, BTreeMap::from([(key, 1)]));
    let target = request(2, BTreeMap::from([(key, 1), (peer, 1)]));
    for req in [&other, &target] {
        assert!(matches!(store.reserve(req).await, Ok(Status::Open { .. })));
    }
    let prior = limits.max_balance - limits.max_units;
    if prior != 0 {
        let first = request(3, other.amounts.clone());
        assert!(matches!(
            store.reserve(&first).await,
            Ok(Status::Open { .. })
        ));
        assert_eq!(
            store
                .settle_actual(&first, &BTreeMap::from([(key, prior)]))
                .await,
            Ok(Outcome::Settled)
        );
    }
    let usage = |units| BTreeMap::from([(key, units), (peer, 0)]);
    let snapshot = async || store.report(&[key, peer]).await.unwrap().payers;
    let before = snapshot().await;
    assert_eq!(
        store.settle_actual(&target, &usage(limits.max_units)).await,
        Err(Error::BalanceOverflow)
    );
    assert_eq!(snapshot().await, before);
    assert_eq!(
        store
            .settle_actual(&target, &usage(limits.max_units - 1))
            .await,
        Ok(Outcome::Settled)
    );
    assert_eq!(
        store.settle(&other, &other.amounts).await,
        Ok(Outcome::Settled)
    );
    assert_eq!(
        snapshot().await[&key].usage,
        Usage::Balance {
            spent: limits.max_balance,
            held: 0,
            capacity: CAPACITY,
        }
    );
}

#[tokio::test]
async fn memory_overflow_keeps_the_lease_open() {
    for key in [Exact, Rotating(5), Credits] {
        aggregate_limit(
            &calcugator::MemoryStore::default(),
            0,
            calcugator::Capabilities::MEMORY,
            key,
        )
        .await;
    }
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires disposable CALCUGATOR_TEST_REDIS_URL"]
async fn redis_overflow_keeps_the_lease_open() {
    use calcugator::redis::{RedisConfig, RedisStore};
    for key in [Rotating(5), Credits] {
        let store = RedisStore::new(RedisConfig {
            url: &std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap(),
            namespace: &format!("overflow_{}", rand::random::<u128>()),
        })
        .unwrap();
        let issued = store.issue(0).await.unwrap().issued_ms;
        aggregate_limit(&store, issued, calcugator::Capabilities::REDIS, key).await;
    }
}
