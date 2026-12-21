//! Real Redis contract checks. Each test uses a unique namespace.
#![cfg(feature = "redis")]
use calcugator::{
    Bucket, Error, Recovery, ReserveError,
    leases::{MemoryStore, Outcome, QuotaStore, Request, ReservationId, Status},
    redis::{RedisKey, RedisStore},
};
use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Key(u8);

impl Bucket for Key {
    fn policy(&self) -> calcugator::Policy {
        match self.0 {
            0 => calcugator::Policy::Allowance { capacity: 4 },
            3..=5 => calcugator::Policy::TokenBucket {
                capacity: 4,
                refill_per_sec: 1,
            },
            6 => calcugator::Policy::TokenBucket {
                capacity: 10,
                refill_per_sec: 3,
            },
            7 => calcugator::Policy::Concurrent { capacity: 1 },
            8..=15 => calcugator::Policy::FixedWindow {
                capacity: 1,
                period_secs: 10.try_into().unwrap(),
                offset_secs: 1,
            },
            _ => calcugator::Policy::Allowance { capacity: 1 },
        }
    }
}

impl RedisKey for Key {
    fn redis_key(&self) -> String {
        format!("payer:{}", self.0)
    }
}

fn namespace() -> String {
    // Concurrent tests can observe the same wall clock tick.
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    format!(
        "test_{}_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}
fn stores() -> [RedisStore; 2] {
    let ns = namespace();
    [(); 2].map(|()| {
        RedisStore::new(calcugator::redis::RedisConfig {
            url: &std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap(),
            namespace: &ns,
        })
        .unwrap()
    })
}
fn request(id: ReservationId, tenant: u8) -> Request<Key> {
    Request {
        configs: BTreeMap::new(),
        id,
        ttl: Duration::from_secs(5),
        amounts: BTreeMap::from([(Key(0), 2), (Key(tenant), 1)]),
    }
}

async fn trace(store: &impl QuotaStore<Key>, id: ReservationId) {
    let a = request(id, 1);
    let b = request(
        ReservationId {
            nonce: id.nonce + 1,
            ..id
        },
        1,
    );
    let c = request(
        ReservationId {
            nonce: id.nonce + 2,
            ..id
        },
        2,
    );
    let usage = BTreeMap::from([(Key(0), 1), (Key(1), 0)]);
    assert!(matches!(
        store.settle(&a, &usage).await,
        Err(Error::Unknown)
    ));
    // Discard the first result and repeat the same request.
    let _ = store.reserve(&a).await.unwrap();
    let mut malformed = a.clone();
    malformed.configs.insert(
        Key(9),
        calcugator::BucketConfig {
            revision: 1,
            policy: Key(9).policy(),
            charge: calcugator::Charge::Fixed,
        },
    );
    assert!(matches!(
        store.reserve(&malformed).await,
        Err(ReserveError::Denied {
            payer: Key(9),
            recovery: Recovery::RefreshPlan
        })
    ));
    assert_eq!(
        store.settle(&malformed, &usage).await,
        Err(Error::RevisionConflict)
    );
    assert!(matches!(store.reserve(&a).await, Ok(Status::Open { .. })));
    assert!(matches!(
        store.reserve(&request(id, 2)).await,
        Err(ReserveError::Failed(Error::Conflict))
    ));
    assert!(matches!(
        store.reserve(&b).await,
        Err(ReserveError::Denied {
            payer: Key(1),
            recovery: Recovery::WaitForCapacity
        })
    ));
    assert!(matches!(store.reserve(&c).await, Ok(Status::Open { .. })));
    assert!(matches!(
        store.settle(&a, &BTreeMap::new()).await,
        Err(Error::InvalidUsage)
    ));
    for _ in 0..2 {
        assert_eq!(store.settle(&a, &usage).await.unwrap(), Outcome::Settled);
    }
    assert!(matches!(
        store.settle(&a, &a.amounts).await,
        Err(Error::Conflict)
    ));
    assert_eq!(
        store.reserve(&a).await.unwrap(),
        Status::Closed(Outcome::Settled)
    );
    assert!(matches!(
        store.reserve(&b).await,
        Err(ReserveError::Denied { .. })
    ));
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn identical_replay_and_settlement_trace() {
    let [redis, other] = stores();
    let manual = MemoryStore::default();
    let id = redis.issue(u128::MAX - 2).await.unwrap();
    manual.advance(Duration::from_millis(id.issued_ms)).unwrap();
    trace(&manual, id).await;
    trace(&redis, id).await;
    for key in [Key(0), Key(1), Key(2)] {
        assert_eq!(
            manual.usage(&key).unwrap().available(),
            other.usage(&key).await.unwrap().available()
        );
    }
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn expiry_and_eviction_match_manual_store() {
    let [redis, other] = stores();
    let manual = MemoryStore::default();
    let mut id = redis.issue(1).await.unwrap();
    manual.advance(Duration::from_millis(id.issued_ms)).unwrap();
    id.issued_ms -= 59_000;
    let mut req = request(id, 1);
    req.ttl = Duration::from_millis(150);
    let one = NonZeroUsize::MIN;
    assert!(matches!(
        manual.reserve(&req).await,
        Ok(Status::Open { .. })
    ));
    assert!(matches!(redis.reserve(&req).await, Ok(Status::Open { .. })));
    for elapsed in [250, 900] {
        let delay = Duration::from_millis(elapsed);
        tokio::time::sleep(delay).await;
        manual.advance(delay).unwrap();
        if elapsed == 250 {
            assert_eq!(
                manual.settle(&req, &req.amounts).await.unwrap(),
                Outcome::Expired
            );
            assert_eq!(
                other.settle(&req, &req.amounts).await.unwrap(),
                Outcome::Expired
            );
        }
        assert_eq!(manual.sweep(one).await.unwrap(), 1);
        assert_eq!(other.sweep(one).await.unwrap(), 1);
        assert_eq!(
            manual.usage(&Key(0)).unwrap().available(),
            redis.usage(&Key(0)).await.unwrap().available()
        );
    }
    assert!(matches!(
        manual.reserve(&req).await,
        Err(ReserveError::Failed(Error::OutsideWindow))
    ));
    assert!(matches!(
        other.reserve(&req).await,
        Err(ReserveError::Failed(Error::OutsideWindow))
    ));
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn concurrent_clients_cannot_overdraw_or_refill_live_work() {
    let [a, b] = stores();
    let x = request(a.issue(1).await.unwrap(), 1);
    let y = request(b.issue(2).await.unwrap(), 1);
    let (left, right) = tokio::join!(a.reserve(&x), b.reserve(&y));
    assert!(matches!(
        (left, right),
        (Ok(Status::Open { .. }), Err(ReserveError::Denied { .. }))
            | (Err(ReserveError::Denied { .. }), Ok(Status::Open { .. }))
    ));
    assert_eq!(a.usage(&Key(0)).await.unwrap().available(), 2);
    let req = Request {
        configs: BTreeMap::new(),
        id: a.issue(3).await.unwrap(),
        ttl: Duration::from_secs(5),
        amounts: BTreeMap::from([(Key(3), 4)]),
    };
    assert!(matches!(a.reserve(&req).await, Ok(Status::Open { .. })));
    tokio::time::sleep(Duration::from_millis(1050)).await;
    assert_eq!(b.usage(&Key(3)).await.unwrap().available(), 0);
    assert_eq!(
        b.settle(&req, &req.amounts).await.unwrap(),
        Outcome::Settled
    );
    tokio::time::sleep(Duration::from_millis(1050)).await;
    assert!(a.usage(&Key(3)).await.unwrap().available() >= 1);
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn mixed_trace_agrees_after_each_operation() {
    // Freeze rates to isolate accounting from wall-clock tick boundaries.
    let clients = stores();
    let manual = MemoryStore::default();
    let start = clients[0].issue(0).await.unwrap();
    manual
        .advance(Duration::from_millis(start.issued_ms))
        .unwrap();
    for step in 0..96_u8 {
        let tenant = 1 + step % 2;
        let mut req = request(
            ReservationId {
                nonce: step.into(),
                ..start
            },
            tenant,
        );
        req.ttl = Duration::from_secs(60);
        let work = u64::from(step % 6);
        req.amounts.insert(Key(0), work);
        req.amounts.insert(Key(tenant), u64::from(step % 3 != 0));
        let client = &clients[usize::from(step % 2)];
        let peer = &clients[usize::from(1 - step % 2)];
        match (manual.reserve(&req).await, client.reserve(&req).await) {
            (Ok(Status::Open { .. }), Ok(Status::Open { .. })) => {
                let mut usage = BTreeMap::from([(Key(0), 0), (Key(tenant), 0)]);
                if step % 19 == 1 {
                    usage.insert(Key(0), 1);
                }
                for _ in 0..2 {
                    assert_eq!(
                        manual.settle(&req, &usage).await.unwrap(),
                        peer.settle(&req, &usage).await.unwrap()
                    );
                }
            }
            (Err(a @ ReserveError::Denied { .. }), Err(b @ ReserveError::Denied { .. })) => {
                assert_eq!(a, b);
            }
            result => panic!("step {step} disagreed: {result:?}"),
        }
        for key in [Key(0), Key(1), Key(2)] {
            assert_eq!(
                manual.usage(&key).unwrap().available(),
                peer.usage(&key).await.unwrap().available(),
                "step {step}"
            );
        }
    }
}

async fn isolated_store() -> (RedisStore, redis::aio::MultiplexedConnection, String) {
    let url = std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap();
    let ns = namespace();
    let store = RedisStore::new(calcugator::redis::RedisConfig {
        url: &url,
        namespace: &ns,
    })
    .unwrap();
    let conn = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    (store, conn, ns)
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn orphan_deadline_does_not_block_the_next_expiry() {
    let (store, mut conn, ns) = isolated_store().await;
    let mut lease = request(store.issue(1).await.unwrap(), 1);
    lease.ttl = Duration::from_millis(100);
    assert!(matches!(
        store.reserve(&lease).await,
        Ok(Status::Open { .. })
    ));
    redis::cmd("ZADD")
        .arg(format!("calcugator:{{{ns}}}:v1:deadlines"))
        .arg(0)
        .arg("orphan")
        .query_async::<()>(&mut conn)
        .await
        .unwrap();
    redis::cmd("SET")
        .arg(format!("calcugator:{{{ns}}}:v1:clock"))
        .arg(lease.id.issued_ms + 1_000)
        .query_async::<()>(&mut conn)
        .await
        .unwrap();
    for expected in [1, 1, 0] {
        assert_eq!(store.sweep(NonZeroUsize::MIN).await.unwrap(), expected);
    }
    assert_eq!(store.usage(&Key(0)).await.unwrap().available(), 2);
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn retry_hint_requires_refill_to_cover_every_payer() {
    let (store, mut conn, ns) = isolated_store().await;
    // Freeze the namespace clock ahead of wall time to avoid tick races.
    let now = store.issue(0).await.unwrap().issued_ms;
    redis::cmd("SET")
        .arg(format!("calcugator:{{{ns}}}:v1:clock"))
        .arg(now + 60_000)
        .query_async::<()>(&mut conn)
        .await
        .unwrap();
    let spend = Request {
        configs: BTreeMap::new(),
        id: store.issue(1).await.unwrap(),
        ttl: Duration::from_secs(5),
        amounts: BTreeMap::from([(Key(3), 2), (Key(6), 10), (Key(0), 4)]),
    };
    assert!(matches!(
        store.reserve(&spend).await,
        Ok(Status::Open { .. })
    ));
    let mut next = Request {
        configs: BTreeMap::new(),
        id: store.issue(2).await.unwrap(),
        amounts: BTreeMap::from([(Key(3), 4), (Key(6), 10)]),
        ttl: spend.ttl,
    };
    let check = async |req: &Request<Key>, payer: Key, recovery: Recovery| {
        let error = store.reserve(req).await.unwrap_err();
        assert!(error.payer() == Some(&payer));
        assert_eq!(error.recovery(), Some(recovery));
    };
    check(&next, Key(3), Recovery::WaitForCapacity).await;
    assert_eq!(
        store.settle(&spend, &spend.amounts).await.unwrap(),
        Outcome::Settled
    );
    check(&next, Key(6), Recovery::RetryAfter { seconds: 4 }).await; // max(2, ceil(10 / 3))
    next.amounts.insert(Key(6), 6);
    check(&next, Key(3), Recovery::RetryAfter { seconds: 2 }).await; // tied
    next.amounts.insert(Key(0), 1);
    check(&next, Key(0), Recovery::RequestQuota).await; // no refill
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn sweep_reclaims_idle_payers_in_bounded_batches_and_protects_new_holds() {
    let (store, mut conn, ns) = isolated_store().await;
    let key = format!("calcugator:{{{ns}}}:v1:buckets");
    let spend = Request {
        configs: BTreeMap::new(),
        id: store.issue(1).await.unwrap(),
        ttl: Duration::from_secs(10),
        amounts: BTreeMap::from([(Key(3), 1), (Key(4), 1), (Key(5), 1), (Key(1), 1)]),
    };
    assert!(matches!(
        store.reserve(&spend).await,
        Ok(Status::Open { .. })
    ));
    store.settle(&spend, &spend.amounts).await.unwrap();
    let live = Request {
        configs: BTreeMap::new(),
        id: store.issue(2).await.unwrap(),
        ttl: Duration::from_secs(10),
        amounts: BTreeMap::from([(Key(5), 1)]),
    };
    assert!(matches!(
        store.reserve(&live).await,
        Ok(Status::Open { .. })
    ));
    tokio::time::sleep(Duration::from_millis(1100)).await;
    for (count, remaining) in [(1, 3), (1, 2), (0, 2)] {
        assert_eq!(store.sweep(NonZeroUsize::MIN).await.unwrap(), count);
        let fields = redis::cmd("HLEN")
            .arg(&key)
            .query_async::<usize>(&mut conn)
            .await
            .unwrap();
        assert_eq!(fields, remaining);
    }
    assert_eq!(store.usage(&Key(5)).await.unwrap().available(), 3);
    assert_eq!(store.usage(&Key(1)).await.unwrap().available(), 0);
    assert_eq!(
        store.settle(&live, &live.amounts).await.unwrap(),
        Outcome::Settled
    );
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn expired_slots_take_priority_over_earlier_window_cleanup_and_receipts() {
    let (store, mut conn, ns) = isolated_store().await;
    let start = store.issue(0).await.unwrap().issued_ms / 10_000 * 10_000 + 60_000;
    let mut tick = async |offset: u64| {
        redis::cmd("SET")
            .arg(format!("calcugator:{{{ns}}}:v1:clock"))
            .arg(start + offset)
            .query_async::<()>(&mut conn)
            .await
            .unwrap();
    };
    tick(0).await;
    let spent = Request {
        configs: BTreeMap::new(),
        id: store.issue(1).await.unwrap(),
        ttl: Duration::from_secs(5),
        amounts: (8..=15).map(|i| (Key(i), 1)).collect(),
    };
    assert!(matches!(
        store.reserve(&spent).await,
        Ok(Status::Open { .. })
    ));
    store.settle(&spent, &spent.amounts).await.unwrap();
    tick(59_000).await;
    let slot = Request {
        configs: BTreeMap::new(),
        id: store.issue(2).await.unwrap(),
        ttl: Duration::from_secs(2),
        amounts: BTreeMap::from([(Key(7), 1)]),
    };
    assert!(matches!(
        store.reserve(&slot).await,
        Ok(Status::Open { .. })
    ));
    tick(61_000).await;
    assert_eq!(store.usage(&Key(7)).await.unwrap().available(), 0);
    assert_eq!(store.sweep(NonZeroUsize::MIN).await.unwrap(), 1);
    assert_eq!(store.usage(&Key(7)).await.unwrap().available(), 1);
    assert_eq!(
        store.sweep(NonZeroUsize::new(32).unwrap()).await.unwrap(),
        9
    );
}

#[tokio::test]
async fn oversized_configurations_fail_before_connecting() {
    let store = RedisStore::new(calcugator::redis::RedisConfig {
        url: "redis://127.0.0.1:1/",
        namespace: "unsupported",
    })
    .unwrap();
    let mut req = request(
        ReservationId {
            issued_ms: 0,
            nonce: 1,
        },
        1,
    );
    req.configs.insert(
        Key(1),
        calcugator::BucketConfig {
            revision: 1,
            policy: calcugator::Policy::Allowance { capacity: u64::MAX },
            charge: calcugator::Charge::Fixed,
        },
    );
    assert!(matches!(
        store.reserve(&req).await,
        Err(ReserveError::Failed(Error::InvalidBucket))
    ));
    assert!(matches!(
        store.settle(&req, &req.amounts).await,
        Err(Error::InvalidBucket)
    ));
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn long_lease_survives_first_use_cutoff_without_reopening() {
    let (store, mut conn, ns) = isolated_store().await;
    let start = store.issue(0).await.unwrap().issued_ms + 60_000;
    let mut req = request(
        ReservationId {
            issued_ms: start,
            nonce: 1,
        },
        1,
    );
    req.ttl = Duration::from_mins(3);
    for elapsed in [0, 120_000, 180_000] {
        redis::cmd("SET")
            .arg(format!("calcugator:{{{ns}}}:v1:clock"))
            .arg(start + elapsed)
            .query_async::<()>(&mut conn)
            .await
            .unwrap();
        if elapsed == 180_000 {
            assert_eq!(store.sweep(NonZeroUsize::MIN).await.unwrap(), 1);
            req.ttl = Duration::from_mins(10);
            assert!(matches!(
                store.reserve(&req).await,
                Err(ReserveError::Failed(Error::OutsideWindow))
            ));
            break;
        }
        assert_eq!(
            store.reserve(&req).await.unwrap(),
            Status::Open {
                remaining: req.ttl.checked_sub(Duration::from_millis(elapsed)).unwrap()
            }
        );
        if elapsed > 0 {
            assert_eq!(
                store.settle(&req, &req.amounts).await.unwrap(),
                Outcome::Settled
            );
            assert_eq!(store.sweep(NonZeroUsize::MIN).await.unwrap(), 0);
            assert_eq!(
                store.reserve(&req).await.unwrap(),
                Status::Closed(Outcome::Settled)
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn revisions_preserve_debt_replay_and_idle_configuration() {
    use calcugator::{BucketConfig, Charge, Policy};
    let (store, mut conn, ns) = isolated_store().await;
    let memory = MemoryStore::default();
    let start = store.issue(0).await.unwrap().issued_ms + 60_000;
    let mut set_time = async |elapsed: u64| {
        redis::cmd("SET")
            .arg(format!("calcugator:{{{ns}}}:v1:clock"))
            .arg(start + elapsed)
            .query_async::<()>(&mut conn)
            .await
            .unwrap();
    };
    set_time(0).await;
    memory.advance(Duration::from_millis(start)).unwrap();
    let key = Key(6);
    let first = BucketConfig {
        revision: u64::MAX - 2,
        policy: Policy::TokenBucket {
            capacity: 10,
            refill_per_sec: 1,
        },
        charge: Charge::Meter(0),
    };
    let second = BucketConfig {
        revision: u64::MAX - 1,
        policy: Policy::TokenBucket {
            capacity: 2,
            refill_per_sec: 2,
        },
        charge: Charge::Fixed,
    };
    let publish = async |config| {
        store.publish(key, config).await.unwrap();
        memory.publish(key, config).unwrap();
    };
    publish(first).await;
    let req = Request {
        id: store.issue(1).await.unwrap(),
        ttl: Duration::from_secs(30),
        amounts: BTreeMap::from([(key, 7)]),
        configs: BTreeMap::from([(key, first)]),
    };
    let next = Request {
        id: store.issue(2).await.unwrap(),
        amounts: BTreeMap::from([(key, 3)]),
        ..req.clone()
    };
    for request in [&req, &next] {
        assert_eq!(
            store.reserve(request).await.unwrap(),
            memory.reserve(request).await.unwrap()
        );
    }
    assert_eq!(
        store.settle(&req, &req.amounts).await.unwrap(),
        memory.settle(&req, &req.amounts).await.unwrap()
    );
    set_time(2000).await;
    memory.advance(Duration::from_secs(2)).unwrap();
    publish(second).await;
    publish(second).await;
    assert_eq!(
        store.reserve(&next).await.unwrap(),
        memory.reserve(&next).await.unwrap()
    );
    let usage = BTreeMap::from([(key, 1)]);
    assert_eq!(
        store.settle(&next, &usage).await.unwrap(),
        memory.settle(&next, &usage).await.unwrap()
    );
    let probe = Request {
        id: store.issue(3).await.unwrap(),
        amounts: BTreeMap::from([(key, 1)]),
        configs: BTreeMap::from([(key, second)]),
        ttl: req.ttl,
    };
    let actual = store.reserve(&probe).await.unwrap_err();
    assert_eq!(actual, memory.reserve(&probe).await.unwrap_err());
    assert_eq!(actual.recovery(), Some(Recovery::RetryAfter { seconds: 3 }));
    set_time(5000).await;
    memory.advance(Duration::from_secs(3)).unwrap();
    assert_eq!(store.sweep(NonZeroUsize::MIN).await.unwrap(), 1);
    let balance = store.usage(&key).await.unwrap();
    assert_eq!(balance, memory.usage(&key).unwrap());
    let mut stale = next.clone();
    stale.id = probe.id;
    stale.amounts.insert(Key(0), 1);
    assert!(matches!(
        store.reserve(&stale).await,
        Err(ReserveError::Denied {
            recovery: Recovery::RefreshPlan,
            ..
        })
    ));
    assert_eq!(store.usage(&Key(0)).await.unwrap().available(), 4);
    assert_eq!(
        store.reserve(&probe).await.unwrap(),
        memory.reserve(&probe).await.unwrap()
    );
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn publication_rejects_stale_conflicting_and_incompatible_plans() {
    use calcugator::{BucketConfig, Charge};
    let [store, peer] = stores();
    let key = Key(6);
    let first = BucketConfig {
        revision: u64::MAX - 2,
        policy: key.policy(),
        charge: Charge::Fixed,
    };
    let second = BucketConfig {
        revision: u64::MAX - 1,
        ..first
    };
    store.publish(key, first).await.unwrap();
    peer.publish(key, second).await.unwrap();
    store.publish(key, second).await.unwrap();
    assert!(matches!(
        store.publish(key, first).await,
        Err(Error::RevisionConflict)
    ));
    assert!(matches!(
        store
            .publish(
                key,
                BucketConfig {
                    charge: Charge::Meter(1),
                    ..second
                }
            )
            .await,
        Err(Error::RevisionConflict)
    ));
    assert!(matches!(
        store
            .publish(
                key,
                BucketConfig {
                    revision: u64::MAX,
                    policy: Key(0).policy(),
                    ..second
                }
            )
            .await,
        Err(Error::InvalidBucket)
    ));
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn redis_client_keeps_admission_mapping_across_publication() {
    use calcugator::{BucketConfig, Charge, Policy, redis::RedisClient};
    let [store, peer] = stores();
    let client = RedisClient::new(std::sync::Arc::new(store), Duration::from_secs(5), |_| {
        Charge::Fixed
    })
    .unwrap();
    let plan = BucketConfig {
        revision: 1,
        policy: Key(0).policy(),
        charge: Charge::Meter(0),
    };
    client.publish(Key(0), plan).await.unwrap();
    let Err(stale) = client.reserve_one(Key(0), 1).await else {
        panic!("expected revision mismatch")
    };
    assert_eq!(stale.recovery(), Some(Recovery::RefreshPlan));
    let hold = client
        .reserve_configured(
            BTreeMap::from([(Key(0), 4)]),
            [4],
            BTreeMap::from([(Key(0), plan)]),
        )
        .await
        .unwrap();
    peer.publish(
        Key(0),
        BucketConfig {
            revision: 2,
            policy: Policy::Allowance { capacity: 2 },
            charge: Charge::Fixed,
        },
    )
    .await
    .unwrap();
    assert!(hold.renew(Duration::from_secs(30)).await.unwrap() > Duration::from_secs(10));
    hold.dispatch([4]).unwrap().finish([1]).unwrap();
    let mut drain = std::pin::pin!(client.shutdown());
    assert!(futures::poll!(&mut drain).is_pending());
    drop(hold);
    tokio::time::timeout(Duration::from_secs(2), drain)
        .await
        .unwrap();
    assert_eq!(peer.usage(&Key(0)).await.unwrap().available(), 1);
    let Err(closed) = client.reserve_one(Key(1), 1).await else {
        panic!("admitted after shutdown")
    };
    assert_eq!(closed, ReserveError::Failed(Error::ClientClosed));
    assert_eq!(closed.recovery(), None);
    client.shutdown().await;
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn protocol_reservation_and_live_usage() {
    use calcugator::{Usage, redis::RedisConfig};

    let url = std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap();
    let ns = namespace();
    let store = RedisStore::new(RedisConfig {
        url: &url,
        namespace: &ns,
    })
    .unwrap();
    let mut conn = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let vector: serde_json::Value =
        serde_json::from_str(include_str!("../spec/redis-reservation.json")).unwrap();
    let id = store.issue(42).await.unwrap();
    let command = |settle: bool| {
        let mut raw = redis::cmd("EVAL");
        let keys = vector["keys"].as_array().unwrap();
        raw.arg(include_str!("../src/leases.lua")).arg(keys.len());
        for suffix in keys {
            raw.arg(format!(
                "calcugator:{{{ns}}}:v1:{}",
                suffix.as_str().unwrap()
            ));
        }
        let mut args = vector["reserve"].clone();
        if settle {
            args[0] = "settle".into();
            args[5] = vector["report"].clone();
        }
        for arg in args.as_array().unwrap() {
            raw.arg(
                arg.as_str()
                    .unwrap()
                    .replace("{issued20}", &format!("{:020}", id.issued_ms))
                    .replace("{issued}", &id.issued_ms.to_string()),
            );
        }
        raw
    };
    let reply: (String, u64, usize) = command(false).query_async(&mut conn).await.unwrap();
    assert_eq!(serde_json::json!(reply), vector["reply"]);

    let mut req = request(id, 7);
    req.ttl = Duration::from_secs(30);
    assert!(matches!(store.reserve(&req).await, Ok(Status::Open { .. })));
    let credits = |spent, held| Usage::Balance {
        capacity: 4,
        spent,
        held,
    };
    assert_eq!(store.usage(&Key(0)).await.unwrap(), credits(0, 2));
    assert_eq!(store.usage(&Key(7)).await.unwrap().available(), 0);
    let used = BTreeMap::from([(Key(0), 1), (Key(7), 1)]);
    assert_eq!(store.settle(&req, &used).await, Ok(Outcome::Settled));
    let result: (String, u64, usize) = command(true).query_async(&mut conn).await.unwrap();
    assert_eq!(result, ("settled".into(), 0, 0));
    assert_eq!(store.usage(&Key(0)).await.unwrap(), credits(1, 0));
    assert_eq!(store.usage(&Key(7)).await.unwrap().available(), 1);
    store.close_allowance(Key(0)).await.unwrap();
    assert_eq!(store.usage(&Key(0)).await.unwrap(), Usage::Blocked);
}

#[tokio::test]
async fn invalid_client_requests_never_contact_redis() {
    use calcugator::{
        Charge,
        redis::{RedisClient, RedisConfig},
    };
    let store = RedisStore::new(RedisConfig {
        url: "redis://127.0.0.1:1/",
        namespace: "preflight",
    })
    .unwrap();
    let client = RedisClient::new(
        std::sync::Arc::new(store),
        Duration::from_secs(2),
        |_: &Key| Charge::Meter(1),
    )
    .unwrap();
    assert!(matches!(
        client.reserve_one(Key(0), 1).await,
        Err(ReserveError::Failed(Error::InvalidMapping))
    ));
    assert!(matches!(
        client.lease(BTreeMap::new()).await,
        Err(ReserveError::Failed(Error::InvalidBucket))
    ));
    client.shutdown().await;
    assert!(matches!(
        client.lease(BTreeMap::from([(Key(0), 1)])).await,
        Err(ReserveError::Failed(Error::ClientClosed))
    ));
}

#[path = "redis/differential.rs"]
mod differential;

#[cfg(feature = "shadow")]
#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn shadow_denial_leaves_redis_settlement_and_shutdown_intact() {
    use calcugator::{
        Charge, MemoryClient, QuotaClient, ShadowClient, Telemetry, redis::RedisClient,
    };
    use std::sync::Arc;

    let [store, peer] = stores();
    let live = Arc::new(
        RedisClient::new(Arc::new(store), Duration::from_secs(5), |_: &Key| {
            Charge::Meter(0)
        })
        .unwrap(),
    );
    let size = NonZeroUsize::new(8).unwrap();
    let (tx, events) = Telemetry::channel(size);
    let client = ShadowClient::new(
        live.clone(),
        MemoryClient::new(|_| Charge::Meter(0)),
        |_, _| (Key(7), None),
        size,
        tx,
    )
    .unwrap();
    let hold = client.reserve_one(Key(0), 4).await.unwrap();
    hold.dispatch([4]).unwrap().finish([1]).unwrap();
    drop(hold);
    live.shutdown().await;
    assert_eq!(peer.usage(&Key(0)).await.unwrap().available(), 3);
    let event = events.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(event.name, "shadow_denied");
    assert_eq!(event.policy, Some("concurrent"));
    assert_eq!(event.reason, Some("reduce_request"));
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn overload_preserves_completion_and_maintenance() {
    let [store, _] = stores();
    assert!(store.load().is_none());
    let store = store
        .with_limits(calcugator::load::StoreLimits {
            foreground: 1,
            completion: 1,
            maintenance: 1,
            max_queued: 0,
            max_wait: Duration::ZERO,
        })
        .unwrap();
    let first = request(store.issue(1).await.unwrap(), 1);
    let next = request(store.issue(2).await.unwrap(), 2);
    assert!(matches!(
        store.reserve(&first).await,
        Ok(Status::Open { .. })
    ));
    let mut read = Box::pin(store.usage(&Key(0)));
    assert!(futures::poll!(&mut read).is_pending());
    let err = store.reserve(&next).await.unwrap_err();
    assert_eq!(err.recovery(), Some(Recovery::Backoff));
    assert!(matches!(err, ReserveError::Failed(Error::Overloaded)));
    assert!(matches!(
        store.renew(&first, first.ttl).await,
        Ok(Status::Open { .. })
    ));
    assert_eq!(
        store.settle(&first, &first.amounts).await,
        Ok(Outcome::Settled)
    );
    store.sweep_backlog().await.unwrap();
    store.sweep(NonZeroUsize::MIN).await.unwrap();
    let load = store.load().unwrap();
    assert_eq!(
        (load.foreground.in_flight, load.foreground.rejected),
        (1, 1)
    );
    assert_eq!(
        (load.completion.admitted, load.maintenance.admitted),
        (2, 2)
    );
    read.await.unwrap();
    assert_eq!(store.usage(&Key(0)).await.unwrap().available(), 2);
}
