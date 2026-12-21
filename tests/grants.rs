//! Exercise the same creation, closure and cleanup boundaries on both stores.
use calcugator::{
    Bucket, BucketConfig, Charge, Error, GrantSettlement, MemoryClient, MemoryStore, Policy,
    QuotaAdmin, QuotaStore, Recovery,
    leases::{Outcome, Request, ReservationId, Status},
};
use std::{collections::BTreeMap, num::NonZeroUsize, time::Duration};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Session(u8, u64);

impl Bucket for Session {
    fn policy(&self) -> Policy {
        Policy::Grant {
            capacity: 10,
            create_before_ms: self.1,
        }
    }
}

#[cfg(feature = "redis")]
impl calcugator::redis::RedisKey for Session {
    fn redis_key(&self) -> String {
        format!("session:{}:{}", self.0, self.1)
    }
}

fn request(key: Session, issued_ms: u64, nonce: u128) -> Request<Session> {
    Request {
        id: ReservationId { issued_ms, nonce },
        ttl: Duration::from_secs(2),
        amounts: BTreeMap::from([(key, 3)]),
        configs: BTreeMap::new(),
    }
}

async fn drain(store: &impl QuotaStore<Session>) {
    for _ in 0..20 {
        if store.sweep(NonZeroUsize::MIN).await.unwrap() == 0 {
            return;
        }
    }
    panic!("cleanup stalled");
}

async fn abandon<S: QuotaStore<Session> + QuotaAdmin<Session>>(store: &S, start: u64) {
    for units in [0, 1] {
        let key = Session(4 + units, start + 100);
        let mut req = request(key, start, 10 + u128::from(units));
        req.amounts.insert(key, u64::from(units));
        store.create_grant(key).await.unwrap();
        assert!(matches!(store.reserve(&req).await, Ok(Status::Open { .. })));
        store.close_allowance(key).await.unwrap();
    }
}

async fn trace<S: QuotaStore<Session> + QuotaAdmin<Session>>(
    store: &S,
    start: u64,
    mut tick: impl AsyncFnMut(u64),
    available: impl AsyncFn(Session) -> u64,
) {
    lifecycle(store, start, &mut tick, available).await;
    precision_boundary(store, start, tick).await;
}

async fn lifecycle<S: QuotaStore<Session> + QuotaAdmin<Session>>(
    store: &S,
    start: u64,
    mut tick: impl AsyncFnMut(u64),
    available: impl AsyncFn(Session) -> u64,
) {
    abandon(store, start).await;
    let cutoff = start + 100;
    let key = Session(1, cutoff);
    let cancelled = Session(2, cutoff);
    let plan = BucketConfig {
        revision: 1,
        policy: Policy::Grant {
            capacity: 12,
            create_before_ms: cutoff,
        },
        charge: Charge::Meter(0),
    };
    let first = request(key, start, 1);
    assert_eq!(available(key).await, 0);
    assert_eq!(store.publish(key, plan).await, Err(Error::AllowanceClosed));
    assert_eq!(
        store.reserve(&first).await.unwrap_err().recovery(),
        Some(Recovery::AllowanceClosed)
    );
    store.close_allowance(cancelled).await.unwrap();
    assert_eq!(
        store.create_grant(cancelled).await,
        Err(Error::AllowanceClosed)
    );
    assert!(!store.retire_allowance(&cancelled).await.unwrap());

    store.create_grant(key).await.unwrap();
    assert!(matches!(
        store.reserve(&first).await,
        Ok(Status::Open { .. })
    ));
    store.settle(&first, &first.amounts).await.unwrap();
    store.create_grant(key).await.unwrap();
    assert_eq!(available(key).await, 7);
    store.publish(key, plan).await.unwrap();
    let changed = BucketConfig {
        revision: 2,
        policy: Session(1, cutoff + 1).policy(),
        ..plan
    };
    assert_eq!(store.publish(key, changed).await, Err(Error::InvalidBucket));
    let mut invalid = request(key, start, 7);
    invalid.configs.insert(key, changed);
    assert_eq!(
        store.reserve(&invalid).await,
        Err(Error::InvalidBucket.into())
    );
    tick(100).await;
    drain(store).await;
    assert_eq!(
        store.create_grant(cancelled).await,
        Err(Error::AllowanceClosed)
    );
    assert_eq!(
        store.create_grant(Session(3, cutoff)).await,
        Err(Error::AllowanceClosed)
    );
    store.create_grant(key).await.unwrap();
    assert_eq!(available(key).await, 9);
    let mut second = request(key, cutoff, 2);
    second.configs.insert(key, plan);
    assert!(matches!(
        store.reserve(&second).await,
        Ok(Status::Open { .. })
    ));
    store.close_allowance(key).await.unwrap();
    drain(store).await;
    assert_eq!(store.create_grant(key).await, Err(Error::AllowanceClosed));
    assert_eq!(
        store
            .reserve(&request(key, cutoff, 3))
            .await
            .unwrap_err()
            .payer(),
        Some(&key)
    );
    assert_eq!(
        store.settle(&second, &second.amounts).await,
        Ok(Outcome::Settled)
    );
    assert!(!store.retire_allowance(&key).await.unwrap());
    assert_eq!(
        store.reserve(&second).await,
        Ok(Status::Closed(Outcome::Settled))
    );
    tick(2000).await;
    drain(store).await;
    for id in [4, 5] {
        assert!(!store.retire_allowance(&Session(id, cutoff)).await.unwrap());
    }
    tick(60_000).await;
    drain(store).await;
    assert!(!store.retire_allowance(&key).await.unwrap());
    tick(60_100).await;
    // The last receipt reclaims the closed grant in the same sweep.
    assert_eq!(store.sweep(NonZeroUsize::MIN).await.unwrap(), 1);
    assert_eq!(store.sweep(NonZeroUsize::MIN).await.unwrap(), 0);
    assert_eq!(available(key).await, 0);
    assert_eq!(store.create_grant(key).await, Err(Error::AllowanceClosed));
    store.close_allowance(key).await.unwrap();
}

async fn precision_boundary<S: QuotaStore<Session> + QuotaAdmin<Session>>(
    store: &S,
    start: u64,
    mut tick: impl AsyncFnMut(u64),
) {
    // Redis cjson preserves 14 significant digits. Both stores must reject
    // the first unsupported deadline and retain the largest valid one.
    assert_eq!(
        store.create_grant(Session(7, 100_000_000_000_000)).await,
        Err(Error::InvalidBucket)
    );
    let last = Session(7, 99_999_999_999_999);
    store.create_grant(last).await.unwrap();
    store.create_grant(last).await.unwrap();
    store.close_allowance(last).await.unwrap();
    tick(last.1 - start - 1).await;
    assert!(!store.retire_allowance(&last).await.unwrap());

    tick(last.1 - start).await;
    drain(store).await;
    assert!(store.retire_allowance(&last).await.unwrap());
    assert_eq!(store.create_grant(last).await, Err(Error::AllowanceClosed));
}

#[tokio::test]
async fn memory_grants() {
    let store = MemoryStore::default();
    let mut last = 0;
    trace(
        &store,
        0,
        async |ms| {
            store.advance(Duration::from_millis(ms - last)).unwrap();
            last = ms;
        },
        async |key| store.usage(&key).unwrap().available(),
    )
    .await;
}

#[tokio::test]
async fn local_finalization_retains_expired_debits() {
    let client = MemoryClient::manual(|_| Charge::Meter(0));
    let key = Session(1, 10);
    client.create_grant(key).unwrap();
    let hold = client
        .reserve(BTreeMap::from([(key, 2)]), [2])
        .await
        .unwrap();
    assert_eq!(
        QuotaAdmin::finalize_grant(&client, &key).await,
        Ok(GrantSettlement::Draining { spent: 0, held: 2 })
    );
    client.close_allowance(key).unwrap();
    client.advance(Duration::from_secs(60)).unwrap();
    assert_eq!(
        client.finalize_grant(&key),
        Ok(GrantSettlement::Final { spent: 2 })
    );
    drop(hold);
    client.advance(Duration::from_secs(1)).unwrap();
    assert_eq!(
        client.finalize_grant(&key),
        Ok(GrantSettlement::Final { spent: 2 })
    );
    assert!(client.retire_allowance(&key).unwrap());
    assert_eq!(client.finalize_grant(&key), Err(Error::AllowanceClosed));
}

#[tokio::test]
async fn local_grant_waits_for_dispatch() {
    let client = MemoryClient::manual(|_| Charge::Meter(0));
    let key = Session(1, 10);
    QuotaAdmin::create_grant(&client, key).await.unwrap();
    let hold = client
        .reserve(BTreeMap::from([(key, 2)]), [2])
        .await
        .unwrap();
    client.close_allowance(key).unwrap();
    client.advance(Duration::from_millis(10)).unwrap();
    assert!(!client.retire_allowance(&key).unwrap());
    drop(hold);
    assert!(client.retire_allowance(&key).unwrap());
    assert_eq!(client.create_grant(key), Err(Error::AllowanceClosed));
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn redis_grants() {
    use calcugator::redis::{RedisConfig, RedisStore};
    let url = std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap();
    let namespace = format!("grants_{}", rand::random::<u128>());
    let config = RedisConfig {
        url: &url,
        namespace: &namespace,
    };
    let store = RedisStore::new(config).unwrap();
    let mut conn = redis::Client::open(url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let prefix = format!("calcugator:{{{namespace}}}:v1");
    // Run ahead of wall time to simulate reconnecting to a slower clock.
    let start = store.issue(0).await.unwrap().issued_ms + 60_000;
    let mut tick = async |ms: u64| {
        redis::cmd("SET")
            .arg(format!("{prefix}:clock"))
            .arg(start + ms)
            .query_async::<()>(&mut conn)
            .await
            .unwrap();
    };
    tick(0).await;
    trace(&store, start, tick, async |key| {
        store.usage(&key).await.unwrap().available()
    })
    .await;
    let recovered = RedisStore::new(config).unwrap();
    assert!(recovered.issue(1).await.unwrap().issued_ms >= start + 60_100);
    assert_eq!(
        recovered.create_grant(Session(1, start + 100)).await,
        Err(Error::AllowanceClosed)
    );
    for suffix in [
        "configs",
        "refs",
        "buckets",
        "cleanup",
        "records",
        "deadlines",
    ] {
        assert!(
            !redis::cmd("EXISTS")
                .arg(format!("{prefix}:{suffix}"))
                .query_async::<bool>(&mut conn)
                .await
                .unwrap(),
            "{suffix}"
        );
    }
}
