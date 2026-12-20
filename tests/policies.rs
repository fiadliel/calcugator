//! Run the same admission and rollover trace against both stores.
use calcugator::{
    Bucket, Charge, MemoryClient, Policy, Recovery, ReserveError,
    leases::{MemoryStore, Outcome, QuotaStore, Request, ReservationId, Status},
};
use std::{collections::BTreeMap, num::NonZeroUsize, time::Duration};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Key {
    Credits,
    Window,
    Tokens,
    Slots,
}
use Key::{Credits, Slots, Tokens, Window};

impl Bucket for Key {
    fn policy(&self) -> Policy {
        match self {
            Credits => Policy::Allowance { capacity: 8 },
            Window => Policy::FixedWindow {
                capacity: 4,
                period_secs: 10.try_into().unwrap(),
                offset_secs: 2,
            },
            Tokens => Policy::TokenBucket {
                capacity: 8,
                refill_per_sec: 1,
            },
            Slots => Policy::Concurrent { capacity: 2 },
        }
    }
}

fn amounts(units: u64) -> BTreeMap<Key, u64> {
    BTreeMap::from([
        (Credits, units),
        (Window, units),
        (Tokens, units),
        (Slots, 1),
    ])
}

async fn trace(
    store: &impl QuotaStore<Key>,
    start: u64,
    mut tick: impl AsyncFnMut(u64),
    free: impl AsyncFn(Key) -> u64,
) {
    // All IDs issued before the boundary. The second hold opens after it.
    let request = |nonce| Request {
        configs: BTreeMap::new(),
        id: ReservationId {
            issued_ms: start,
            nonce,
        },
        ttl: Duration::from_secs(5),
        amounts: amounts(4),
    };
    let old = request(1);
    let next = request(2);
    let balances = async || {
        [
            free(Credits).await,
            free(Window).await,
            free(Tokens).await,
            free(Slots).await,
        ]
    };
    assert!(matches!(store.reserve(&old).await, Ok(Status::Open { .. })));
    tick(1_999).await;
    let Err(error @ ReserveError::Denied { .. }) = store.reserve(&next).await else {
        panic!("expected window denial")
    };
    assert_eq!(error.recovery(), Some(Recovery::RetryAfter { seconds: 1 }));
    assert_eq!(balances().await, [4, 0, 4, 1]);
    tick(2_000).await;
    assert!(matches!(
        store.reserve(&next).await,
        Ok(Status::Open { .. })
    ));
    assert_eq!(balances().await, [0, 0, 0, 0]);
    for _ in 0..2 {
        assert_eq!(
            store.settle(&old, &amounts(1)).await.unwrap(),
            Outcome::Settled
        );
        assert_eq!(balances().await, [3, 0, 3, 1]);
    }
    // The second ID predates the reset, but this refund belongs here.
    assert_eq!(
        store.settle(&next, &amounts(0)).await.unwrap(),
        Outcome::Settled
    );
    assert_eq!(balances().await, [7, 4, 7, 2]);
    let abandoned = request(3);
    assert!(matches!(
        store.reserve(&abandoned).await,
        Ok(Status::Open { .. })
    ));
    tick(7_000).await;
    assert_eq!(
        store.settle(&abandoned, &amounts(0)).await.unwrap(),
        Outcome::Expired
    );
    assert_eq!(balances().await, [3, 0, 4, 1]);
    store.sweep(NonZeroUsize::new(32).unwrap()).await.unwrap();
    assert_eq!(balances().await, [3, 0, 4, 2]);
    tick(32_000).await;
    store.sweep(NonZeroUsize::new(32).unwrap()).await.unwrap();
    assert_eq!(balances().await, [3, 4, 8, 2]);
}

#[tokio::test]
async fn memory_policies() {
    let store = MemoryStore::default();
    let mut previous = 0;
    let tick = async |now| {
        store
            .advance(Duration::from_millis(now - previous))
            .unwrap();
        previous = now;
    };
    trace(&store, 0, tick, async |key| {
        store.usage(&key).unwrap().available()
    })
    .await;
}

#[tokio::test]
async fn cancellation_releases_slots_and_charges_dispatched_usage_once() {
    let client = MemoryClient::manual(|k| {
        if *k == Slots {
            Charge::Fixed
        } else {
            Charge::Meter(0)
        }
    });
    let hold = client.reserve(amounts(4), [4]).await.unwrap();
    hold.dispatch([2]).unwrap();
    client.advance(Duration::from_secs(2)).unwrap();
    let later = client.reserve(amounts(4), [4]).await.unwrap();
    assert_eq!(client.usage(&Slots).unwrap().available(), 0);
    let Err(error) = client.reserve_one(Slots, 1).await else {
        panic!("overbooked")
    };
    assert!(matches!(error.recovery(), Some(Recovery::WaitForCapacity)));
    drop(hold);
    assert_eq!(client.usage(&Slots).unwrap().available(), 1);
    assert_eq!(client.usage(&Window).unwrap().available(), 0);
    drop(later);
    assert_eq!(client.usage(&Slots).unwrap().available(), 2);
    assert_eq!(client.usage(&Window).unwrap().available(), 4);
    assert_eq!(client.usage(&Credits).unwrap().available(), 6);
    assert_eq!(client.usage(&Tokens).unwrap().available(), 6);
}

#[tokio::test]
async fn manual_dispatch_expires_before_the_slot_can_be_reused() {
    let client = MemoryClient::manual(|_| Charge::Fixed);
    let old = client.reserve_one(Slots, 2).await.unwrap();
    client.advance(Duration::from_millis(59_900)).unwrap();
    let Err(error) = old.dispatch([1]) else {
        panic!("ignored dispatch margin")
    };
    assert_eq!(error.recovery(), Some(Recovery::Backoff));
    assert_eq!(client.usage(&Slots).unwrap().available(), 0);
    client.advance(Duration::from_millis(100)).unwrap();
    let next = client.reserve_one(Slots, 2).await.unwrap();
    assert!(old.dispatch([1]).is_err());
    drop(old);
    assert_eq!(client.usage(&Slots).unwrap().available(), 0);
    next.dispatch([1]).unwrap();
    drop(next);
    assert_eq!(client.usage(&Slots).unwrap().available(), 2);
}

#[cfg(feature = "redis")]
impl calcugator::redis::RedisKey for Key {
    fn redis_key(&self) -> String {
        format!("{self:?}")
    }
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn redis_policies() {
    use calcugator::redis::{RedisConfig, RedisStore};
    let url = std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap();
    let namespace = format!("policies_{}", rand::random::<u128>());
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
    let start = store.issue(0).await.unwrap().issued_ms / 10_000 * 10_000 + 60_000;
    let mut tick = async |ms: u64| {
        redis::cmd("SET")
            .arg(format!("calcugator:{{{namespace}}}:v1:clock"))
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
}
