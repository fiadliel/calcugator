//! Exercise both directions of the Redis binding against the Python example.
#![cfg(feature = "redis")]

use calcugator::{
    Bucket, Error, Policy, QuotaStore, Recovery, Schedule, Usage,
    leases::{Outcome, Request, ReservationId, Status},
    redis::{RedisConfig, RedisKey, RedisStore},
};
use std::{collections::BTreeMap, process::Command, time::Duration};

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum Payer {
    Calendar,
    Provider,
    Tenant,
}

impl Bucket for Payer {
    fn policy(&self) -> Policy {
        match self {
            Self::Calendar => Policy::ScheduledWindow {
                capacity: 1,
                schedule: 42,
            },
            Self::Provider => Policy::Concurrent { capacity: 1 },
            Self::Tenant => Policy::Allowance { capacity: 10 },
        }
    }
}

impl RedisKey for Payer {
    fn redis_key(&self) -> String {
        match self {
            Self::Calendar => "calendar".into(),
            Self::Provider => "provider".into(),
            Self::Tenant => "tenant:ø".into(),
        }
    }
}

fn isolated_store() -> (RedisStore, String, String) {
    let namespace = format!("interop_{}", rand::random::<u128>());
    let url = std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap();
    let store = RedisStore::new(RedisConfig {
        url: &url,
        namespace: &namespace,
    })
    .unwrap();
    (store, namespace, url)
}

fn python(namespace: &str, issued_ms: u64, args: &[&str]) {
    let status =
        Command::new(std::env::var_os("CALCUGATOR_PYTHON").unwrap_or_else(|| "python3".into()))
            .env_remove("PYTHONOPTIMIZE")
            .arg("examples/python/interop.py")
            .arg(namespace)
            .arg(issued_ms.to_string())
            .args(args)
            .status()
            .unwrap();
    assert!(status.success(), "Python interop failed for {args:?}");
}

#[tokio::test]
#[ignore = "requires Python example dependencies and CALCUGATOR_TEST_REDIS_URL"]
async fn replay_across_languages() {
    use Payer::{Provider, Tenant};

    let (store, namespace, _) = isolated_store();
    let mut request = Request {
        id: store.issue(u128::MAX).await.unwrap(),
        ttl: Duration::from_secs(30),
        amounts: BTreeMap::from([(Provider, 1), (Tenant, 5)]),
        configs: BTreeMap::new(),
    };
    assert!(matches!(
        store.reserve(&request).await,
        Ok(Status::Open { .. })
    ));

    python(&namespace, request.id.issued_ms, &[]);
    let usage = BTreeMap::from([(Provider, 1), (Tenant, 3)]);
    assert_eq!(store.settle(&request, &usage).await, Ok(Outcome::Settled));
    let mut extra = request.clone();
    extra.id.nonce = 43;
    extra.amounts = BTreeMap::from([(Tenant, 1)]);
    assert_eq!(store.usage(&Tenant).await.unwrap().available(), 0);
    assert_eq!(
        store
            .settle_actual(&extra, &BTreeMap::from([(Tenant, 2)]))
            .await,
        Ok(Outcome::Settled)
    );
    // Python already holds the only slot. A different ID would be denied.
    request.id.nonce = 42;
    assert_eq!(store.usage(&Provider).await.unwrap().available(), 0);
    // The earlier heartbeat cannot shorten Python's 90-second target.
    assert!(matches!(
        store.renew(&request, Duration::from_secs(45)).await,
        Ok(Status::Open { remaining }) if remaining > Duration::from_secs(45)
    ));
    assert_eq!(store.settle(&request, &usage).await, Ok(Outcome::Settled));
    assert_eq!(store.usage(&Tenant).await.unwrap().available(), 2);
    assert_eq!(store.usage(&Provider).await.unwrap().available(), 1);
}

#[tokio::test]
#[ignore = "requires Python example dependencies and CALCUGATOR_TEST_REDIS_URL"]
async fn calendar_across_languages() {
    for offset in [-3600, 3600] {
        calendar_exchange(offset).await;
    }
}

async fn calendar_exchange(offset: i64) {
    use Payer::Calendar;

    let (store, namespace, url) = isolated_store();
    let mut conn = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    // Pin the isolated namespace ahead of wall time to make exact expiry deterministic.
    let boundary = store.issue(0).await.unwrap().issued_ms / 1000 + 300;
    let mut clock = async |at: u64| {
        redis::cmd("SET")
            .arg(format!("calcugator:{{{namespace}}}:v1:clock"))
            .arg(at * 1000)
            .query_async::<()>(&mut conn)
            .await
            .unwrap();
    };
    clock(boundary - 1).await;
    let first = Schedule {
        period_id: 1,
        period: "day".into(),
        timezone: "Europe/Copenhagen".into(),
        tzdb_version: "rust".into(),
        starts_at: boundary - 86_400,
        ends_at: boundary,
        tolerance_secs: 7200,
    };
    store.publish_schedule(42, first.clone()).await.unwrap();
    let request = |nonce, issued_ms| Request {
        id: ReservationId { nonce, issued_ms },
        ttl: Duration::from_secs(30),
        amounts: BTreeMap::from([(Calendar, 1)]),
        configs: BTreeMap::new(),
    };
    let issued = (boundary - 1) * 1000;
    let old = request(1, issued);
    assert!(matches!(store.reserve(&old).await, Ok(Status::Open { .. })));
    let exchange = |phase: &str| python(&namespace, issued, &[phase, &offset.to_string()]);
    exchange("before");
    assert_eq!(store.schedule(42).await.unwrap(), Some(first.clone()));

    clock(boundary).await;
    exchange("rollover");
    let next = Schedule {
        period_id: 2,
        starts_at: boundary,
        ends_at: boundary + 86_400,
        ..first.clone()
    };
    store.publish_schedule(42, next.clone()).await.unwrap();
    assert_eq!(
        store.publish_schedule(42, first).await,
        Err(Error::RevisionConflict)
    );
    let end = next.ends_at.checked_add_signed(offset).unwrap();
    assert_eq!(
        store.schedule(42).await.unwrap(),
        Some(Schedule {
            tzdb_version: "python".into(),
            ends_at: end,
            ..next
        })
    );

    // Replay Python's lease, then retry its settlement of the old Rust lease.
    let active = request(2, boundary * 1000);
    assert!(matches!(
        store.reserve(&active).await,
        Ok(Status::Open { .. })
    ));
    assert_eq!(
        store.settle(&old, &BTreeMap::from([(Calendar, 0)])).await,
        Ok(Outcome::Settled)
    );
    assert_eq!(
        store.usage(&Calendar).await.unwrap(),
        Usage::Balance {
            capacity: 1,
            spent: 0,
            held: 1
        }
    );
    assert_eq!(
        store
            .reserve(&request(3, boundary * 1000))
            .await
            .unwrap_err()
            .recovery(),
        Some(Recovery::RetryAfter {
            seconds: end - boundary
        })
    );
    assert_eq!(
        store.settle(&active, &active.amounts).await,
        Ok(Outcome::Settled)
    );
    exchange("after");
}
