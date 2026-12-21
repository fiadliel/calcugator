//! Exercise both directions of the Redis binding against the Python example.
#![cfg(feature = "redis")]

use calcugator::{
    Bucket, Policy, QuotaStore,
    leases::{Outcome, Request, Status},
    redis::{RedisConfig, RedisKey, RedisStore},
};
use std::{collections::BTreeMap, process::Command, time::Duration};

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum Payer {
    Provider,
    Tenant,
}

impl Bucket for Payer {
    fn policy(&self) -> Policy {
        match self {
            Self::Provider => Policy::Concurrent { capacity: 1 },
            Self::Tenant => Policy::Allowance { capacity: 10 },
        }
    }
}

impl RedisKey for Payer {
    fn redis_key(&self) -> String {
        match self {
            Self::Provider => "provider".into(),
            Self::Tenant => "tenant:ø".into(),
        }
    }
}

#[tokio::test]
#[ignore = "requires Python example dependencies and CALCUGATOR_TEST_REDIS_URL"]
async fn replay_across_languages() {
    use Payer::{Provider, Tenant};

    let namespace = format!("interop_{}", rand::random::<u128>());
    let store = RedisStore::new(RedisConfig {
        url: &std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap(),
        namespace: &namespace,
    })
    .unwrap();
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

    let status =
        Command::new(std::env::var_os("CALCUGATOR_PYTHON").unwrap_or_else(|| "python3".into()))
            .arg("examples/python/interop.py")
            .arg(&namespace)
            .arg(request.id.issued_ms.to_string())
            .status()
            .unwrap();
    assert!(status.success());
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
