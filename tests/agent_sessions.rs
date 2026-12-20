//! One short lease per tool call. No worker holds a lease between turns.
use calcugator::{
    Bucket, BucketConfig, Charge, Error, Lease, MemoryStore, Policy, QuotaAdmin, QuotaClient,
    QuotaStore, Recovery, Reservation, ReserveError,
    leases::{Outcome, Request, ReservationId, SettlementReport, Status},
};
use futures::channel::oneshot;
use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc, time::Duration};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Payer {
    Global,
    Tenant(u64),
    Session(u64),
    Subagent(u64, u64),
    Provider,
}
use Payer::{Global, Provider, Session, Subagent, Tenant};

impl Bucket for Payer {
    fn policy(&self) -> Policy {
        match self {
            Global => Policy::Allowance { capacity: 40 },
            Tenant(_) => Policy::Allowance { capacity: 18 },
            Session(_) => Policy::Allowance { capacity: 12 },
            Subagent(..) => Policy::Allowance { capacity: 5 },
            Provider => Policy::Concurrent { capacity: 2 },
        }
    }
}

fn plan(revision: u64, capacity: u64) -> BucketConfig {
    BucketConfig {
        revision,
        policy: Policy::Allowance { capacity },
        charge: Charge::Meter(0),
    }
}

// The scheduler supplies globally unique session IDs and the trusted parent
// relationship. The tool gets only its cap, never a choice of payers.
fn step(
    id: ReservationId,
    tenant: BucketConfig,
    session: u64,
    child: Option<u64>,
    cap: u64,
) -> Request<Payer> {
    let mut amounts = BTreeMap::from([
        (Global, cap),
        (Tenant(7), cap),
        (Session(session), cap),
        (Provider, 1),
    ]);
    if let Some(child) = child {
        amounts.insert(Subagent(session, child), cap);
    }
    Request {
        id,
        ttl: Duration::from_secs(5),
        amounts,
        configs: BTreeMap::from([(Tenant(7), tenant)]),
    }
}

// Capture the drop-time report so the test can delay, lose or replay delivery.
async fn start<S: QuotaStore<Payer> + 'static>(
    store: &Arc<S>,
    request: &Request<Payer>,
) -> Result<
    (
        Reservation<Payer, 1>,
        oneshot::Receiver<SettlementReport<Payer, S>>,
    ),
    ReserveError<Payer>,
> {
    let (send, receive) = oneshot::channel();
    let lease = Lease::acquire(store.clone(), request.clone(), move |report| {
        let _ = send.send(report);
    })
    .await?;
    let hold = Reservation::new(
        lease,
        [request.amounts[&Global]],
        Duration::from_millis(100),
        |key| {
            if *key == Provider {
                Charge::Fixed
            } else {
                Charge::Meter(0)
            }
        },
    )
    .unwrap();
    Ok((hold, receive))
}

async fn parallel<S: QuotaStore<Payer> + 'static>(
    store: &Arc<S>,
    left: Request<Payer>,
    right: Request<Payer>,
) {
    // Each call fits alone. Only the session lacks capacity for both.
    let (first, second) = tokio::join!(start(store, &left), start(store, &right));
    let ((hold, report), denied, winner) = match (first, second) {
        (Ok(call), Err(reason @ ReserveError::Denied { .. })) => (call, reason, left),
        (Err(reason @ ReserveError::Denied { .. }), Ok(call)) => (call, reason, right),
        _ => panic!("expected exactly one admitted call"),
    };
    assert_eq!(denied.payer(), Some(&Session(1)));
    assert_eq!(denied.recovery(), Some(Recovery::WaitForCapacity));
    let cap = winner.amounts[&Global];
    hold.dispatch([cap]).unwrap().finish([3]).unwrap();
    drop(hold);
    let receipt = report.await.unwrap();
    for _ in 0..2 {
        assert_eq!(receipt.send().await.unwrap(), Outcome::Settled);
    }
    assert_eq!(
        store.reserve(&winner).await.unwrap(),
        Status::Closed(Outcome::Settled)
    );
}

async fn trace<S: QuotaStore<Payer> + QuotaAdmin<Payer> + 'static>(
    store: &Arc<S>,
    issued_ms: u64,
    mut tick: impl AsyncFnMut(u64),
    free: impl AsyncFn(Payer) -> u64,
) {
    let id = |nonce| ReservationId { issued_ms, nonce };
    let balances = async || {
        [
            free(Global).await,
            free(Tenant(7)).await,
            free(Session(1)).await,
            free(Subagent(1, 9)).await,
            free(Provider).await,
        ]
    };
    let initial = plan(1, 18);
    store.publish(Tenant(7), initial).await.unwrap();
    parallel(
        store,
        step(id(1), initial, 1, None, 7),
        step(id(2), initial, 1, None, 7),
    )
    .await;
    assert_eq!(balances().await, [37, 15, 9, 5, 2]);

    // Two generations of tenant policy overlap. Old work can still settle.
    let child = step(id(3), initial, 1, Some(9), 4);
    let (hold, report) = start(store, &child).await.unwrap();
    let call = hold.dispatch([4]).unwrap();
    assert_eq!(balances().await, [33, 11, 5, 1, 1]);
    let sibling = step(id(4), initial, 1, Some(9), 2);
    let denial = store.reserve(&sibling).await.unwrap_err();
    assert_eq!(denial.payer(), Some(&Subagent(1, 9)));
    let smaller = plan(2, 6);
    store.publish(Tenant(7), smaller).await.unwrap();
    let stale = step(id(5), initial, 2, None, 1);
    let denial = store.reserve(&stale).await.unwrap_err();
    assert_eq!(denial.recovery(), Some(Recovery::RefreshPlan));
    assert_eq!(denial.payer(), Some(&Tenant(7)));
    let other = step(id(6), smaller, 2, None, 1);
    let denial = store.reserve(&other).await.unwrap_err();
    assert_eq!(denial.payer(), Some(&Tenant(7)));
    assert_eq!(free(Session(2)).await, 12);
    call.finish([2]).unwrap();
    drop(hold);
    assert_eq!(
        report.await.unwrap().send().await.unwrap(),
        Outcome::Settled
    );
    assert_eq!(balances().await, [35, 1, 7, 3, 2]);

    let larger = plan(3, 25);
    store.publish(Tenant(7), larger).await.unwrap();
    // Cancel a queued turn, then one waiting on a provider with unknown usage.
    for (nonce, sent, remaining) in [(7, false, 7), (8, true, 5)] {
        let (hold, report) = start(store, &step(id(nonce), larger, 1, None, 2))
            .await
            .unwrap();
        let mut worker = Box::pin(async move {
            let _ticket = sent.then(|| hold.dispatch([2]).unwrap());
            std::future::pending::<()>().await;
        });
        assert!(futures::poll!(&mut worker).is_pending());
        drop(worker);
        assert_eq!(
            report.await.unwrap().send().await.unwrap(),
            Outcome::Settled
        );
        assert_eq!(free(Session(1)).await, remaining);
        assert_eq!(free(Provider).await, 2);
    }

    // Crash after dispatch. No report reaches the store before the deadline.
    let lost = step(id(9), larger, 1, None, 3);
    let (hold, report) = start(store, &lost).await.unwrap();
    hold.dispatch([3]).unwrap().finish([1]).unwrap();
    drop(hold);
    assert_eq!(balances().await, [30, 15, 2, 3, 1]);
    tick(5_000).await;
    assert_eq!(store.sweep(NonZeroUsize::MIN).await.unwrap(), 1);
    assert_eq!(
        report.await.unwrap().send().await.unwrap(),
        Outcome::Expired
    );
    assert_eq!(balances().await, [30, 15, 2, 3, 2]);

    // Abandonment needs no open lease. Removing old receipts cannot refill
    // a session, even when a different worker resumes it the next day.
    let day = 86_400_000;
    tick(day).await;
    let limit = NonZeroUsize::new(64).unwrap();
    assert!(store.sweep(limit).await.unwrap() > 0);
    let fresh = ReservationId {
        issued_ms: issued_ms + day,
        nonce: 10,
    };
    assert!(matches!(
        store.reserve(&step(fresh, larger, 1, None, 3)).await,
        Err(ReserveError::Denied { .. })
    ));
    assert_eq!(balances().await, [30, 15, 2, 3, 2]);
    lifecycle(
        store.as_ref(),
        fresh.issued_ms,
        async |elapsed| tick(day + elapsed).await,
        free,
    )
    .await;
}

fn assert_closed(error: &ReserveError<Payer>) {
    assert_eq!(error.payer(), Some(&Session(1)));
    assert_eq!(error.recovery(), Some(Recovery::AllowanceClosed));
}

async fn lifecycle<S: QuotaStore<Payer> + QuotaAdmin<Payer>>(
    store: &S,
    issued_ms: u64,
    mut tick: impl AsyncFnMut(u64),
    free: impl AsyncFn(Payer) -> u64,
) {
    let key = Session(1);
    assert!(matches!(
        store.retire_allowance(&key).await,
        Err(Error::InvalidBucket)
    ));
    assert!(matches!(
        store.close_allowance(Provider).await,
        Err(Error::InvalidBucket)
    ));
    let config = plan(1, 13);
    store.publish(key, config).await.unwrap();
    let request = |nonce, ttl| Request {
        id: ReservationId { issued_ms, nonce },
        ttl: Duration::from_secs(ttl),
        amounts: BTreeMap::from([(key, 1), (Provider, 1)]),
        configs: BTreeMap::from([(key, config)]),
    };
    let short = request(11, 5);
    let long = request(12, 90);
    for req in [&short, &long] {
        assert!(matches!(
            store.reserve(req).await.unwrap(),
            Status::Open { .. }
        ));
    }
    for _ in 0..2 {
        store.close_allowance(key).await.unwrap();
        assert_eq!(free(key).await, 0);
        assert!(!store.retire_allowance(&key).await.unwrap());
    }
    assert_eq!(
        store.publish(key, plan(2, 20)).await.unwrap_err(),
        Error::AllowanceClosed
    );
    assert_closed(&store.reserve(&request(13, 5)).await.unwrap_err());
    assert!(matches!(
        store.reserve(&short).await.unwrap(),
        Status::Open { .. }
    ));
    for _ in 0..2 {
        assert_eq!(
            store.settle(&short, &short.amounts).await.unwrap(),
            Outcome::Settled
        );
    }
    assert_eq!(free(Provider).await, 1);
    tick(60_000).await;
    assert_eq!(store.sweep(NonZeroUsize::MIN).await.unwrap(), 1);
    assert!(!store.retire_allowance(&key).await.unwrap());
    tick(90_000).await;
    assert_eq!(store.sweep(NonZeroUsize::MIN).await.unwrap(), 1);
    assert_eq!(free(Provider).await, 2);
    for _ in 0..2 {
        assert!(store.retire_allowance(&key).await.unwrap());
        store.close_allowance(key).await.unwrap();
        assert_eq!(
            store.publish(key, config).await.unwrap_err(),
            Error::AllowanceClosed
        );
        assert_eq!(free(key).await, 0);
    }
    // Even an unconfigured, zero-unit request must see the marker.
    let mut stale = request(14, 5);
    stale.id.issued_ms += 90_000;
    stale.configs.clear();
    stale.amounts.insert(key, 0);
    assert_closed(&store.reserve(&stale).await.unwrap_err());
    assert_eq!(free(Provider).await, 2);

    // Refunding a static session in full removes the balance, but its
    // settlement remains replayable until its receipt has been swept.
    let other = Session(2);
    let mut refunded = stale;
    refunded.id.nonce = 15;
    refunded.amounts = BTreeMap::from([(other, 2)]);
    assert!(matches!(
        store.reserve(&refunded).await.unwrap(),
        Status::Open { .. }
    ));
    store.close_allowance(other).await.unwrap();
    let usage = BTreeMap::from([(other, 0)]);
    assert_eq!(
        store.settle(&refunded, &usage).await.unwrap(),
        Outcome::Settled
    );
    assert!(!store.retire_allowance(&other).await.unwrap());
    tick(150_000).await;
    assert!(!store.retire_allowance(&other).await.unwrap());
    assert_eq!(store.sweep(NonZeroUsize::MIN).await.unwrap(), 1);
    assert!(store.retire_allowance(&other).await.unwrap());
}

// The same caller can use both clients. Administrative work starts on
// first poll, and only the backend controls how long receipts survive.
async fn configured_session(client: &(impl QuotaClient<Payer> + QuotaAdmin<Payer>)) -> bool {
    let tenant = Tenant(7);
    let session = Session(1);
    let config = BucketConfig {
        charge: Charge::Meter(1),
        ..plan(1, 10)
    };
    drop(client.publish(tenant, config));
    let unconfigured = client.reserve_one(tenant, 1).await.unwrap();
    drop(unconfigured);

    client.publish(tenant, config).await.unwrap();
    let amounts = BTreeMap::from([(session, 4), (tenant, 3)]);
    let Err(stale) = client
        .reserve(BTreeMap::from([(session, 4), (tenant, 4)]), [4, 3])
        .await
    else {
        panic!("missing tenant plan accepted")
    };
    assert_eq!(stale.payer(), Some(&tenant));
    assert_eq!(stale.recovery(), Some(Recovery::RefreshPlan));

    let hold = client
        .reserve_configured(amounts, [4, 3], BTreeMap::from([(tenant, config)]))
        .await
        .unwrap();
    let ticket = hold.dispatch([4, 3]).unwrap();
    client.close_allowance(session).await.unwrap();
    assert!(!client.retire_allowance(&session).await.unwrap());
    ticket.finish([2, 1]).unwrap();
    drop(hold);
    let Err(denial) = client.reserve_one(session, 1).await else {
        panic!("closed session admitted work")
    };
    assert_closed(&denial);
    client.retire_allowance(&session).await.unwrap()
}

#[tokio::test]
async fn memory_client_uses_shared_contract() {
    let client = calcugator::MemoryClient::manual(|_| Charge::Meter(0));
    assert!(configured_session(&client).await);
    assert_eq!(client.usage(&Tenant(7)).unwrap().available(), 9);
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn redis_client_uses_shared_contract() {
    use calcugator::redis::{RedisClient, RedisConfig, RedisStore};
    let store = Arc::new(
        RedisStore::new(RedisConfig {
            url: &std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap(),
            namespace: &format!("client_{}", rand::random::<u128>()),
        })
        .unwrap(),
    );
    let client =
        RedisClient::new(store.clone(), Duration::from_secs(5), |_| Charge::Meter(0)).unwrap();
    assert!(!configured_session(&client).await);
    client.shutdown().await;
    assert_eq!(store.usage(&Tenant(7)).await.unwrap().available(), 9);
}

#[tokio::test]
async fn local_client_has_no_replay_window() {
    let client = calcugator::MemoryClient::manual(|_| Charge::Meter(0));
    let key = Session(1);
    let hold = client.reserve_one(key, 4).await.unwrap();
    client.close_allowance(key).unwrap();
    assert!(!client.retire_allowance(&key).unwrap());
    hold.dispatch([4]).unwrap().finish([2]).unwrap();
    drop(hold);
    assert!(client.retire_allowance(&key).unwrap());
    assert_eq!(client.usage(&key).unwrap().available(), 0);
    let Err(error) = client.reserve_one(key, 1).await else {
        panic!("session reopened")
    };
    assert_closed(&error);
}

#[tokio::test]
async fn memory_agent_session() {
    let store = Arc::new(MemoryStore::default());
    let mut previous = 0;
    trace(
        &store,
        0,
        async |now| {
            store
                .advance(Duration::from_millis(now - previous))
                .unwrap();
            previous = now;
        },
        async |key| store.usage(&key).unwrap().available(),
    )
    .await;
}

#[cfg(feature = "redis")]
impl calcugator::redis::RedisKey for Payer {
    fn redis_key(&self) -> String {
        match self {
            Global => "global".into(),
            Tenant(id) => format!("tenant:{id}"),
            Session(id) => format!("session:{id}"),
            Subagent(session, id) => format!("agent:{session}:{id}"),
            Provider => "provider".into(),
        }
    }
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn redis_agent_session() {
    use calcugator::redis::{RedisConfig, RedisStore};
    let url = std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap();
    let namespace = format!("agents_{}", rand::random::<u128>());
    let store = Arc::new(
        RedisStore::new(RedisConfig {
            url: &url,
            namespace: &namespace,
        })
        .unwrap(),
    );
    let mut conn = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let start = store.issue(0).await.unwrap().issued_ms + 60_000;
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

    // Both expired and settled receipts have been swept. Retired sessions
    // retain only the marker, even if a published plan replaced the default.
    let prefix = format!("calcugator:{{{namespace}}}:v1");
    for hash in ["refs", "records"] {
        let count = redis::cmd("HLEN")
            .arg(format!("{prefix}:{hash}"))
            .query_async::<usize>(&mut conn)
            .await
            .unwrap();
        assert_eq!(count, 0, "{hash}");
    }
    for key in ["session:1", "session:2"] {
        for (hash, expected) in [("buckets", None), ("configs", Some("!"))] {
            let value = redis::cmd("HGET")
                .arg(format!("{prefix}:{hash}"))
                .arg(key)
                .query_async::<Option<String>>(&mut conn)
                .await
                .unwrap();
            assert_eq!(value.as_deref(), expected);
        }
    }
}
