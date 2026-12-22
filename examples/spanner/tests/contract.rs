use calcugator::{Lease, Reservation};
use calcugator_spanner_example::{SpannerKey, Store};

include!("../../../spec/conformance.rs");

impl SpannerKey for Key {
    fn name(&self) -> &str {
        &self.0
    }
}

struct Database {
    store: Arc<Store>,
    now: u64,
}

impl Fixture for Database {
    type Store = Store;
    fn store(&self) -> &Arc<Store> {
        &self.store
    }
    async fn advance(&mut self, ms: u64) {
        self.now += ms;
        self.store.advance_floor(self.now).await.unwrap();
        assert_eq!(self.store.issue(0).await.unwrap().issued_ms, self.now);
    }
    async fn usage(&self, key: &Key) -> Usage {
        self.store
            .report(std::slice::from_ref(key))
            .await
            .unwrap()
            .payers[key]
            .usage
    }
    async fn admin(&self, _: &Scenario, op: &Operation) -> Value {
        panic!("unsupported administration operation {op:?}")
    }
}

fn local(domain: &str) -> Arc<Store> {
    let port = std::env::var("QUOTA_EMULATOR_PORT")
        .unwrap()
        .parse()
        .unwrap();
    Arc::new(Store::local(port, domain.into()))
}

#[tokio::test]
#[ignore = "run mise run spanner:check"]
async fn static_contract() {
    let suite = suite();
    let mut ran = 0;
    for scenario in suite.scenarios.iter().filter(|s| s.static_balances()) {
        let db = Database {
            store: local(&format!("case-{ran}")),
            now: 0,
        };
        scenario.run(db, suite.epoch_ms, None).await;
        ran += 1;
    }
    println!("Passed {ran} static contract scenarios");
    assert!(ran >= 10);
}

#[tokio::test]
#[ignore = "run mise run spanner:check"]
async fn external_reservation_and_replay() {
    let store = local("work");
    let other = local("other");
    let payer = Key("credits".into(), Rule::Allowance(10));
    let req = Request {
        id: store.issue(u128::MAX).await.unwrap(),
        amounts: BTreeMap::from([(payer.clone(), 7)]),
        configs: BTreeMap::new(),
        ttl: Duration::from_secs(30),
    };
    let (send, recv) = tokio::sync::oneshot::channel();
    let lease = Lease::acquire(store.clone(), req.clone(), move |report| {
        assert!(send.send(report).is_ok());
    })
    .await
    .unwrap();
    let reservation =
        Reservation::new(lease, [7], Duration::from_millis(100), |_| Charge::Meter(0)).unwrap();
    reservation.dispatch([6]).unwrap().finish([4]).unwrap();
    drop(reservation);
    let report = recv.await.unwrap();
    assert_eq!(report.send().await, Ok(Outcome::Settled));
    assert_eq!(report.send().await, Ok(Outcome::Settled));
    let reopened = local("work");
    assert!(matches!(
        reopened.reserve(&req).await,
        Ok(Status::Closed(Outcome::Settled))
    ));
    for (db, expected) in [(reopened, 6), (other, 10)] {
        let snapshot = db.report(std::slice::from_ref(&payer)).await.unwrap();
        assert_eq!(snapshot.payers[&payer].usage.available(), expected);
    }
}

#[tokio::test]
#[ignore = "run mise run spanner:check"]
async fn domain_clock_survives_cleanup_and_client_restart() {
    let db = local("rollback");
    let start = suite().epoch_ms;
    db.advance_floor(start).await.unwrap();
    let payer = Key("first".into(), Rule::Allowance(10));
    let req = Request {
        id: db.issue(1).await.unwrap(),
        amounts: BTreeMap::from([(payer.clone(), 2)]),
        configs: BTreeMap::new(),
        ttl: Duration::from_secs(1),
    };
    assert!(matches!(db.reserve(&req).await, Ok(Status::Open { .. })));
    let cutoff = start + 60_000;
    db.advance_floor(cutoff).await.unwrap();
    let limit = std::num::NonZeroUsize::MIN;
    assert_eq!(db.sweep(limit).await.unwrap(), 1);
    drop(db);

    // Wall time is behind both synthetic samples. A lower floor must be a no-op.
    let reopened = local("rollback");
    reopened.advance_floor(start).await.unwrap();
    let other = Key("second".into(), Rule::Allowance(10));
    assert_eq!(reopened.report(&[other]).await.unwrap().as_of_ms, cutoff);
    assert_eq!(reopened.issue(2).await.unwrap().issued_ms, cutoff);
    assert_eq!(reopened.sweep(limit).await.unwrap(), 0);
    assert_eq!(
        reopened.reserve(&req).await,
        Err(ReserveError::Failed(Error::OutsideWindow))
    );
    let snapshot = reopened.report(std::slice::from_ref(&payer)).await.unwrap();
    assert_eq!(snapshot.payers[&payer].usage.available(), 8);
}
