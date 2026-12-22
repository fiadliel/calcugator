//! Run the static policy subset of the portable suite in an isolated schema.
use super::*;
use calcugator::postgres::{PostgresKey, PostgresStore, SCHEMA};
use diesel_async::{
    AsyncConnection, AsyncPgConnection, SimpleAsyncConnection,
    pooled_connection::{AsyncDieselConnectionManager, bb8::Pool},
};
use futures::FutureExt;
use std::time::{SystemTime, UNIX_EPOCH};

impl PostgresKey for Key {
    fn postgres_key(&self) -> std::borrow::Cow<'_, str> {
        self.0.as_str().into()
    }
}

struct Database {
    store: Arc<PostgresStore>,
    admin: AsyncPgConnection,
    now: u64,
}

impl Fixture for Database {
    type Store = PostgresStore;
    fn store(&self) -> &Arc<PostgresStore> {
        &self.store
    }
    async fn advance(&mut self, ms: u64) {
        self.now += ms;
        self.admin
            .batch_execute(&format!(
                "UPDATE quota_clock SET observed={} WHERE slot=0",
                self.now
            ))
            .await
            .unwrap();
        assert_eq!(self.store.issue(0).await.unwrap().issued_ms, self.now);
    }
    async fn usage(&self, key: &Key) -> Usage {
        self.store.usage(key).await.unwrap()
    }
    async fn admin(&self, _: &Scenario, op: &Operation) -> Value {
        panic!("unsupported PostgreSQL admin operation {op:?}");
    }
}

async fn isolated(test: impl AsyncFnOnce(Database)) {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let url = std::env::var("CALCUGATOR_TEST_POSTGRES_URL").unwrap();
    let schema = format!(
        "lease_{}_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    let mut setup = AsyncPgConnection::establish(&url).await.unwrap();
    setup
        .batch_execute(&format!(
            "BEGIN; CREATE SCHEMA {schema}; SET LOCAL search_path={schema}; {SCHEMA} COMMIT;"
        ))
        .await
        .unwrap();
    let result = std::panic::AssertUnwindSafe(async {
        let separator = if url.contains('?') { '&' } else { '?' };
        let scoped = format!("{url}{separator}options=-csearch_path%3D{schema}");
        let admin = AsyncPgConnection::establish(&scoped).await.unwrap();
        let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(scoped);
        let pool = Pool::builder().max_size(8).build(manager).await.unwrap();
        test(Database {
            store: Arc::new(PostgresStore::new(pool)),
            admin,
            now: 0,
        })
        .await;
    })
    .catch_unwind()
    .await;
    setup
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await
        .unwrap();
    if let Err(payload) = result {
        std::panic::resume_unwind(payload);
    }
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_POSTGRES_URL"]
async fn lease_contract() {
    let suite = suite();
    let mut ran = 0;
    for scenario in suite.scenarios {
        if !scenario.static_balances() {
            continue;
        }
        isolated(async |db| scenario.run(db, suite.epoch_ms, None).await).await;
        ran += 1;
    }
    assert!(ran >= 10);
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_POSTGRES_URL"]
async fn competing_replays_and_reports() {
    isolated(async |mut db| {
        db.advance(suite().epoch_ms).await;
        let store = &db.store;
        let credit = Key("credit".into(), Rule::Allowance(10));
        let slot = Key("slot".into(), Rule::Concurrent(1));
        let req = Request {
            id: store.issue(u128::MAX).await.unwrap(),
            ttl: Duration::from_secs(2),
            amounts: BTreeMap::from([(credit.clone(), 6), (slot.clone(), 1)]),
            configs: BTreeMap::new(),
        };
        let replies = futures::future::join_all((0..32).map(|_| store.reserve(&req))).await;
        assert!(
            replies
                .iter()
                .all(|reply| *reply == Ok(Status::Open { remaining: req.ttl }))
        );
        let keys = [credit.clone(), slot.clone()];
        let snapshot = store.report(&keys).await.unwrap();
        assert_eq!(snapshot.as_of_ms, db.now);
        assert_eq!(snapshot.payers[&credit].usage.available(), 4);
        assert_eq!(snapshot.payers[&slot].usage.available(), 0);
        let a = BTreeMap::from([(credit.clone(), 2), (slot.clone(), 0)]);
        let b = BTreeMap::from([(credit.clone(), 3), (slot.clone(), 1)]);
        let results = tokio::join!(store.settle(&req, &a), store.settle(&req, &b));
        let winner = match results {
            (Ok(Outcome::Settled), Err(Error::Conflict)) => &a,
            (Err(Error::Conflict), Ok(Outcome::Settled)) => &b,
            other => panic!("competing reports: {other:?}"),
        };
        assert_eq!(store.settle(&req, winner).await, Ok(Outcome::Settled));
        assert_eq!(
            store.usage(&credit).await.unwrap().available(),
            10 - winner[&credit]
        );
        assert_eq!(store.usage(&slot).await.unwrap().available(), 1);
        assert!(matches!(
            store.report(&[credit.clone(), credit]).await,
            Err(Error::InvalidBucket)
        ));
    })
    .await;
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_POSTGRES_URL"]
async fn competing_sweeps_and_stale_retries() {
    isolated(async |mut db| {
        use std::num::NonZeroUsize;
        db.advance(suite().epoch_ms).await;
        let store = db.store.clone();
        let credit = Key("credit".into(), Rule::Allowance(20));
        let slot = Key("slot".into(), Rule::Concurrent(8));
        let requests: Vec<_> = (0..24)
            .map(|nonce| Request {
                id: ReservationId {
                    issued_ms: db.now,
                    nonce,
                },
                ttl: Duration::from_secs(1),
                amounts: BTreeMap::from([(credit.clone(), 1), (slot.clone(), 1)]),
                configs: BTreeMap::new(),
            })
            .collect();
        let results = futures::future::join_all(requests.iter().map(|r| store.reserve(r))).await;
        let mut admitted = Vec::new();
        for (request, result) in requests.iter().zip(results) {
            match result {
                Ok(Status::Open { .. }) => admitted.push(request),
                Err(ReserveError::Denied {
                    payer,
                    recovery: Recovery::WaitForCapacity,
                }) if payer == slot => (),
                _ => panic!("unexpected admission result"),
            }
        }
        assert_eq!(admitted.len(), 8);
        db.advance(1000).await;
        let limit = NonZeroUsize::new(4).unwrap();
        let (a, b) = tokio::join!(store.sweep(limit), store.sweep(limit));
        assert_eq!((a, b), (Ok(4), Ok(4)));
        assert_eq!(store.usage(&credit).await.unwrap().available(), 12);
        assert_eq!(store.usage(&slot).await.unwrap().available(), 8);
        assert!(matches!(
            store.reserve(admitted[0]).await,
            Ok(Status::Closed(Outcome::Expired))
        ));
        db.advance(59_000).await;
        assert_eq!(store.sweep(NonZeroUsize::MAX).await, Ok(8));
        assert!(matches!(
            store.reserve(admitted[0]).await,
            Err(ReserveError::Failed(Error::OutsideWindow))
        ));
        assert_eq!(store.sweep(limit).await, Ok(0));
    })
    .await;
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_POSTGRES_URL"]
async fn overflow_preserves_the_hold() {
    isolated(async |mut db| {
        db.advance(suite().epoch_ms).await;
        let store = &db.store;
        let max = u64::from(u32::MAX);
        let credit = Key("credit".into(), Rule::Allowance(max));
        let slot = Key("slot".into(), Rule::Concurrent(3));
        let mut requests = Vec::new();
        for nonce in 0..3 {
            let req = Request {
                id: store.issue(nonce).await.unwrap(),
                ttl: Duration::from_secs(1),
                amounts: BTreeMap::from([(credit.clone(), 1), (slot.clone(), 1)]),
                configs: BTreeMap::new(),
            };
            assert!(matches!(store.reserve(&req).await, Ok(Status::Open { .. })));
            requests.push(req);
        }
        let cost = BTreeMap::from([(credit.clone(), max), (slot.clone(), 0)]);
        assert_eq!(
            store.settle_actual(&requests[0], &cost).await,
            Ok(Outcome::Settled)
        );
        assert_eq!(
            store.settle_actual(&requests[1], &cost).await,
            Err(Error::BalanceOverflow)
        );
        assert_eq!(
            store.usage(&credit).await.unwrap(),
            Usage::Balance {
                capacity: max,
                spent: max,
                held: 2
            }
        );
        assert_eq!(store.usage(&slot).await.unwrap().available(), 1);
        let refund = BTreeMap::from([(credit, 0), (slot, 0)]);
        assert_eq!(
            store.settle(&requests[2], &refund).await,
            Ok(Outcome::Settled)
        );
        assert_eq!(
            store.settle_actual(&requests[1], &cost).await,
            Ok(Outcome::Settled)
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_POSTGRES_URL"]
async fn database_clock_survives_cleanup() {
    isolated(async |mut db| {
        let id = db.store.issue(1).await.unwrap();
        assert!(id.issued_ms > 0);
        let req = Request {
            id,
            ttl: Duration::from_secs(30),
            amounts: BTreeMap::from([(Key("slot".into(), Rule::Concurrent(1)), 1)]),
            configs: BTreeMap::new(),
        };
        assert!(matches!(
            db.store.reserve(&req).await,
            Ok(Status::Open { .. })
        ));
        // Force the persisted time ahead of the server wall clock.
        db.advance(id.issued_ms + 60_000).await;
        assert_eq!(db.store.sweep(std::num::NonZeroUsize::MAX).await, Ok(1));
        assert!(matches!(
            db.store.reserve(&req).await,
            Err(ReserveError::Failed(Error::OutsideWindow))
        ));
        db.admin
            .batch_execute("DELETE FROM quota_clock WHERE slot=2")
            .await
            .unwrap();
        assert_eq!(db.store.issue(2).await, Err(Error::Backend));
    })
    .await;
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_POSTGRES_URL"]
async fn mixed_sweep_only_locks_open_payers() {
    isolated(async |mut db| {
        db.advance(suite().epoch_ms).await;
        let mut requests = Vec::new();
        for (i, name) in ["strict", "actual", "expired", "open"]
            .into_iter()
            .enumerate()
        {
            let req = Request {
                id: db.store.issue(i as u128).await.unwrap(),
                ttl: Duration::from_secs(if name == "open" { 60 } else { 1 }),
                amounts: BTreeMap::from([(Key(name.into(), Rule::Allowance(10)), 4)]),
                configs: BTreeMap::new(),
            };
            assert!(matches!(
                db.store.reserve(&req).await,
                Ok(Status::Open { .. })
            ));
            requests.push(req);
        }
        let store = &db.store;
        store
            .settle(&requests[0], &requests[0].amounts)
            .await
            .unwrap();
        store
            .settle_actual(&requests[1], &requests[1].amounts)
            .await
            .unwrap();
        db.advance(1000).await;
        assert_eq!(db.store.sweep(std::num::NonZeroUsize::MAX).await, Ok(1));
        db.advance(59_000).await;
        // Inspect transaction locks before commit. All four IDs are due together.
        db.admin
            .batch_execute(
                "DO $$
            DECLARE k bigint := hashtextextended('open',hashtext(current_schema()));
            BEGIN
                IF quota_sweep(256) <> 4 THEN RAISE EXCEPTION 'incomplete sweep'; END IF;
                IF (SELECT count(*) FROM pg_locks WHERE pid=pg_backend_pid()
                    AND locktype='advisory') <> 1 OR NOT EXISTS (
                    SELECT FROM pg_locks WHERE pid=pg_backend_pid() AND locktype='advisory'
                        AND objsubid=1 AND classid::bigint=((k >> 32) & 4294967295)
                        AND objid::bigint=(k & 4294967295))
                THEN RAISE EXCEPTION 'unexpected payer locks'; END IF;
            END $$;",
            )
            .await
            .unwrap();
        for req in requests {
            let key = req.amounts.keys().next().unwrap();
            assert_eq!(
                db.usage(key).await,
                Usage::Balance {
                    capacity: 10,
                    spent: 4,
                    held: 0
                }
            );
        }
        assert_eq!(db.store.sweep(std::num::NonZeroUsize::MAX).await, Ok(0));
    })
    .await;
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_POSTGRES_URL"]
async fn consume_retries_share_lease_capacity() {
    isolated(async |mut db| {
        db.advance(suite().epoch_ms).await;
        let store = db.store.clone();
        let a = Key("a".into(), Rule::Allowance(10));
        let b = Key("b".into(), Rule::Allowance(10));
        let hold = Request {
            id: store.issue(1).await.unwrap(),
            ttl: Duration::from_secs(30),
            amounts:BTreeMap::from([(b.clone(), 8)]),
            configs:BTreeMap::new(),
        };
        assert!(matches!(store.reserve(&hold).await, Ok(Status::Open {..})));
        let id = store.issue(2).await.unwrap();
        let costs = BTreeMap::from([(a.clone(), 7), (b.clone(), 3)]);
        assert!(matches!(store.consume(id, &costs).await,
            Err(ReserveError::Denied {payer, recovery: Recovery::WaitForCapacity}) if payer==b));
        assert_eq!(db.usage(&a).await.available(),10);
        assert!(matches!(store.consume(hold.id,&hold.amounts).await,Err(ReserveError::Failed(Error::Conflict))));
        assert_eq!(store.settle(&hold,&BTreeMap::from([(b.clone(), 1)])).await,Ok(Outcome::Settled));
        let results = futures::future::join_all((0..32).map(|_|store.consume(id,&costs))).await;
        assert!(results.iter().all(Result::is_ok));
        assert_eq!(db.usage(&a).await.available(),3);
        assert_eq!(db.usage(&b).await.available(),6);
        assert!(matches!(store.consume(id,&hold.amounts).await,Err(ReserveError::Failed(Error::Conflict))));
        let reused = Request {id, amounts:costs.clone(), ..hold};
        assert!(matches!(store.reserve(&reused).await,Err(ReserveError::Failed(Error::Conflict))));
        let other=store.issue(3).await.unwrap();
        assert!(matches!(store.consume(other,&costs).await,Err(ReserveError::Denied{payer,recovery:Recovery::RequestQuota}) if payer==a));
        let slot=BTreeMap::from([(Key("slot".into(),Rule::Concurrent(1)),1)]);
        assert!(matches!(store.consume(other,&slot).await,Err(ReserveError::Failed(Error::InvalidBucket))));
        db.advance(60_000).await;
        assert_eq!(store.sweep(std::num::NonZeroUsize::MAX).await,Ok(2));
        assert!(matches!(store.consume(id,&costs).await,Err(ReserveError::Failed(Error::OutsideWindow))));
        assert_eq!(db.usage(&b).await.available(),6);
    }).await;
}

#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_POSTGRES_URL"]
async fn overload_preserves_completion_and_maintenance() {
    isolated(async |mut db| {
        db.advance(suite().epoch_ms).await;
        let store = Arc::into_inner(db.store)
            .unwrap()
            .with_limits(calcugator::load::StoreLimits {
                foreground: 1,
                completion: 1,
                maintenance: 1,
                max_queued: 1,
                max_wait: Duration::from_millis(10),
            })
            .unwrap();
        let key = Key("credit".into(), Rule::Allowance(20));
        let req = Request {
            id: store.issue(1).await.unwrap(),
            ttl: Duration::from_secs(1),
            amounts: BTreeMap::from([(key.clone(), 4)]),
            configs: BTreeMap::new(),
        };
        assert!(matches!(store.reserve(&req).await, Ok(Status::Open { .. })));
        let other = store.issue(2).await.unwrap();
        let busy = store.issue(3).await.unwrap();
        let costs = BTreeMap::from([(Key("busy".into(), Rule::Allowance(5)), 1)]);
        db.admin
            .batch_execute("BEGIN; SELECT quota_lock(ARRAY['busy']);")
            .await
            .unwrap();
        let mut charge = Box::pin(store.consume(busy, &costs));
        assert!(futures::poll!(&mut charge).is_pending());
        assert!(matches!(
            store.consume(other, &req.amounts).await,
            Err(ReserveError::Failed(Error::Overloaded))
        ));
        assert_eq!(
            store.settle_actual(&req, &req.amounts).await,
            Ok(Outcome::Settled)
        );
        assert_eq!(store.sweep(std::num::NonZeroUsize::MIN).await, Ok(0));
        let load = store.load().unwrap();
        assert_eq!(
            (load.foreground.in_flight, load.foreground.timed_out),
            (1, 1)
        );
        assert_eq!(
            (load.completion.admitted, load.maintenance.admitted),
            (1, 1)
        );
        db.admin.batch_execute("COMMIT").await.unwrap();
        charge.await.unwrap();
        assert_eq!(store.usage(&key).await.unwrap().available(), 16);
        store.consume(other, &req.amounts).await.unwrap();
        assert_eq!(store.usage(&key).await.unwrap().available(), 12);
    })
    .await;
}
