//! Inject wall samples only in the emulator test binary. The database still
//! owns the checkpoint, payer times, receipts and balances.
use super::*;

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Key(&'static str);

impl SpannerKey for Key {
    fn name(&self) -> &str {
        self.0
    }
}

impl Bucket for Key {
    fn policy(&self) -> Policy {
        Policy::Allowance { capacity: 100 }
    }
}

const A: Key = Key("a");
const B: Key = Key("b");

fn store(domain: &str, bounded: bool) -> Store {
    let port = std::env::var("QUOTA_EMULATOR_PORT")
        .unwrap()
        .parse()
        .unwrap();
    if bounded {
        Store::local_checkpointed(port, domain.to_string())
    } else {
        Store::local(port, domain.to_string())
    }
}

fn at(db: &mut Store, ms: u64) {
    db.emulator.wall = Some(ms);
}

async fn request(db: &Store, nonce: u128, ttl: u64) -> Request<Key> {
    Request {
        id: db.issue(nonce).await.unwrap(),
        amounts: BTreeMap::from([(A, 10)]),
        configs: BTreeMap::new(),
        ttl: Duration::from_millis(ttl),
    }
}

#[tokio::test]
#[ignore = "run mise run spanner:check"]
async fn compare_committed_writes() {
    for bounded in [false, true] {
        let mut db = store(if bounded { "coarse" } else { "exact" }, bounded);
        // 100 reports, alternating payers every 10 ms for one second.
        for i in 0..100 {
            at(&mut db, 1000 + 10 * i);
            let snapshot = db.report(&[if i % 2 == 0 { A } else { B }]).await.unwrap();
            assert_eq!(snapshot.as_of_ms, 1000 + 10 * i);
        }
        let counts = *db.emulator.counts.lock().unwrap();
        println!("{} ms, 100 reports: {counts:?}", db.emulator.step);
        assert_eq!(counts.reads, 200);
        assert_eq!(counts.receipts, 0);
        assert_eq!(counts.balances, counts.time_only);
        assert_eq!(
            (counts.clocks, counts.time_only),
            if bounded { (10, 90) } else { (100, 0) }
        );
    }
}

#[tokio::test]
#[ignore = "run mise run spanner:check"]
async fn local_time_propagates_across_payers() {
    let mut db = store("join", true);
    at(&mut db, 1099);
    assert_eq!(db.report(&[A]).await.unwrap().as_of_ms, 1099);
    let mut db = store("join", true);
    at(&mut db, 500);
    assert_eq!(db.report(&[B]).await.unwrap().as_of_ms, 1000);
    assert_eq!(db.report(&[B, A]).await.unwrap().as_of_ms, 1099);
    assert_eq!(db.report(&[B]).await.unwrap().as_of_ms, 1099);
    assert_eq!(store("join", false).issue(1).await, Err(Error::Backend));
}

#[tokio::test]
#[ignore = "run mise run spanner:check"]
async fn uncertain_admission_and_settlement() {
    let mut db = store("deadline", true);
    at(&mut db, 1000);
    let short = request(&db, 1, 99).await;
    let unavailable = Err(ReserveError::Failed(Error::Unavailable));
    assert_eq!(db.reserve(&short).await, unavailable);
    at(&mut db, 1010);
    let req = request(&db, 2, 1000).await;
    assert_eq!(
        db.reserve(&req).await,
        Ok(Status::Open {
            remaining: Duration::from_millis(911)
        })
    );
    at(&mut db, 2000);
    db.issue(3).await.unwrap();
    let usage = BTreeMap::from([(A, 3)]);
    assert_eq!(db.reserve(&req).await, unavailable);
    assert_eq!(
        db.renew(&req, Duration::from_secs(2)).await,
        Err(Error::Unavailable)
    );
    assert_eq!(db.settle(&req, &usage).await, Err(Error::Unavailable));
    assert_eq!(db.sweep(NonZeroUsize::MIN).await.unwrap(), 0);
    assert_eq!(
        db.report(&[A]).await.unwrap().payers[&A].usage.available(),
        90
    );
    at(&mut db, 2010);
    assert_eq!(db.sweep(NonZeroUsize::MIN).await.unwrap(), 1);
    at(&mut db, 1000);
    assert_eq!(db.settle(&req, &usage).await, Ok(Outcome::Expired));
    assert_eq!(
        db.report(&[A]).await.unwrap().payers[&A].usage.available(),
        90
    );
}

#[tokio::test]
#[ignore = "run mise run spanner:check"]
async fn delayed_cleanup_and_first_use() {
    let mut db = store("evict", true);
    at(&mut db, 1050);
    let req = request(&db, 1, 1000).await;
    let unused = request(&db, 2, 1000).await;
    assert!(matches!(db.reserve(&req).await, Ok(Status::Open { .. })));
    let usage = BTreeMap::from([(A, 3)]);
    assert_eq!(db.settle(&req, &usage).await, Ok(Outcome::Settled));
    at(&mut db, 61000);
    db.issue(3).await.unwrap();
    assert_eq!(
        db.reserve(&unused).await,
        Err(ReserveError::Failed(Error::Unavailable))
    );
    at(&mut db, 61050);
    assert_eq!(db.sweep(NonZeroUsize::MIN).await.unwrap(), 0);
    at(&mut db, 61100);
    assert_eq!(db.sweep(NonZeroUsize::MIN).await.unwrap(), 1);
    let mut db = store("evict", true);
    at(&mut db, 1050);
    assert_eq!(
        db.reserve(&req).await,
        Err(ReserveError::Failed(Error::OutsideWindow))
    );
    assert_eq!(
        db.report(&[A]).await.unwrap().payers[&A].usage.available(),
        97
    );
}

#[tokio::test]
#[ignore = "run mise run spanner:check"]
async fn compare_lease_cycles() {
    for bounded in [false, true] {
        for count in [1, 2] {
            let mut db = store(&format!("cycle-{bounded}-{count}"), bounded);
            for i in 0..20 {
                let t = 1000 + 50 * i;
                at(&mut db, t);
                let mut req = request(&db, i.into(), 1000).await;
                if count == 2 {
                    req.amounts.insert(B, 10);
                }
                at(&mut db, t + 10);
                assert!(matches!(db.reserve(&req).await, Ok(Status::Open { .. })));
                at(&mut db, t + 20);
                let usage = req.amounts.keys().map(|k| (*k, 2)).collect();
                assert_eq!(db.settle(&req, &usage).await, Ok(Outcome::Settled));
            }
            let counts = *db.emulator.counts.lock().unwrap();
            println!(
                "{} ms, 20 cycles, {count} payer(s): {counts:?}",
                db.emulator.step
            );
            assert_eq!(counts.reads, 60 + 40 + 40 * count);
            assert_eq!(counts.clocks, if bounded { 10 } else { 60 });
            assert_eq!(counts.balances, 40 * count);
            assert_eq!(counts.receipts, 40);
            assert_eq!(counts.time_only, 0);
            let snapshot = db.report(&[A, B][..count]).await.unwrap();
            for payer in snapshot.payers.values() {
                assert_eq!(payer.usage.available(), 60);
            }
        }
    }
}

#[tokio::test]
#[ignore = "run mise run spanner:check"]
async fn time_only_updates_preserve_balance_and_rollback_protection() {
    let mut db = store("partial", true);
    at(&mut db, 1000);
    let req = request(&db, 1, 1000).await;
    // An aligned sample writes a balance with no local timestamp.
    assert!(matches!(db.reserve(&req).await, Ok(Status::Open { .. })));
    at(&mut db, 1020);
    assert!(matches!(db.reserve(&req).await, Ok(Status::Open { .. })));
    at(&mut db, 1040);
    let mut denied = request(&db, 2, 1000).await;
    denied.amounts.insert(A, 100);
    assert!(matches!(
        db.reserve(&denied).await,
        Err(ReserveError::Denied { .. })
    ));
    let mut db = store("partial", true);
    at(&mut db, 500);
    let snapshot = db.report(&[A]).await.unwrap();
    assert_eq!(snapshot.as_of_ms, 1040);
    assert_eq!(snapshot.payers[&A].usage.available(), 90);
    at(&mut db, 1050);
    assert_eq!(
        db.settle(&req, &BTreeMap::from([(A, 4)])).await,
        Ok(Outcome::Settled)
    );
    at(&mut db, 500);
    let snapshot = db.report(&[A]).await.unwrap();
    assert_eq!(snapshot.as_of_ms, 1050);
    assert_eq!(snapshot.payers[&A].usage.available(), 96);
}

#[tokio::test]
#[ignore = "run mise run spanner:check"]
async fn sweep_merges_overlapping_payer_writes() {
    let mut db = store("overlap", true);
    at(&mut db, 1010);
    // Timestamp-only rows must still initialize from the supplied policy.
    db.report(&[A, B]).await.unwrap();
    for nonce in [1, 2] {
        let mut req = request(&db, nonce, 1000).await;
        if nonce == 2 {
            req.amounts.insert(B, 10);
        }
        assert!(matches!(db.reserve(&req).await, Ok(Status::Open { .. })));
    }
    let before = *db.emulator.counts.lock().unwrap();
    at(&mut db, 2020);
    assert_eq!(db.sweep(NonZeroUsize::new(2).unwrap()).await.unwrap(), 2);
    let after = *db.emulator.counts.lock().unwrap();
    assert_eq!(after.balances - before.balances, 2);
    assert_eq!(after.time_only, before.time_only);
    assert_eq!(after.reads - before.reads, 4);
    at(&mut db, 500);
    let snapshot = db.report(&[A, B]).await.unwrap();
    assert_eq!(snapshot.as_of_ms, 2020);
    assert_eq!(snapshot.payers[&A].usage.available(), 80);
    assert_eq!(snapshot.payers[&B].usage.available(), 90);
}
