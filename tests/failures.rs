//! Real process and transport failures. See docs/development/failures.md.
#![cfg(all(unix, feature = "redis"))]

#[path = "failures/server.rs"]
mod server;

use calcugator::{
    Bucket, Charge, Error, Policy, QuotaReporter, QuotaStore, ReserveError, Telemetry, Usage,
    leases::{Outcome, Request, Status},
    redis::{RedisClient, RedisKey, RedisStore, SettlementTiming, SweeperConfig},
};
use server::{Cut, Server};
use std::{collections::BTreeMap, num::NonZeroUsize, process::Command, sync::Arc, time::Duration};

// Keep the namespace clock ahead of wall time, including across Redis restarts.
const START: u64 = 4_102_444_800_000;
const LIMIT: u64 = 10_000;
const SLOTS: u64 = 16;
const ONE: NonZeroUsize = NonZeroUsize::MIN;
const REQUEST_MS: u64 = 8_000;
const DELIVERY_MS: u64 = 5_000;
// RedisClient adds the dispatch margin and settlement budget to the request.
const LEASE_MS: u64 = REQUEST_MS + DELIVERY_MS + 100;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Key {
    Credits,
    Slots,
}
use Key::{Credits, Slots};

impl Bucket for Key {
    fn policy(&self) -> Policy {
        match self {
            Credits => Policy::Allowance { capacity: LIMIT },
            Slots => Policy::Concurrent { capacity: SLOTS },
        }
    }
}

impl RedisKey for Key {
    fn redis_key(&self) -> String {
        match self {
            Credits => "credits".into(),
            Slots => "slots".into(),
        }
    }
}

fn amounts(credits: u64) -> BTreeMap<Key, u64> {
    BTreeMap::from([(Credits, credits), (Slots, 1)])
}

fn client(store: Arc<RedisStore>) -> RedisClient<Key> {
    RedisClient::new_with_timing(
        store,
        Duration::from_millis(REQUEST_MS),
        |key| {
            if *key == Credits {
                Charge::Meter(0)
            } else {
                Charge::Fixed
            }
        },
        SettlementTiming {
            attempt: Duration::from_secs(2),
            total: Duration::from_millis(DELIVERY_MS),
        },
    )
    .unwrap()
}

async fn request(store: &RedisStore, nonce: u128) -> Request<Key> {
    Request {
        id: store.issue(nonce).await.unwrap(),
        ttl: Duration::from_secs(1),
        amounts: amounts(5),
        configs: BTreeMap::new(),
    }
}

async fn balances(store: &RedisStore, spent: u64, held: u64) {
    let report = store.report(&[Credits, Slots]).await.unwrap();
    assert_eq!(
        report.payers[&Credits].usage,
        Usage::Balance {
            capacity: LIMIT,
            spent,
            held: 5 * held
        }
    );
    assert_eq!(
        report.payers[&Slots].usage,
        Usage::Balance {
            capacity: SLOTS,
            spent: 0,
            held
        }
    );
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn cached_issuance_shares_outages_and_recovers() {
    let server = Server::new();
    server.advance_to(START);
    server.store().issue(0).await.unwrap();
    // Interrupt a pending read so all callers overlap. A missing Unix
    // socket can fail synchronously before the second caller is polled.
    let (store, cut) = server.cut("time", Cut::Before);
    let (telemetry, events) = Telemetry::channel(64.try_into().unwrap());
    let store = store.with_telemetry(telemetry);
    let wave = || futures::future::join_all((0..32).map(|nonce| store.issue_cached(nonce)));
    assert!(
        wave()
            .await
            .iter()
            .all(|result| *result == Err(Error::Unavailable))
    );
    cut.join().unwrap();
    for (nonce, id) in (0..).zip(wave().await) {
        let id = id.unwrap();
        assert_eq!((id.issued_ms, id.nonce), (START, nonce));
    }
    assert_eq!(
        events
            .try_iter()
            .filter(|e| e.name == "attempt" && e.operation == "time")
            .count(),
        2
    );
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn cached_issuance_shares_reads_and_refreshes_only_on_new_admission() {
    let server = Server::new();
    server.advance_to(START);
    let (telemetry, events) = Telemetry::channel(64.try_into().unwrap());
    let store = server.store().with_telemetry(telemetry);
    let ids = futures::future::join_all((0..32).map(|nonce| store.issue_cached(nonce))).await;
    for (nonce, id) in (0..).zip(ids) {
        let id = id.unwrap();
        assert_eq!((id.issued_ms, id.nonce), (START, nonce));
    }
    let req = Request {
        id: store.issue_cached(32).await.unwrap(),
        ttl: Duration::from_secs(5),
        amounts: amounts(5),
        configs: BTreeMap::new(),
    };
    server.advance_to(START + 100);
    assert!(matches!(store.reserve(&req).await, Ok(Status::Open { .. })));
    assert_eq!(store.issue_cached(33).await.unwrap().issued_ms, START + 100);
    server.advance_to(START + 200);
    assert!(matches!(store.reserve(&req).await, Ok(Status::Open { .. })));
    assert_eq!(store.issue_cached(34).await.unwrap().issued_ms, START + 100);
    assert_eq!(
        events
            .try_iter()
            .filter(|e| e.name == "attempt" && e.operation == "time")
            .count(),
        1
    );
    balances(&store, 0, 1).await;
    assert_eq!(store.settle(&req, &amounts(2)).await, Ok(Outcome::Settled));
    balances(&store, 2, 0).await;
    server.advance_to(START + 61_000);
    let stale = Request {
        id: store.issue_cached(35).await.unwrap(),
        ..req
    };
    assert_eq!(
        store.reserve(&stale).await,
        Err(ReserveError::Failed(Error::OutsideWindow))
    );
    assert_eq!(
        store.issue_cached(36).await.unwrap().issued_ms,
        START + 61_000
    );
    balances(&store, 2, 0).await;
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn reserve_disconnects_on_both_sides_of_commit() {
    for point in [Cut::Before, Cut::After] {
        let server = Server::new();
        server.advance_to(START);
        let direct = server.store();
        // Preload the Lua script independently of the connection being interrupted.
        let req = request(&direct, 1).await;
        let (store, cut) = server.cut("reserve", point);
        let (telemetry, events) = Telemetry::channel(16.try_into().unwrap());
        let store = store.with_telemetry(telemetry);
        let first = store.reserve(&req).await;
        cut.join().unwrap();
        assert_eq!(
            first,
            Err(ReserveError::Failed(Error::Unavailable)),
            "{point:?}"
        );
        balances(&direct, 0, u64::from(point == Cut::After)).await;
        server.advance_to(START + 100);
        let remaining = if point == Cut::After { 900 } else { 1000 };
        assert_eq!(
            store.reserve(&req).await,
            Ok(Status::Open {
                remaining: Duration::from_millis(remaining)
            })
        );
        balances(&direct, 0, 1).await;
        assert_eq!(store.settle(&req, &amounts(2)).await, Ok(Outcome::Settled));
        balances(&direct, 2, 0).await;
        assert_eq!(
            events.try_iter().filter(|e| e.name == "reserved").count(),
            usize::from(point == Cut::Before)
        );
    }
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn client_retries_ambiguous_reservations_and_settlements() {
    for (op, point) in [
        ("reserve", Cut::Before),
        ("reserve", Cut::After),
        ("settle", Cut::Before),
        ("settle", Cut::After),
    ] {
        let server = Server::new();
        server.advance_to(START);
        let direct = server.store();
        direct.issue(0).await.unwrap();
        let (store, cut) = server.cut(op, point);
        let (telemetry, events) = Telemetry::channel(32.try_into().unwrap());
        let client = client(Arc::new(store.with_telemetry(telemetry)));
        let hold = client.reserve(amounts(5), [5]).await.unwrap();
        balances(&direct, 0, 1).await;
        hold.dispatch([5]).unwrap().finish([2]).unwrap();
        drop(hold);
        tokio::time::timeout(Duration::from_secs(8), client.shutdown())
            .await
            .unwrap();
        cut.join().unwrap();
        balances(&direct, 2, 0).await;
        let events: Vec<_> = events.try_iter().collect();
        let count = |name| events.iter().filter(|e| e.name == name).count();
        let attempts = |operation| {
            events
                .iter()
                .filter(|e| e.operation == operation && e.name == "attempt")
                .count()
        };
        assert_eq!(
            attempts("reserve"),
            1 + usize::from(op == "reserve"),
            "{events:?}"
        );
        assert_eq!(
            attempts("settle"),
            1 + usize::from(op == "settle"),
            "{events:?}"
        );
        assert_eq!(attempts("time"), 1, "{events:?}");
        assert_eq!(count("backend_failure"), 1, "{events:?}");
        assert_eq!(count("settlement_unconfirmed"), 0);
        // The lost success reply also loses its telemetry, even after replay.
        assert_eq!(
            count("reserved"),
            usize::from(op != "reserve" || point == Cut::Before)
        );
        let observed = usize::from(op != "settle" || point == Cut::Before);
        assert_eq!(count("settled"), observed);
        assert_eq!(count("refunded"), observed);
    }
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn outage_exhausts_retries_then_expiry_recovers_slots() {
    for capacity in [32, 1] {
        let mut server = Server::new();
        server.advance_to(START);
        let (telemetry, events) = Telemetry::channel(capacity.try_into().unwrap());
        let store = Arc::new(server.store().with_telemetry(telemetry.clone()));
        let client = client(store.clone());
        let hold = client.reserve(amounts(5), [5]).await.unwrap();
        hold.dispatch([5]).unwrap().finish([1]).unwrap();
        let before_outage = telemetry.dropped();
        server.crash();
        drop(hold);
        tokio::time::timeout(Duration::from_secs(8), client.shutdown())
            .await
            .unwrap();
        let stats = client.settlement_stats().unwrap();
        assert_eq!(
            (stats.pending, stats.confirmed, stats.unconfirmed),
            (0, 0, 1)
        );
        assert_eq!(stats.oldest_pending, None);
        if capacity == 1 {
            assert!(telemetry.dropped() > before_outage);
        } else {
            let events: Vec<_> = events
                .try_iter()
                .filter(|e| e.operation == "settle")
                .collect();
            assert_eq!(
                events.iter().filter(|e| e.name == "attempt").count(),
                2,
                "{events:?}"
            );
            assert_eq!(
                events
                    .iter()
                    .filter(|e| e.name == "backend_failure")
                    .count(),
                2
            );
            assert_eq!(
                events
                    .iter()
                    .filter(|e| e.name == "settlement_unconfirmed")
                    .count(),
                1
            );
        }
        server.start();
        balances(&store, 0, 1).await;
        server.advance_to(START + LEASE_MS);
        assert_eq!(store.sweep(ONE).await.unwrap(), 1);
        balances(&store, 5, 0).await;
        assert_eq!(store.sweep(ONE).await.unwrap(), 0);
    }
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn worker_disappears_during_dispatch() {
    const WORKER: &str = "CALCUGATOR_TEST_WORKER_SOCKET";
    if let Ok(url) = std::env::var(WORKER) {
        assert!(url.starts_with("redis+unix:///tmp/calcugator-"));
        let client = client(Arc::new(server::store(&url)));
        let hold = client.reserve(amounts(5), [5]).await.unwrap();
        let _in_flight = hold.dispatch([5]).unwrap();
        // Exit without running either destructor or draining the Tokio runtime.
        std::process::exit(42);
    }
    let server = Server::new();
    server.advance_to(START);
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "worker_disappears_during_dispatch"])
        .env(WORKER, server.url())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(42));
    let store = server.store();
    balances(&store, 0, 1).await;
    server.advance_to(START + LEASE_MS - 1);
    assert_eq!(store.sweep(ONE).await.unwrap(), 0);
    server.advance_to(START + LEASE_MS);
    assert_eq!(store.sweep(ONE).await.unwrap(), 1);
    balances(&store, 5, 0).await;
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn restart_preserves_receipts_and_clock_across_time_jumps() {
    let mut server = Server::new();
    server.advance_to(START);
    let store = server.store();
    let settled = request(&store, 1).await;
    let live = request(&store, 2).await;
    for req in [&settled, &live] {
        assert!(matches!(store.reserve(req).await, Ok(Status::Open { .. })));
    }
    assert_eq!(
        store.settle(&settled, &amounts(2)).await,
        Ok(Outcome::Settled)
    );
    server.advance_to(START + 400);
    server.crash();
    server.start();
    // Redis TIME is behind the retained high-water mark on the replacement process.
    let store = server.store();
    assert_eq!(store.issue(3).await.unwrap().issued_ms, START + 400);
    assert_eq!(
        store.reserve(&live).await,
        Ok(Status::Open {
            remaining: Duration::from_millis(600)
        })
    );
    assert_eq!(
        store.reserve(&settled).await,
        Ok(Status::Closed(Outcome::Settled))
    );
    assert_eq!(
        store.settle(&settled, &amounts(1)).await,
        Err(Error::Conflict)
    );
    balances(&store, 2, 1).await;
    server.advance_to(START + 120_000);
    assert_eq!(
        store.settle(&live, &amounts(0)).await,
        Err(Error::OutsideWindow)
    );
    assert_eq!(store.sweep(ONE).await.unwrap(), 1);
    balances(&store, 7, 0).await;
    assert_eq!(store.sweep(ONE).await.unwrap(), 1);
    server.crash();
    server.start();
    let store = server.store();
    for req in [&settled, &live] {
        assert_eq!(
            store.reserve(req).await,
            Err(ReserveError::Failed(Error::OutsideWindow))
        );
    }
    balances(&store, 7, 0).await;
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn bounded_sweeps_release_slots_while_admission_continues() {
    let server = Server::new();
    server.advance_to(START);
    let store = server.store();
    let batch = NonZeroUsize::new(4).unwrap();
    for nonce in 0..64 {
        let req = request(&store, nonce).await;
        assert!(matches!(store.reserve(&req).await, Ok(Status::Open { .. })));
        assert_eq!(store.settle(&req, &amounts(0)).await, Ok(Outcome::Settled));
    }
    // Older terminal receipts remain due while each batch of workers disappears.
    for turn in 0..16 {
        let now = START + 60_000 + turn * 1000;
        server.advance_to(now);
        for offset in 0..4 {
            let req = request(&store, u128::from(100 + turn * 4 + offset)).await;
            assert!(matches!(store.reserve(&req).await, Ok(Status::Open { .. })));
        }
        balances(&store, turn * 20, 4).await;
        server.advance_to(now + 1000);
        let active = request(&store, u128::from(500 + turn)).await;
        assert!(matches!(
            store.reserve(&active).await,
            Ok(Status::Open { .. })
        ));
        assert_eq!(store.sweep(batch).await.unwrap(), 4);
        balances(&store, (turn + 1) * 20, 1).await;
        assert_eq!(
            store.settle(&active, &amounts(0)).await,
            Ok(Outcome::Settled)
        );
    }
    server.advance_to(START + 200_000);
    // Every successful admission still has a receipt, including the expired workers.
    let receipts: usize = 64 + 16 * (4 + 1);
    for _ in 0..receipts / batch {
        assert_eq!(store.sweep(batch).await.unwrap(), batch.get());
    }
    assert_eq!(store.sweep(batch).await.unwrap(), 0);
    balances(&store, 320, 0).await;
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn concurrent_reconnect_recovers_one_shared_store() {
    use futures::future::join_all;

    let mut server = Server::new();
    server.advance_to(START);
    let store = server.store();
    let req = request(&store, 1).await;
    assert!(matches!(store.reserve(&req).await, Ok(Status::Open { .. })));
    server.crash();
    // Discard the original socket, then race callers against the offline server.
    assert_eq!(store.issue(2).await, Err(Error::Unavailable));
    let wave = || join_all((0..32).map(|nonce| store.issue(nonce + 10)));
    for _ in 0..2 {
        let results = tokio::time::timeout(Duration::from_secs(5), wave())
            .await
            .unwrap();
        assert!(results.iter().all(|r| *r == Err(Error::Unavailable)));
    }
    server.start();
    let results = tokio::time::timeout(Duration::from_secs(5), wave())
        .await
        .unwrap();
    for result in results {
        assert_eq!(result.unwrap().issued_ms, START);
    }
    // The restart retained the original debit. Replay and settle it exactly once.
    assert!(matches!(store.reserve(&req).await, Ok(Status::Open { .. })));
    balances(&store, 0, 1).await;
    assert_eq!(store.settle(&req, &amounts(2)).await, Ok(Outcome::Settled));
    balances(&store, 2, 0).await;
    let mut admin = server.client().get_connection().unwrap();
    let clients: String = redis::cmd("CLIENT").arg("LIST").query(&mut admin).unwrap();
    assert_eq!(clients.lines().count(), 2, "one store and one inspector");
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn sweeper_recovers_lost_reply_drains_backlog_and_stops_while_idle() {
    let server = Server::new();
    server.advance_to(START);
    let direct = server.store();
    for nonce in 0..6 {
        let req = request(&direct, nonce).await;
        assert!(matches!(
            direct.reserve(&req).await,
            Ok(Status::Open { .. })
        ));
    }
    server.advance_to(START + 1000);
    let (store, cut) = server.cut("sweep", Cut::After);
    let (telemetry, events) = Telemetry::channel(32.try_into().unwrap());
    let store = store.with_telemetry(telemetry);
    let config = SweeperConfig {
        batch_size: 2.try_into().unwrap(),
        interval: Duration::from_secs(60),
        ..SweeperConfig::default()
    };
    let stop = async {
        let mut batches = Vec::new();
        let mut failures = 0;
        loop {
            for event in events.try_iter() {
                match event.name {
                    "backend_failure" => failures += 1,
                    "cleanup" => {
                        batches.push(event.count);
                        if event.count == 0 {
                            // The first two expirations committed without a reply.
                            assert_eq!(batches, [2, 2, 0]);
                            assert_eq!(failures, 1);
                            return;
                        }
                    }
                    _ => {}
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), store.run_sweeper(config, stop))
        .await
        .unwrap()
        .unwrap();
    cut.join().unwrap();
    balances(&direct, 30, 0).await;
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn sweeper_bounds_inflight_shutdown_and_reports_timeout() {
    let server = Server::new();
    let (telemetry, events) = Telemetry::channel(16.try_into().unwrap());
    let store = server.store().with_telemetry(telemetry);
    store.issue(0).await.unwrap();
    redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(10000)
        .query::<()>(&mut server.client().get_connection().unwrap())
        .unwrap();
    let config = SweeperConfig {
        timeout: Duration::from_millis(100),
        ..SweeperConfig::default()
    };
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let mut driver = std::pin::pin!(store.run_sweeper(config, async { stopped.await.unwrap() }));
    // Poll through the cooperative yield and into the paused Redis call.
    assert!(futures::poll!(&mut driver).is_pending());
    assert!(futures::poll!(&mut driver).is_pending());
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), driver)
        .await
        .unwrap()
        .unwrap();
    let observed: Vec<_> = events
        .try_iter()
        .filter(|event| event.operation == "sweep")
        .map(|event| (event.name, event.reason))
        .collect();
    assert_eq!(
        observed,
        [("attempt", None), ("backend_failure", Some("unavailable"))]
    );
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn sweeper_propagates_script_errors() {
    let server = Server::new();
    redis::cmd("SET")
        .arg("calcugator:{test}:v1:deadlines")
        .arg("wrong type")
        .query::<()>(&mut server.client().get_connection().unwrap())
        .unwrap();
    let store = server.store();
    let driver = store.run_sweeper(SweeperConfig::default(), std::future::pending());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), driver)
            .await
            .unwrap(),
        Err(Error::Backend)
    );
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn lost_overage_reply_and_competing_settlements() {
    let server = Server::new();
    server.advance_to(START);
    let direct = server.store();
    let req = request(&direct, 1).await;
    assert!(matches!(
        direct.reserve(&req).await,
        Ok(Status::Open { .. })
    ));
    let (broken, cut) = server.cut("settle_actual", Cut::After);
    let (telemetry, _) = Telemetry::channel(16.try_into().unwrap());
    let broken = broken.with_telemetry(telemetry);
    let actual = amounts(8);
    assert_eq!(
        broken.settle_actual(&req, &actual).await,
        Err(Error::Unavailable)
    );
    cut.join().unwrap();
    assert_eq!(
        direct.settle_actual(&req, &actual).await,
        Ok(Outcome::Settled)
    );
    balances(&direct, 8, 0).await;

    let req = request(&direct, 2).await;
    assert!(matches!(
        direct.reserve(&req).await,
        Ok(Status::Open { .. })
    ));
    let strict = amounts(3);
    let competing = server.store();
    let race = tokio::join!(
        direct.settle(&req, &strict),
        competing.settle_actual(&req, &actual)
    );
    let spent = match race {
        (Ok(Outcome::Settled), Err(Error::Conflict)) => 11,
        (Err(Error::Conflict), Ok(Outcome::Settled)) => 16,
        other => panic!("expected one winner, got {other:?}"),
    };
    balances(&direct, spent, 0).await;

    let req = request(&direct, 3).await;
    assert!(matches!(
        direct.reserve(&req).await,
        Ok(Status::Open { .. })
    ));
    server.advance_to(START + 1000);
    let (expiry, late) = tokio::join!(direct.sweep(ONE), competing.settle_actual(&req, &actual));
    assert_eq!(expiry, Ok(1));
    assert_eq!(late, Ok(Outcome::Expired));
    balances(&direct, spent + 5, 0).await;
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn attached_heartbeat_recovers_a_lost_reply_without_resetting_usage() {
    use calcugator::{MemoryClient, RenewalError};
    let server = Server::new();
    server.advance_to(START);
    let direct = server.store();
    direct.issue(0).await.unwrap();
    let (store, cut) = server.cut("renew", Cut::After);
    let remote = client(Arc::new(store));
    let local = MemoryClient::manual(|key| {
        if *key == Credits {
            Charge::Meter(0)
        } else {
            Charge::Fixed
        }
    })
    .with_lease_ttl(Duration::from_secs(2))
    .unwrap();
    let mut hold = local.reserve_one(Credits, 5).await.unwrap();
    hold.attach(remote.lease(amounts(5)).await.unwrap())
        .unwrap();
    let ticket = hold.dispatch([4]).unwrap();
    let target = Duration::from_secs(30);
    assert_eq!(
        hold.renew(target).await,
        Err(RenewalError {
            confirmed: 1,
            error: Error::Unavailable
        })
    );
    cut.join().unwrap();
    assert!(hold.remaining() < Duration::from_millis(LEASE_MS));
    local.advance(Duration::from_secs(3)).unwrap();
    server.advance_to(START + LEASE_MS);
    assert_eq!(direct.sweep(ONE).await, Ok(0));
    assert!(hold.renew(target).await.unwrap() > Duration::from_secs(15));
    assert!(matches!(hold.dispatch([2]), Err(Error::BudgetExceeded)));
    ticket.finish([2]).unwrap();
    hold.dispatch([1]).unwrap().finish([1]).unwrap();
    drop(hold);
    remote.shutdown().await;
    balances(&direct, 3, 0).await;
    assert_eq!(local.usage(&Credits).unwrap().available(), LIMIT - 3);
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn renewal_honors_the_remote_clock_and_terminal_outcomes() {
    let server = Server::new();
    server.advance_to(START);
    let store = Arc::new(server.store());
    let remote = client(store.clone());
    let hold = remote.reserve(amounts(5), [5]).await.unwrap();
    let target = Duration::from_secs(30);
    assert!(hold.renew(target).await.unwrap() > Duration::from_secs(25));
    {
        // Leave the first reply unread until a newer sample observes the clock jump.
        let mut old = std::pin::pin!(hold.renew(target));
        assert!(futures::poll!(&mut old).is_pending());
        // A second command on the same connection fences the earlier call.
        store.issue(1).await.unwrap();
        server.advance_to(START + 25_000);
        let remaining = hold.renew(target).await.unwrap();
        assert!(remaining <= Duration::from_secs(5));
        assert!(old.await.unwrap() <= remaining);
    }
    {
        let mut cancelled = std::pin::pin!(hold.renew(target));
        assert!(futures::poll!(&mut cancelled).is_pending());
        assert!(hold.remaining() <= Duration::from_secs(5));
    }
    server.advance_to(START + 30_000);
    assert_eq!(
        hold.renew(Duration::from_secs(40)).await.unwrap_err().error,
        Error::Closed
    );
    assert_eq!(hold.remaining(), Duration::ZERO);
    assert!(matches!(hold.dispatch([1]), Err(Error::Closed)));
    drop(hold);
    remote.shutdown().await;
    assert_eq!(store.sweep(ONE).await, Ok(1));
    balances(&store, 5, 0).await;
}

#[path = "failures/pressure.rs"]
mod pressure;

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn two_sweepers_share_deadlines_and_cleanup_without_double_charging() {
    let server = Server::new();
    server.advance_to(START);
    let first = server.store();
    let second = server.store();
    let empty = first.sweep_backlog().await.unwrap();
    assert_eq!(empty.as_of_ms, START);
    assert_eq!((empty.expired_leases, empty.cleanup_due), (0, 0));
    assert_eq!(
        (empty.oldest_lease_lag, empty.oldest_cleanup_lag),
        (None, None)
    );

    let paid = request(&first, 1).await;
    assert!(matches!(
        first.reserve(&paid).await,
        Ok(Status::Open { .. })
    ));
    assert_eq!(first.settle(&paid, &amounts(2)).await, Ok(Outcome::Settled));
    server.advance_to(START + 59_000);
    for nonce in 2..=4 {
        let req = request(&first, nonce).await;
        assert!(matches!(first.reserve(&req).await, Ok(Status::Open { .. })));
    }
    let future = second.sweep_backlog().await.unwrap();
    assert_eq!((future.expired_leases, future.cleanup_due), (0, 0));

    server.advance_to(START + 60_000);
    let due = first.sweep_backlog().await.unwrap();
    assert_eq!((due.expired_leases, due.cleanup_due), (3, 1));
    assert_eq!(due.oldest_lease_lag, Some(Duration::ZERO));
    assert_eq!(due.oldest_cleanup_lag, Some(Duration::ZERO));
    assert_eq!(second.sweep_backlog().await.unwrap(), due);
    balances(&first, 2, 3).await;

    server.advance_to(START + 60_250);
    let (a, b) = tokio::join!(first.sweep(ONE), second.sweep(ONE));
    assert_eq!((a, b), (Ok(1), Ok(1)));
    let partial = first.sweep_backlog().await.unwrap();
    assert_eq!((partial.expired_leases, partial.cleanup_due), (1, 1));
    assert_eq!(partial.oldest_lease_lag, Some(Duration::from_millis(250)));
    assert_eq!(partial.oldest_cleanup_lag, Some(Duration::from_millis(250)));
    balances(&second, 12, 1).await;

    let (a, b) = tokio::join!(first.sweep(ONE), second.sweep(ONE));
    assert_eq!((a, b), (Ok(1), Ok(1)));
    let drained = second.sweep_backlog().await.unwrap();
    assert_eq!((drained.expired_leases, drained.cleanup_due), (0, 0));
    assert_eq!(
        (drained.oldest_lease_lag, drained.oldest_cleanup_lag),
        (None, None)
    );
    balances(&first, 17, 0).await;
}
