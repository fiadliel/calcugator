//! Verify that candidate accounting stays independent of live reservations.
#![cfg(feature = "shadow")]

use calcugator::{
    Bucket, BucketConfig, Charge, MemoryClient, Policy, QuotaClient, ShadowClient, Telemetry,
    telemetry::Event,
};
use futures::executor::block_on;
use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::{Arc, Barrier, mpsc::Receiver},
    time::Duration,
};

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Key(u64);
impl Bucket for Key {
    fn policy(&self) -> Policy {
        Policy::Allowance { capacity: self.0 }
    }
}

fn size(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

fn next(events: &Receiver<Event>) -> Event {
    events.recv_timeout(Duration::from_secs(3)).unwrap()
}

#[test]
fn replays_refunds_and_unfinished_dispatches_in_order() {
    let (tx, events) = Telemetry::channel(size(16));
    let live = Arc::new(MemoryClient::new(|_: &Key| Charge::Meter(0)));
    let client = ShadowClient::new(
        live.clone(),
        MemoryClient::new(|_| Charge::Meter(0)),
        |_, _| (Key(5), None),
        size(16),
        tx,
    )
    .unwrap();
    assert!(block_on(client.reserve_one(Key(20), 21)).is_err());
    let first = block_on(client.reserve_one(Key(20), 5)).unwrap();
    first.dispatch([3]).unwrap().finish([1]).unwrap();
    let _unfinished = first.dispatch([2]).unwrap();
    drop(first);
    drop(block_on(client.reserve_one(Key(20), 2)).unwrap());
    drop(block_on(client.reserve_one(Key(20), 3)).unwrap());
    assert_eq!(live.usage(&Key(20)).unwrap().available(), 17);
    assert_eq!(next(&events).name, "shadow_allowed");
    assert_eq!(next(&events).name, "shadow_allowed");
    let denial = next(&events);
    assert_eq!(denial.name, "shadow_denied");
    assert_eq!(denial.policy, Some("allowance"));
    assert_eq!(denial.reason, Some("request_quota"));
    drop(client);
    assert!(events.recv().is_err());
}

#[test]
fn configured_candidate_tracks_overlapping_holds_and_renewals() {
    let (tx, events) = Telemetry::channel(size(16));
    let (local, attempts) = Telemetry::channel(size(32));
    let plan = BucketConfig {
        revision: 1,
        policy: Policy::Allowance { capacity: 10 },
        charge: Charge::Meter(0),
    };
    let stricter = BucketConfig {
        policy: Policy::Allowance { capacity: 4 },
        ..plan
    };
    let live = Arc::new(MemoryClient::new(|_| Charge::Fixed));
    live.publish(Key(10), plan).unwrap();
    let candidate = MemoryClient::new(|_| Charge::Fixed).with_telemetry(local);
    candidate.publish(Key(10), stricter).unwrap();
    let client = ShadowClient::new(
        live,
        candidate,
        move |key, expected| (*key, expected.filter(|p| *p == plan).map(|_| stricter)),
        size(16),
        tx,
    )
    .unwrap();
    let reserve = || {
        block_on(client.reserve_configured(
            BTreeMap::from([(Key(10), 4)]),
            [4],
            BTreeMap::from([(Key(10), plan)]),
        ))
        .unwrap()
    };
    let first = reserve();
    block_on(first.renew(Duration::from_secs(300))).unwrap();
    drop(reserve());
    drop(first);
    drop(reserve());
    assert_eq!(next(&events).name, "shadow_allowed");
    assert_eq!(next(&events).reason, Some("wait_for_capacity"));
    assert_eq!(next(&events).name, "shadow_allowed");
    assert!(attempts.try_iter().any(|e| e.operation == "renew"));
}

#[test]
fn stalled_worker_skips_samples_and_preserves_settlement_space() {
    let (tx, events) = Telemetry::channel(size(16));
    let gate = Arc::new(Barrier::new(2));
    let worker = gate.clone();
    let live = Arc::new(MemoryClient::new(|_: &Key| Charge::Meter(0)));
    let (local, attempts) = Telemetry::channel(size(16));
    let client = ShadowClient::new(
        live.clone(),
        MemoryClient::new(|_| Charge::Meter(0)).with_telemetry(local),
        move |_, _| {
            worker.wait();
            (Key(1), None)
        },
        size(2),
        tx,
    )
    .unwrap();
    let first = block_on(client.reserve_one(Key(10), 1)).unwrap();
    drop(block_on(client.reserve_one(Key(10), 2)).unwrap());
    drop(first);
    assert_eq!(live.usage(&Key(10)).unwrap().available(), 10);
    let stats = client.stats();
    assert_eq!((stats.admitted, stats.skipped, stats.allowed), (2, 1, 0));
    assert_eq!(stats.capacity, 2);
    assert!((1..=2).contains(&stats.occupied));
    assert!(!stats.worker_closed);
    let skipped = next(&events);
    assert_eq!(skipped.name, "shadow_skipped");
    assert_eq!(skipped.reason, Some("queue_full"));
    gate.wait();
    assert_eq!(next(&events).name, "shadow_allowed");
    assert_eq!(client.stats().allowed, 1);
    assert!(client.stats().last_queue_wait.is_some());
    drop(client);
    assert!(attempts.into_iter().any(|e| e.name == "refunded"));
}

#[test]
fn candidate_errors_and_disconnected_telemetry_leave_live_charges_intact() {
    let (tx, events) = Telemetry::channel(size(16));
    let live = Arc::new(MemoryClient::new(|_: &Key| Charge::Fixed));
    let client = ShadowClient::new(
        live.clone(),
        MemoryClient::new(|_| Charge::Meter(9)),
        |_, _| (Key(1), None),
        size(16),
        tx,
    )
    .unwrap();
    drop(block_on(client.reserve(BTreeMap::from([(Key(4), 1), (Key(5), 1)]), [1])).unwrap());
    assert_eq!(next(&events).reason, Some("duplicate_payer"));
    drop(block_on(client.reserve_one(Key(4), 1)).unwrap());
    assert_eq!(next(&events).name, "shadow_failed");
    assert_eq!(client.stats().failed, 2);
    drop(events);
    drop(block_on(client.reserve_one(Key(4), 1)).unwrap());
    assert_eq!(live.usage(&Key(4)).unwrap().available(), 1);
}

#[test]
fn candidate_denial_is_atomic_across_fixed_and_metered_payers() {
    let (tx, events) = Telemetry::channel(size(16));
    let charge = |key: &Key| {
        if key.0 == 1 {
            Charge::Fixed
        } else {
            Charge::Meter(1)
        }
    };
    let live = Arc::new(MemoryClient::new(|key: &Key| {
        if key.0 == 10 {
            Charge::Fixed
        } else {
            Charge::Meter(1)
        }
    }));
    let client = ShadowClient::new(
        live.clone(),
        MemoryClient::new(charge),
        |key, _| (Key(key.0 / 10), None),
        size(16),
        tx,
    )
    .unwrap();
    for n in [3, 2, 1] {
        let hold =
            block_on(client.reserve(BTreeMap::from([(Key(10), 1), (Key(20), n)]), [0, n])).unwrap();
        hold.dispatch([0, n]).unwrap().finish([0, 1]).unwrap();
    }
    assert_eq!(next(&events).reason, Some("reduce_request"));
    assert_eq!(next(&events).name, "shadow_allowed");
    assert_eq!(next(&events).reason, Some("request_quota"));
    assert_eq!(live.usage(&Key(10)).unwrap().available(), 7);
    assert_eq!(live.usage(&Key(20)).unwrap().available(), 17);
}

#[test]
fn rejects_manual_candidate_clock() {
    let result = ShadowClient::new(
        Arc::new(MemoryClient::new(|_: &Key| Charge::Fixed)),
        MemoryClient::manual(|_| Charge::Fixed),
        |key, _| (*key, None),
        size(4),
        Telemetry::default(),
    );
    assert!(matches!(result, Err(e) if e.kind() == std::io::ErrorKind::InvalidInput));
}

#[test]
#[cfg(panic = "unwind")]
fn mapper_panic_discards_all_payers_and_keeps_worker_running() {
    let (tx, events) = Telemetry::channel(size(8));
    let live = Arc::new(MemoryClient::new(|_: &Key| Charge::Fixed));
    let client = ShadowClient::new(
        live.clone(),
        MemoryClient::new(|_| Charge::Fixed),
        |key, _| {
            assert_ne!(key.0, 5, "invalid mapping");
            (Key(1), None)
        },
        size(8),
        tx,
    )
    .unwrap();
    drop(block_on(client.reserve(BTreeMap::from([(Key(4), 1), (Key(5), 1)]), [1])).unwrap());
    drop(block_on(client.reserve_one(Key(4), 1)).unwrap());
    let failure = next(&events);
    assert_eq!(failure.name, "shadow_failed");
    assert_eq!(failure.reason, Some("mapper_panic"));
    assert_eq!(next(&events).name, "shadow_allowed");
    assert_eq!(live.usage(&Key(4)).unwrap().available(), 2);
    assert_eq!(live.usage(&Key(5)).unwrap().available(), 4);
}

#[test]
fn live_denial_and_full_queue_add_no_key_clones_for_static_requests() {
    use std::cell::Cell;
    thread_local! { static CLONES: Cell<usize> = const { Cell::new(0) }; }
    #[derive(Eq, PartialEq, Ord, PartialOrd)]
    struct Counted;
    impl Clone for Counted {
        fn clone(&self) -> Self {
            CLONES.set(CLONES.get() + 1);
            Self
        }
    }
    impl Bucket for Counted {
        fn policy(&self) -> Policy {
            Policy::Allowance { capacity: 10 }
        }
    }
    fn count(client: &impl QuotaClient<Counted>, amount: u64) -> usize {
        CLONES.set(0);
        let result = block_on(client.reserve_one(Counted, amount));
        assert_eq!(result.is_ok(), amount <= 10);
        drop(result);
        CLONES.get()
    }

    let live = Arc::new(MemoryClient::new(|_: &Counted| Charge::Meter(0)));
    let (tx, events) = Telemetry::channel(size(4));
    let client = ShadowClient::new(
        live.clone(),
        MemoryClient::new(|_| Charge::Meter(0)),
        |_, _| (Key(10), None),
        size(2),
        tx,
    )
    .unwrap();
    assert_eq!(count(&*live, 11), count(&client, 11));
    let _hold = block_on(client.reserve_one(Counted, 1)).unwrap();
    assert_eq!(next(&events).name, "shadow_allowed");
    assert_eq!(count(&*live, 1), count(&client, 1));
    assert_eq!(next(&events).reason, Some("queue_full"));
}

#[test]
#[ignore = "release shadow saturation probe"]
fn sampling_pressure() {
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Instant,
    };

    const CALLS: usize = 100_000;
    fn run(client: &impl QuotaClient<Key>, mode: &str) {
        let mut times = Vec::with_capacity(CALLS);
        for i in 0..CALLS {
            let amount = 1 + u64::try_from(i % 2).unwrap();
            let start = Instant::now();
            let hold = block_on(client.reserve_one(Key(amount + 1), amount)).unwrap();
            times.push(start.elapsed());
            hold.dispatch([amount]).unwrap().finish([0]).unwrap();
        }
        times.sort_unstable();
        let ns = [50, 95, 99].map(|p| times[(p * CALLS).div_ceil(100) - 1].as_nanos());
        println!("{mode}: {CALLS} admissions p50/95/99 ns {ns:?}");
    }

    let live = Arc::new(MemoryClient::new(|_: &Key| Charge::Meter(0)));
    run(&*live, "direct");
    for (mode, capacity, delayed) in [
        ("buffered", CALLS * 2, false),
        ("bounded", 256, false),
        ("slow", 256, true),
    ] {
        let (events, rx) = Telemetry::channel(size(CALLS));
        // Independent oracle for the mix that actually reached the worker.
        let mapped = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
        let seen = mapped.clone();
        let client = ShadowClient::new(
            live.clone(),
            MemoryClient::new(|_| Charge::Meter(0)),
            move |key, _| {
                let index = usize::from(key.0 == 3);
                seen[index].fetch_add(1, Ordering::Relaxed);
                if delayed {
                    std::thread::sleep(Duration::from_micros(100));
                }
                (Key(1), None)
            },
            size(capacity),
            events.clone(),
        )
        .unwrap();
        run(&client, mode);
        let busy = client.stats();
        assert_eq!(busy.capacity, capacity);
        assert!(busy.occupied <= capacity);
        let mut allowed = 0;
        let mut denied = 0;
        let mut skipped = 0;
        for _ in 0..CALLS {
            let event = next(&rx);
            match (event.name, event.reason) {
                ("shadow_allowed", None) => allowed += 1,
                ("shadow_denied", Some("reduce_request")) => denied += 1,
                ("shadow_skipped", Some("queue_full")) => skipped += 1,
                _ => panic!("{event:?}"),
            }
        }
        let stats = client.stats();
        assert_eq!(stats.admitted, CALLS as u64);
        assert_eq!(stats.failed, 0);
        assert_eq!(stats.allowed, allowed as u64);
        assert_eq!(stats.denied, denied as u64);
        assert_eq!(stats.skipped, skipped as u64);
        println!(
            "{mode}: end of burst occupancy {}, last queue wait {:?}",
            busy.occupied, stats.last_queue_wait
        );
        drop(client);
        assert_eq!(events.dropped(), 0);
        drop(events);
        assert!(matches!(
            rx.recv_timeout(Duration::from_secs(3)),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
        ));
        assert_eq!(allowed, mapped[0].load(Ordering::Relaxed));
        assert_eq!(denied, mapped[1].load(Ordering::Relaxed));
        assert_eq!(allowed + denied + skipped, CALLS);
        if capacity == CALLS * 2 {
            assert_eq!((allowed, denied), (CALLS / 2, CALLS / 2));
        }
        for key in [Key(2), Key(3)] {
            assert_eq!(live.usage(&key).unwrap().available(), key.0);
        }
        println!("{mode}: allowed {allowed}, denied {denied}, skipped {skipped}");
    }
}

#[test]
fn shadow_coverage_survives_a_full_event_channel() {
    let (events, _rx) = Telemetry::channel(size(1));
    let client = ShadowClient::new(
        Arc::new(MemoryClient::new(|_: &Key| Charge::Meter(0))),
        MemoryClient::new(|_| Charge::Meter(0)),
        |_, _| (Key(1), None),
        size(16),
        events.clone(),
    )
    .unwrap();
    assert!(client.stats().last_queue_wait.is_none());
    assert!(block_on(client.reserve_one(Key(10), 11)).is_err());
    for units in [1, 2, 1, 2] {
        drop(block_on(client.reserve_one(Key(10), units)).unwrap());
    }
    let start = std::time::Instant::now();
    while events.dropped() < 3 || client.stats().occupied != 0 {
        assert!(start.elapsed() < Duration::from_secs(3));
        std::thread::sleep(Duration::from_millis(1));
    }
    let stats = client.stats();
    assert_eq!((stats.admitted, stats.allowed, stats.denied), (4, 2, 2));
    assert_eq!((stats.failed, stats.skipped), (0, 0));
}
