//! Exercise the asynchronous protocol through its public API.
use calcugator::{
    Bucket, Charge, Error, Lease, Recovery, Reservation, ReserveError,
    leases::{MemoryStore, Outcome, QuotaStore, Request, ReservationId, Status},
};
use futures::{executor::block_on, future::pending, poll};
use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc, time::Duration};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Key {
    Global,
    Tenant(u8),
}

use Key::{Global, Tenant};

impl Bucket for Key {
    fn policy(&self) -> calcugator::Policy {
        calcugator::Policy::TokenBucket {
            capacity: if *self == Global { 4 } else { 1 },
            refill_per_sec: 1,
        }
    }
}

fn request(id: u128, tenant: u8) -> Request<Key> {
    Request {
        configs: BTreeMap::new(),
        id: ReservationId {
            issued_ms: 0,
            nonce: id,
        },
        ttl: Duration::from_secs(2),
        amounts: BTreeMap::from([(Global, 2), (Tenant(tenant), 1)]),
    }
}

const ONE: NonZeroUsize = NonZeroUsize::MIN;

#[test]
fn renewal_retries_preserve_the_admission_clock() {
    block_on(async {
        let store = MemoryStore::default();
        let req = request(1, 1);
        assert!(matches!(store.reserve(&req).await, Ok(Status::Open { .. })));
        assert_eq!(
            store.renew(&req, Duration::from_nanos(1)).await,
            Err(Error::InvalidDuration)
        );
        let target = Duration::from_secs(4);
        drop(store.renew(&req, target));
        assert_eq!(store.local_remaining(req.id), Some(req.ttl));
        {
            let mut lost = std::pin::pin!(async {
                assert!(matches!(
                    store.renew(&req, target).await,
                    Ok(Status::Open { .. })
                ));
                pending::<()>().await;
            });
            assert!(poll!(&mut lost).is_pending());
        }
        store.advance(req.ttl).unwrap();
        assert_eq!(store.sweep(ONE).await, Ok(0));
        assert_eq!(
            store.renew(&req, target).await,
            Ok(Status::Open { remaining: req.ttl })
        );
        store.advance(req.ttl).unwrap();
        assert_eq!(
            store.renew(&req, target).await,
            Ok(Status::Closed(Outcome::Expired))
        );
    });
}

#[test]
fn lost_replies_do_not_repeat_debits_extend_leases_or_refund_twice() {
    block_on(async {
        let store = MemoryStore::default();
        let req = request(1, 1);
        let usage = BTreeMap::from([(Global, 1), (Tenant(1), 0)]);
        drop(store.reserve(&req));
        assert_eq!(store.usage(&Global).unwrap().available(), 4);
        // Drop the transport future after the store commits, before delivery.
        {
            let mut rpc = std::pin::pin!(async {
                assert!(matches!(store.reserve(&req).await, Ok(Status::Open { .. })));
                pending::<()>().await;
            });
            assert!(poll!(&mut rpc).is_pending());
        }
        store.advance(Duration::from_millis(750)).unwrap();
        assert_eq!(
            store.reserve(&req).await.unwrap(),
            Status::Open {
                remaining: Duration::from_millis(1250)
            }
        );
        assert_eq!(store.usage(&Global).unwrap().available(), 2);
        {
            let mut rpc = std::pin::pin!(async {
                assert_eq!(store.settle(&req, &usage).await.unwrap(), Outcome::Settled);
                pending::<()>().await;
            });
            assert!(poll!(&mut rpc).is_pending());
        }
        assert_eq!(store.settle(&req, &usage).await.unwrap(), Outcome::Settled);
        assert_eq!(store.usage(&Global).unwrap().available(), 3);
        assert_eq!(store.usage(&Tenant(1)).unwrap().available(), 1);
        assert!(matches!(
            store.settle(&req, &req.amounts).await,
            Err(Error::Conflict)
        ));
        store.advance(req.ttl).unwrap();
        assert_eq!(store.sweep(ONE).await.unwrap(), 0);
        assert_eq!(
            store.reserve(&req).await.unwrap(),
            Status::Closed(Outcome::Settled)
        );
        assert_eq!(store.settle(&req, &usage).await.unwrap(), Outcome::Settled);
    });
}

#[test]
fn expiry_is_final_before_cleanup_and_refill_excludes_outstanding_holds() {
    block_on(async {
        let store = MemoryStore::default();
        let a = request(1, 1);
        let b = request(2, 2);
        let skipped = BTreeMap::from([(Global, 0), (Tenant(1), 0)]);
        for req in [&a, &b] {
            assert!(matches!(store.reserve(req).await, Ok(Status::Open { .. })));
        }
        store.advance(a.ttl).unwrap();
        assert_eq!(
            store.reserve(&a).await.unwrap(),
            Status::Closed(Outcome::Expired)
        );
        assert_eq!(store.settle(&a, &skipped).await.unwrap(), Outcome::Expired);
        assert_eq!(store.usage(&Global).unwrap().available(), 0);
        assert_eq!(store.sweep(ONE).await.unwrap(), 1);
        assert_eq!(store.usage(&Global).unwrap().available(), 0);
        store.advance(Duration::from_secs(5)).unwrap();
        assert_eq!(store.usage(&Global).unwrap().available(), 2);
        assert_eq!(store.sweep(ONE).await.unwrap(), 1);
        assert_eq!(store.sweep(ONE).await.unwrap(), 0);
        assert_eq!(store.settle(&a, &skipped).await.unwrap(), Outcome::Expired);
        assert_eq!(store.usage(&Global).unwrap().available(), 2);
        store.advance(Duration::from_secs(2)).unwrap();
        assert_eq!(store.usage(&Global).unwrap().available(), 4);
        assert_eq!(
            store.reserve(&b).await.unwrap(),
            Status::Closed(Outcome::Expired)
        );
    });
}

#[test]
fn invalid_requests_and_reports_cannot_change_existing_charges() {
    block_on(async {
        let store = MemoryStore::default();
        let mut req = request(1, 1);
        req.amounts.insert(Tenant(3), 0);
        assert!(matches!(
            store.settle(&req, &req.amounts).await,
            Err(Error::Unknown)
        ));
        let mut changed = req.clone();
        changed.ttl = Duration::ZERO;
        assert!(matches!(
            store.reserve(&changed).await,
            Err(ReserveError::Failed(Error::InvalidDuration))
        ));
        assert!(matches!(store.reserve(&req).await, Ok(Status::Open { .. })));
        changed.ttl = Duration::from_secs(3);
        for conflict in [changed, request(1, 2)] {
            assert!(matches!(
                store.reserve(&conflict).await,
                Err(ReserveError::Failed(Error::Conflict))
            ));
            assert!(matches!(
                store.settle(&conflict, &req.amounts).await,
                Err(Error::Conflict)
            ));
        }
        for bad in [
            BTreeMap::new(),
            request(1, 1).amounts,
            BTreeMap::from([(Global, 0), (Tenant(1), 2), (Tenant(3), 0)]),
            BTreeMap::from([(Global, 0), (Tenant(1), 0), (Tenant(4), 0)]),
        ] {
            assert!(matches!(
                store.settle(&req, &bad).await,
                Err(Error::InvalidUsage)
            ));
            assert_eq!(store.usage(&Global).unwrap().available(), 2);
            assert_eq!(store.usage(&Tenant(1)).unwrap().available(), 0);
        }
        assert_eq!(
            store.settle(&req, &req.amounts).await.unwrap(),
            Outcome::Settled
        );
    });
}

#[test]
fn concurrent_competitors_debit_all_payers_or_none() {
    let store = MemoryStore::default();
    let barrier = std::sync::Barrier::new(2);
    let mut results = std::thread::scope(|scope| {
        [1, 2]
            .map(|id| {
                let store = &store;
                let barrier = &barrier;
                scope.spawn(move || {
                    let req = request(id, 1);
                    barrier.wait();
                    let result = block_on(store.reserve(&req));
                    (req, result)
                })
            })
            .map(|worker| worker.join().unwrap())
    });
    results.sort_by_key(|(_, result)| result.is_err());
    let [(winner, accepted), (loser, denied)] = results;
    assert!(matches!(accepted, Ok(Status::Open { .. })));
    assert!(matches!(
        denied,
        Err(ReserveError::Denied {
            payer: Tenant(1),
            recovery: Recovery::WaitForCapacity
        })
    ));
    assert_eq!(store.usage(&Global).unwrap().available(), 2);
    let skip = BTreeMap::from([(Global, 0), (Tenant(1), 0)]);
    assert_eq!(
        block_on(store.settle(&winner, &skip)).unwrap(),
        Outcome::Settled
    );
    assert!(matches!(
        block_on(store.reserve(&loser)),
        Ok(Status::Open { .. })
    ));
}

#[test]
fn old_ids_cannot_reopen_after_eviction() {
    block_on(async {
        let store = MemoryStore::default();
        let req = request(42, 1);
        store.advance(Duration::from_secs(59)).unwrap();
        assert_eq!(
            store.reserve(&req).await.unwrap(),
            Status::Open { remaining: req.ttl }
        );
        store.advance(req.ttl).unwrap();
        assert_eq!(store.sweep(ONE).await.unwrap(), 1);
        assert!(matches!(
            store.reserve(&req).await,
            Err(ReserveError::Failed(Error::OutsideWindow))
        ));
        assert!(matches!(
            store.settle(&req, &req.amounts).await,
            Err(Error::OutsideWindow)
        ));
        assert_eq!(store.sweep(ONE).await.unwrap(), 0);
    });
}

#[test]
fn owned_leases_settle_once_and_charge_in_full_on_invalid_or_missing_usage() {
    for (usage, spent) in [(Some(0), 0), (Some(1), 1), (Some(99), 2), (None, 2)] {
        let store = Arc::new(MemoryStore::<Key>::default());
        let mut terms = request(1, 1);
        terms.amounts = BTreeMap::from([(Global, 2), (Tenant(1), 1)]);
        let lease = block_on(Lease::acquire(store.clone(), terms.clone(), |report| {
            assert_eq!(report.send_now().unwrap(), Outcome::Settled);
            assert_eq!(block_on(report.send()).unwrap(), Outcome::Settled);
        }))
        .unwrap();
        assert_eq!(store.usage(&Global).unwrap().available(), 2);
        if let Some(amount) = usage {
            let result = lease.settle(|key, _| if *key == Global { amount } else { 0 });
            assert_eq!(
                result,
                if amount > 2 {
                    Err(Error::InvalidUsage)
                } else {
                    Ok(())
                }
            );
        } else {
            drop(lease);
        }
        assert_eq!(store.usage(&Global).unwrap().available(), 4 - spent);
        assert_eq!(
            store.usage(&Tenant(1)).unwrap().available(),
            u64::from(spent != 2)
        );
        assert!(matches!(
            block_on(Lease::acquire(store, terms, |_| panic!("reopened"))),
            Err(ReserveError::Failed(Error::Closed))
        ));
    }
}

#[test]
fn ambiguous_reserve_then_denial_never_permits_a_new_fallback_id() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    struct LostReply(AtomicUsize, bool);

    impl QuotaStore<Key> for LostReply {
        fn reserve(
            &self,
            terms: &Request<Key>,
        ) -> impl Future<Output = Result<Status, ReserveError<Key>>> + Send {
            assert_eq!(terms, &request(1, 1));
            std::future::ready(Err(if self.0.fetch_add(1, Ordering::Relaxed) == 0 {
                Error::Unavailable.into()
            } else if self.1 {
                Error::Overloaded.into()
            } else {
                ReserveError::Denied {
                    payer: Global,
                    recovery: Recovery::WaitForCapacity,
                }
            }))
        }

        fn renew(
            &self,
            _: &Request<Key>,
            _: Duration,
        ) -> impl Future<Output = Result<Status, Error>> + Send {
            std::future::ready(Err(Error::Unknown))
        }

        fn settle(
            &self,
            _: &Request<Key>,
            _: &BTreeMap<Key, u64>,
        ) -> impl Future<Output = Result<Outcome, Error>> + Send {
            std::future::ready(Err(Error::Unknown))
        }

        fn settle_actual(
            &self,
            _: &Request<Key>,
            _: &BTreeMap<Key, u64>,
        ) -> impl Future<Output = Result<Outcome, Error>> + Send {
            std::future::ready(Err(Error::Unknown))
        }

        fn sweep(&self, _: NonZeroUsize) -> impl Future<Output = Result<usize, Error>> + Send {
            std::future::ready(Ok(0))
        }
    }

    for overloaded in [false, true] {
        let store = Arc::new(LostReply(AtomicUsize::new(0), overloaded));
        let result = block_on(calcugator::Lease::acquire(
            store.clone(),
            request(1, 1),
            |_| panic!("no dispatch"),
        ));
        assert!(matches!(
            result,
            Err(ReserveError::Failed(Error::Unavailable))
        ));
        assert_eq!(store.0.load(Ordering::Relaxed), 2);
    }
}

const METERED: fn(&Key) -> Charge = |key| match key {
    Global => Charge::Meter(0),
    Tenant(_) => Charge::Meter(1),
};

async fn acquire(store: &Arc<MemoryStore<Key>>) -> Lease<Key> {
    Lease::acquire(store.clone(), request(1, 1), |report| {
        assert_eq!(report.send_now().unwrap(), Outcome::Settled);
    })
    .await
    .unwrap()
}

#[test]
fn cancellation_at_each_worker_boundary_charges_only_committed_work() {
    for stop in 0..=4 {
        let local = Arc::new(MemoryStore::default());
        let remote = Arc::new(MemoryStore::default());
        block_on(async {
            let mut worker = Box::pin(async {
                let mut hold =
                    Reservation::new(acquire(&local).await, [2, 1], Duration::ZERO, METERED)
                        .unwrap();
                if stop == 0 {
                    pending::<()>().await;
                }
                // A lost reserve reply leaves an orphan until the backend sweeps.
                if stop == 1 {
                    assert!(matches!(
                        remote.reserve(&request(1, 1)).await.unwrap(),
                        Status::Open { .. }
                    ));
                    pending::<()>().await;
                }
                hold.attach(acquire(&remote).await).unwrap();
                if stop == 2 {
                    pending::<()>().await;
                }
                let ticket = hold.dispatch([2, 1]).unwrap();
                if stop == 3 {
                    pending::<()>().await;
                }
                ticket.finish([1, 0]).unwrap();
                pending::<()>().await;
            });
            assert!(poll!(&mut worker).is_pending());
            drop(worker);
        });
        let expected = match stop {
            3 => (2, 0),
            4 => (3, 1),
            _ => (4, 1),
        };
        let balances = |store: &MemoryStore<Key>| {
            (
                store.usage(&Global).unwrap().available(),
                store.usage(&Tenant(1)).unwrap().available(),
            )
        };
        assert_eq!(balances(&local), expected);
        if stop == 1 {
            remote.advance(Duration::from_secs(2)).unwrap();
            assert_eq!(remote.sweep_now(ONE).unwrap(), 1);
            assert_eq!(balances(&remote), (2, 0));
        } else {
            assert_eq!(balances(&remote), expected);
        }
    }
}

#[test]
fn concurrent_dispatch_is_atomic_and_invalid_completion_keeps_both_charges() {
    let store = Arc::new(MemoryStore::default());
    let hold =
        Reservation::new(block_on(acquire(&store)), [2, 1], Duration::ZERO, METERED).unwrap();
    std::thread::scope(|scope| {
        let workers = [(); 8].map(|()| scope.spawn(|| hold.dispatch([1, 1])));
        let mut tickets = workers
            .into_iter()
            .filter_map(|worker| worker.join().unwrap().ok());
        let ticket = tickets.next().unwrap();
        assert!(tickets.next().is_none());
        assert_eq!(ticket.finish([0, 2]).unwrap_err(), Error::BudgetExceeded);
    });
    hold.dispatch([1, 0]).unwrap().finish([0, 0]).unwrap();
    assert!(hold.dispatch([0, 1]).is_err());
    drop(hold);
    assert_eq!(store.usage(&Global).unwrap().available(), 3);
    assert_eq!(store.usage(&Tenant(1)).unwrap().available(), 0);
}

#[test]
fn binding_validates_limits_and_margin_and_preserves_fixed_charges() {
    for (limits, margin) in [([1, 1], Duration::ZERO), ([2, 1], Duration::from_secs(3))] {
        let store = Arc::new(MemoryStore::default());
        assert!(Reservation::new(block_on(acquire(&store)), limits, margin, METERED).is_err());
        assert_eq!(store.usage(&Global).unwrap().available(), 4);
        assert_eq!(store.usage(&Tenant(1)).unwrap().available(), 1);
    }
    let store = Arc::new(MemoryStore::default());
    let hold = Reservation::new(
        block_on(acquire(&store)),
        [2],
        Duration::ZERO,
        |key| match key {
            Global => Charge::Meter(0),
            Tenant(_) => Charge::Fixed,
        },
    )
    .unwrap();
    drop(hold);
    assert_eq!(store.usage(&Global).unwrap().available(), 4);
    assert_eq!(store.usage(&Tenant(1)).unwrap().available(), 0);
}

#[test]
fn queued_report_replay_cannot_refund_twice_or_reverse_expiry() {
    for expired in [false, true] {
        let store = Arc::new(MemoryStore::default());
        let (send, receive) = std::sync::mpsc::channel();
        let lease = block_on(Lease::acquire(
            store.clone(),
            request(1, 1),
            move |report| {
                send.send(report).unwrap();
            },
        ))
        .unwrap();
        let hold = Reservation::new(lease, [2, 1], Duration::ZERO, METERED).unwrap();
        hold.dispatch([2, 1]).unwrap().finish([1, 0]).unwrap();
        drop(hold);
        let report = receive.try_recv().unwrap();
        let outcome = if expired {
            store.advance(Duration::from_secs(2)).unwrap();
            Outcome::Expired
        } else {
            Outcome::Settled
        };
        // Cancel before delivery, then lose the first successful reply.
        drop(report.send());
        assert_eq!(block_on(report.send()).unwrap(), outcome);
        store.sweep_now(ONE).unwrap();
        assert_eq!(block_on(report.send()).unwrap(), outcome);
        assert_eq!(
            store.usage(&Global).unwrap().available(),
            if expired { 2 } else { 3 }
        );
        assert_eq!(
            store.usage(&Tenant(1)).unwrap().available(),
            u64::from(!expired)
        );
    }
}

#[test]
fn reserve_one_shares_capacity_with_multi_bucket_reservations() {
    let client = calcugator::MemoryClient::manual(METERED);
    let hold = block_on(client.reserve_one(Global, 3)).unwrap();
    assert_eq!(client.usage(&Global).unwrap().available(), 1);
    let Err(denial) = block_on(client.reserve(request(1, 1).amounts, [2, 1])) else {
        panic!("overcommitted global bucket")
    };
    assert_eq!(denial.recovery(), Some(Recovery::WaitForCapacity));
    assert_eq!(client.usage(&Tenant(1)).unwrap().available(), 1);
    hold.dispatch([2]).unwrap();
    drop(hold);
    assert_eq!(client.usage(&Global).unwrap().available(), 2);
    drop(block_on(client.reserve(request(1, 1).amounts, [2, 1])).unwrap());
    assert_eq!(client.usage(&Global).unwrap().available(), 2);
}

#[test]
fn client_issues_independent_holds_for_identical_calls_and_preserves_denials() {
    let client = calcugator::MemoryClient::manual(METERED);
    let reserve = || block_on(client.reserve(request(1, 1).amounts, [2, 1]));
    let first = reserve().unwrap();
    let Err(denial) = reserve() else {
        panic!("duplicate dispatch right")
    };
    assert_eq!(denial.recovery(), Some(Recovery::WaitForCapacity));
    assert_eq!(client.usage(&Global).unwrap().available(), 2);
    first.dispatch([2, 1]).unwrap().finish([1, 1]).unwrap();
    drop(first);
    assert_eq!(client.usage(&Global).unwrap().available(), 3);
    assert!(reserve().is_err());
    client.advance(Duration::from_secs(1)).unwrap();
    drop(reserve().unwrap());
    assert_eq!(client.usage(&Global).unwrap().available(), 4);
}

#[test]
fn client_cancellation_keeps_in_flight_work_and_returns_unused_capacity() {
    let client = calcugator::MemoryClient::new(METERED);
    assert!(client.advance(Duration::from_secs(60)).is_err());
    block_on(async {
        let mut worker = Box::pin(async {
            let hold = client.reserve(request(1, 1).amounts, [2, 1]).await.unwrap();
            let ticket = hold.dispatch([1, 1]).unwrap();
            pending::<()>().await;
            ticket.finish([0, 0]).unwrap();
        });
        assert!(poll!(&mut worker).is_pending());
        assert_eq!(client.usage(&Global).unwrap().available(), 2);
        drop(worker);
    });
    assert_eq!(client.usage(&Global).unwrap().available(), 3);
    assert_eq!(client.usage(&Tenant(1)).unwrap().available(), 0);
}

#[test]
fn local_expiry_at_the_deadline_cannot_refund_or_close_a_later_hold() {
    let client = calcugator::MemoryClient::manual(METERED);
    let acquire = || block_on(client.reserve(request(1, 1).amounts, [2, 1])).unwrap();
    let old = acquire();
    client.advance(Duration::from_secs(60)).unwrap();
    assert_eq!(client.usage(&Tenant(1)).unwrap().available(), 0);
    client.advance(Duration::from_secs(1)).unwrap();
    let new = acquire();
    drop(old);
    assert_eq!(client.usage(&Tenant(1)).unwrap().available(), 0);
    drop(new);
    assert_eq!(client.usage(&Tenant(1)).unwrap().available(), 1);
}

#[test]
fn same_deadline_local_holds_settle_independently_in_reverse_order() {
    let client = calcugator::MemoryClient::manual(METERED);
    let acquire = |tenant| block_on(client.reserve(request(1, tenant).amounts, [2, 1])).unwrap();
    let first = acquire(1);
    let second = acquire(2);
    first.dispatch([2, 1]).unwrap();
    second.dispatch([2, 1]).unwrap().finish([1, 0]).unwrap();
    assert_eq!(client.usage(&Global).unwrap().available(), 0);
    drop(second);
    assert_eq!(client.usage(&Global).unwrap().available(), 1);
    assert_eq!(client.usage(&Tenant(1)).unwrap().available(), 0);
    assert_eq!(client.usage(&Tenant(2)).unwrap().available(), 1);
    drop(first);
    assert_eq!(client.usage(&Global).unwrap().available(), 1);
    assert_eq!(client.usage(&Tenant(1)).unwrap().available(), 0);
}

#[test]
fn concurrent_local_admission_debits_the_global_bucket_once_per_winner() {
    let client = calcugator::MemoryClient::manual(METERED);
    std::thread::scope(|scope| {
        let tasks: Vec<_> = (0..8)
            .map(|tenant| {
                let client = &client;
                scope.spawn(move || block_on(client.reserve(request(1, tenant).amounts, [2, 1])))
            })
            .collect();
        let held: Vec<_> = tasks
            .into_iter()
            .filter_map(|task| task.join().unwrap().ok())
            .collect();
        assert_eq!(held.len(), 2);
        assert_eq!(client.usage(&Global).unwrap().available(), 0);
        assert_eq!(
            (0..8)
                .filter(|&t| client.usage(&Tenant(t)).unwrap().available() == 0)
                .count(),
            2
        );
    });
    assert_eq!(client.usage(&Global).unwrap().available(), 4);
}

#[tokio::test]
async fn long_lease_extends_only_its_original_receipt() {
    let store = MemoryStore::default();
    let mut req = request(42, 1);
    req.ttl = Duration::from_mins(3);
    assert_eq!(
        store.reserve(&req).await.unwrap(),
        Status::Open { remaining: req.ttl }
    );
    store.advance(Duration::from_mins(2)).unwrap();
    assert_eq!(
        store.reserve(&req).await.unwrap(),
        Status::Open {
            remaining: Duration::from_mins(1)
        }
    );
    let mut changed = req.clone();
    changed.ttl = Duration::from_mins(10);
    assert!(matches!(
        store.reserve(&changed).await,
        Err(ReserveError::Failed(Error::Conflict))
    ));
    let mut stale = changed.clone();
    stale.id.nonce += 1;
    assert!(matches!(
        store.reserve(&stale).await,
        Err(ReserveError::Failed(Error::OutsideWindow))
    ));
    let usage = BTreeMap::from([(Global, 0), (Tenant(1), 0)]);
    assert_eq!(store.settle(&req, &usage).await.unwrap(), Outcome::Settled);
    assert_eq!(store.usage(&Global).unwrap().available(), 4);
    assert_eq!(store.sweep(ONE).await.unwrap(), 0);
    assert_eq!(
        store.reserve(&req).await.unwrap(),
        Status::Closed(Outcome::Settled)
    );
    store.advance(Duration::from_mins(1)).unwrap();
    assert_eq!(store.sweep(ONE).await.unwrap(), 1);
    assert!(matches!(
        store.reserve(&changed).await,
        Err(ReserveError::Failed(Error::OutsideWindow))
    ));
}

#[tokio::test]
async fn custom_client_ttl_drives_both_dispatch_and_sweep() {
    use calcugator::MemoryClient;
    for ttl in [
        Duration::from_millis(100),
        Duration::from_nanos(100_000_001),
        Duration::MAX,
    ] {
        assert!(matches!(
            MemoryClient::manual(METERED).with_lease_ttl(ttl),
            Err(Error::InvalidDuration)
        ));
    }
    let client = MemoryClient::manual(METERED)
        .with_lease_ttl(Duration::from_mins(3))
        .unwrap();
    let hold = client.reserve_one(Global, 4).await.unwrap();
    client.advance(Duration::from_mins(2)).unwrap();
    hold.dispatch([1]).unwrap().finish([0]).unwrap();
    assert_eq!(client.usage(&Global).unwrap().available(), 0);
    client.advance(Duration::from_mins(1)).unwrap();
    assert!(hold.dispatch([1]).is_err());
    drop(hold);
    assert_eq!(client.usage(&Global).unwrap().available(), 0);
    client.advance(Duration::from_secs(1)).unwrap();
    assert_eq!(client.usage(&Global).unwrap().available(), 1);
}

#[test]
fn denial_identifies_the_decisive_payer_without_formatting_it() {
    #[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
    struct Account(&'static str);
    impl Bucket for Account {
        fn policy(&self) -> calcugator::Policy {
            calcugator::Policy::TokenBucket {
                capacity: 10,
                refill_per_sec: 1,
            }
        }
    }
    let first = Account("private-a");
    let second = Account("private-b");
    let client = calcugator::MemoryClient::manual(|_| Charge::Fixed);
    let amounts = |a, b| BTreeMap::from([(first.clone(), a), (second.clone(), b)]);
    drop(block_on(client.reserve(amounts(7, 9), [1])).unwrap());
    for (a, b, key, action) in [
        (5, 5, &second, Recovery::RetryAfter { seconds: 4 }),
        (7, 5, &first, Recovery::RetryAfter { seconds: 4 }),
        (7, 11, &second, Recovery::ReduceRequest),
    ] {
        let Err(error) = block_on(client.reserve(amounts(a, b), [1])) else {
            panic!("expected denial")
        };
        assert_eq!(error.payer(), Some(key));
        assert_eq!(error.recovery(), Some(action));
        assert!(!format!("{error} {error:?}").contains("private-"));
    }
}

#[tokio::test]
async fn telemetry_backpressure_and_disconnection_do_not_change_accounting() {
    let (telemetry, events) = calcugator::Telemetry::channel(ONE);
    let client =
        calcugator::MemoryClient::manual(|_| Charge::Meter(0)).with_telemetry(telemetry.clone());
    let hold = client.reserve_one(Global, 4).await.unwrap();
    hold.dispatch([4]).unwrap().finish([1]).unwrap();
    drop(hold);
    assert_eq!(client.usage(&Global).unwrap().available(), 3);
    assert!(telemetry.dropped() > 0);
    let dropped = telemetry.dropped();
    drop(events);
    let hold = client.reserve_one(Global, 3).await.unwrap();
    drop(hold);
    assert_eq!(client.usage(&Global).unwrap().available(), 3);
    assert!(telemetry.dropped() > dropped);
}

#[tokio::test]
async fn local_expiry_and_denial_omit_identifiers() {
    let (telemetry, events) = calcugator::Telemetry::channel(32.try_into().unwrap());
    let client = calcugator::MemoryClient::manual(|_| Charge::Meter(0)).with_telemetry(telemetry);
    let hold = client.reserve_one(Tenant(173), 1).await.unwrap();
    assert!(client.reserve_one(Tenant(173), 1).await.is_err());
    client.advance(Duration::from_secs(60)).unwrap();
    drop(hold);
    let observed: Vec<_> = events.try_iter().collect();
    assert_eq!(observed.iter().filter(|e| e.name == "expired").count(), 1);
    let denial = observed.iter().find(|e| e.name == "denied").unwrap();
    assert_eq!(denial.policy, Some("token"));
    assert_eq!(denial.reason, Some("wait_for_capacity"));
    assert!(!format!("{denial:?}").contains("Tenant"));
}

#[tokio::test]
async fn manual_store_expiry_revokes_dispatch_before_slot_reuse() {
    #[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
    struct Slot;
    impl Bucket for Slot {
        fn policy(&self) -> calcugator::Policy {
            calcugator::Policy::Concurrent { capacity: 1 }
        }
    }
    let store = Arc::new(MemoryStore::default());
    let terms = |nonce| Request {
        id: store.issue(nonce).unwrap(),
        ttl: Duration::from_secs(30),
        amounts: BTreeMap::from([(Slot, 1)]),
        configs: BTreeMap::new(),
    };
    let lease = Lease::acquire(store.clone(), terms(1), |report| {
        assert_eq!(report.send_now(), Ok(Outcome::Expired));
    })
    .await
    .unwrap();
    store.advance(Duration::from_secs(10)).unwrap();
    assert_eq!(lease.remaining(), Duration::from_secs(20));
    let hold = Reservation::new(lease, [1], Duration::ZERO, |_| Charge::Meter(0)).unwrap();
    store.advance(Duration::from_secs(20)).unwrap();
    assert!(matches!(hold.dispatch([1]), Err(Error::Closed)));
    assert_eq!(store.sweep_now(ONE).unwrap(), 1);
    assert!(matches!(
        store.reserve(&terms(2)).await,
        Ok(Status::Open { .. })
    ));
    assert!(matches!(hold.dispatch([1]), Err(Error::Closed)));
}

#[tokio::test]
async fn refunded_dispatch_still_ends_admission() {
    let a = Arc::new(MemoryStore::default());
    let b = Arc::new(MemoryStore::default());
    let mut hold = Reservation::new(acquire(&a).await, [2, 1], Duration::ZERO, METERED).unwrap();
    hold.dispatch([2, 1]).unwrap().finish([0, 0]).unwrap();
    assert_eq!(
        hold.attach(acquire(&b).await),
        Err(Error::AlreadyDispatched)
    );
    assert_eq!(b.usage(&Global).unwrap().available(), 4);
    hold.dispatch([2, 1]).unwrap().finish([2, 1]).unwrap();
}

#[tokio::test]
async fn malformed_reservations_fail_before_acquisition() {
    let (sink, events) = calcugator::Telemetry::channel(16.try_into().unwrap());
    let client = calcugator::MemoryClient::manual(METERED).with_telemetry(sink);
    assert!(matches!(
        client.reserve(BTreeMap::new(), [1]).await,
        Err(ReserveError::Failed(Error::InvalidBucket))
    ));
    assert!(matches!(
        client.reserve_one(Tenant(1), 1).await,
        Err(ReserveError::Failed(Error::InvalidMapping))
    ));
    assert!(matches!(
        client.reserve(request(1, 1).amounts, [1, 1]).await,
        Err(ReserveError::Failed(Error::InvalidMapping))
    ));
    assert_eq!(events.try_iter().count(), 0);
}

#[tokio::test]
async fn local_heartbeat_preserves_dispatches_and_moves_the_cleanup_ticket() {
    use calcugator::{MemoryClient, RenewalError};
    let client = MemoryClient::manual(METERED)
        .with_lease_ttl(Duration::from_secs(2))
        .unwrap();
    let hold = client.reserve_one(Global, 4).await.unwrap();
    let ticket = hold.dispatch([3]).unwrap();
    client.advance(Duration::from_secs(1)).unwrap();
    assert_eq!(hold.remaining(), Duration::from_millis(900));
    assert_eq!(
        hold.renew(Duration::ZERO).await,
        Err(RenewalError {
            confirmed: 0,
            error: Error::InvalidDuration
        })
    );
    assert_eq!(
        hold.renew(Duration::from_secs(5)).await,
        Ok(Duration::from_millis(3900))
    );
    client.advance(Duration::from_secs(2)).unwrap();
    assert_eq!(
        hold.renew(Duration::from_secs(4)).await,
        Ok(Duration::from_millis(1900))
    );
    assert_eq!(client.usage(&Global).unwrap().available(), 0);
    assert!(matches!(hold.dispatch([2]), Err(Error::BudgetExceeded)));
    ticket.finish([1]).unwrap();
    hold.dispatch([2]).unwrap().finish([1]).unwrap();
    drop(hold);
    assert_eq!(client.usage(&Global).unwrap().available(), 2);

    let abandoned = client.reserve_one(Global, 2).await.unwrap();
    abandoned.renew(Duration::from_secs(4)).await.unwrap();
    client.advance(Duration::from_secs(4)).unwrap();
    assert_eq!(abandoned.remaining(), Duration::ZERO);
    assert_eq!(
        abandoned
            .renew(Duration::from_secs(8))
            .await
            .unwrap_err()
            .error,
        Error::Closed
    );
    assert!(matches!(abandoned.dispatch([1]), Err(Error::Closed)));
    drop(abandoned);
    assert_eq!(client.usage(&Global).unwrap().available(), 2);
}

#[tokio::test]
async fn automatic_memory_heartbeat_updates_the_dispatch_clock() {
    let client = calcugator::MemoryClient::new(METERED);
    let hold = client.reserve_one(Global, 2).await.unwrap();
    let before = hold.remaining();
    assert!(hold.renew(Duration::from_secs(120)).await.unwrap() > before);
    drop(hold);
    assert_eq!(client.usage(&Global).unwrap().available(), 4);
}

#[tokio::test]
async fn attached_heartbeat_uses_each_admission_and_checks_the_margin() {
    use calcugator::RenewalError;
    let first = Arc::new(MemoryStore::default());
    let second = Arc::new(MemoryStore::default());
    let lease = acquire(&first).await;
    assert_eq!(
        lease.renew(Duration::from_secs(3)).await.unwrap(),
        Duration::from_secs(3)
    );
    let mut hold = Reservation::new(lease, [2, 1], Duration::from_millis(100), METERED).unwrap();
    first.advance(Duration::from_secs(1)).unwrap();
    hold.attach(acquire(&second).await).unwrap();
    assert_eq!(
        hold.renew(Duration::from_secs(5)).await.unwrap(),
        Duration::from_millis(3900)
    );
    second.advance(Duration::from_millis(4900)).unwrap();
    assert_eq!(hold.remaining(), Duration::ZERO);
    assert_eq!(
        hold.renew(Duration::from_secs(5)).await,
        Err(RenewalError {
            confirmed: 2,
            error: Error::Closed,
        })
    );
    assert!(matches!(hold.dispatch([1, 0]), Err(Error::Closed)));
    assert_eq!(
        hold.renew(Duration::from_secs(6)).await.unwrap(),
        Duration::from_secs(1)
    );
    hold.dispatch([1, 0]).unwrap().finish([1, 0]).unwrap();
    drop(hold);
    for store in [first, second] {
        assert_eq!(store.usage(&Global).unwrap().available(), 3);
    }
}

#[tokio::test]
async fn partial_heartbeat_stops_at_expired_attachment() {
    use calcugator::RenewalError;
    let first = Arc::new(MemoryStore::default());
    let expired = Arc::new(MemoryStore::default());
    let last = Arc::new(MemoryStore::default());
    let mut hold =
        Reservation::new(acquire(&first).await, [2, 1], Duration::ZERO, METERED).unwrap();
    hold.attach(
        Lease::acquire(expired.clone(), request(1, 1), |report| {
            assert_eq!(report.send_now(), Ok(Outcome::Expired));
        })
        .await
        .unwrap(),
    )
    .unwrap();
    hold.attach(acquire(&last).await).unwrap();
    expired.advance(Duration::from_secs(2)).unwrap();
    assert_eq!(
        hold.renew(Duration::from_secs(10)).await,
        Err(RenewalError {
            confirmed: 1,
            error: Error::Closed,
        })
    );
    assert_eq!(hold.remaining(), Duration::ZERO);
    assert!(matches!(hold.dispatch([1, 0]), Err(Error::Closed)));
    let id = request(1, 1).id;
    assert_eq!(first.local_remaining(id), Some(Duration::from_secs(10)));
    assert_eq!(last.local_remaining(id), Some(Duration::from_secs(2)));
}

#[cfg(feature = "shadow")]
#[tokio::test]
async fn shadow_renews_original_before_an_expired_attachment_fails() {
    use calcugator::{MemoryClient, QuotaClient, ShadowClient, Telemetry};
    let (local, attempts) = Telemetry::channel(16.try_into().unwrap());
    let client = ShadowClient::new(
        Arc::new(MemoryClient::manual(METERED)),
        MemoryClient::new(METERED).with_telemetry(local),
        |key, _| (*key, None),
        8.try_into().unwrap(),
        Telemetry::default(),
    )
    .unwrap();
    let mut hold = client.reserve(request(1, 1).amounts, [2, 1]).await.unwrap();
    let expired = Arc::new(MemoryStore::default());
    hold.attach(
        Lease::acquire(expired.clone(), request(1, 1), |report| {
            assert_eq!(report.send_now(), Ok(Outcome::Expired));
        })
        .await
        .unwrap(),
    )
    .unwrap();
    expired.advance(Duration::from_secs(2)).unwrap();
    assert_eq!(
        hold.renew(Duration::from_secs(120))
            .await
            .unwrap_err()
            .confirmed,
        1
    );
    drop(hold);
    drop(client);
    assert_eq!(
        attempts
            .into_iter()
            .filter(|e| e.operation == "renew")
            .count(),
        1
    );
}
