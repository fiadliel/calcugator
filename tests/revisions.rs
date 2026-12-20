//! Plan changes must preserve previous debits, holds and receipts.
use calcugator::{
    Bucket, BucketConfig, Charge, Error, MemoryClient, MemoryStore, Policy, Precision, QuotaStore,
    Recovery, ReserveError,
    leases::{Outcome, Request, Status},
};
use std::{collections::BTreeMap, time::Duration};

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum Key {
    Credits,
    Tokens,
    Rolling,
    Slots,
    Daily,
}
use Key::{Credits, Daily, Rolling, Slots, Tokens};

impl Bucket for Key {
    fn policy(&self) -> Policy {
        match self {
            Credits => Policy::Allowance { capacity: 8 },
            Tokens => tokens(8, 1),
            Rolling => Policy::SlidingWindow {
                capacity: 8,
                period_secs: 10.try_into().unwrap(),
                precision: Precision::Exact,
            },
            Slots => Policy::Concurrent { capacity: 8 },
            Daily => Policy::FixedWindow {
                capacity: 8,
                period_secs: 86400.try_into().unwrap(),
                offset_secs: 0,
            },
        }
    }
}

fn tokens(capacity: u64, refill_per_sec: u64) -> Policy {
    Policy::TokenBucket {
        capacity,
        refill_per_sec,
    }
}

fn plan(revision: u64, policy: Policy) -> BucketConfig {
    BucketConfig {
        revision,
        policy,
        charge: Charge::Meter(0),
    }
}

#[tokio::test]
async fn zero_amounts_still_check_revisions_and_closure_before_debit() {
    let client = MemoryClient::manual(|_| Charge::Fixed);
    client.publish(Credits, plan(1, Credits.policy())).unwrap();
    let amounts = BTreeMap::from([(Credits, 0), (Tokens, 1)]);
    for expected in [Recovery::RefreshPlan, Recovery::AllowanceClosed] {
        let Err(error) = client.reserve(amounts.clone(), [1]).await else {
            panic!("ignored a zero-unit payer");
        };
        assert_eq!(error.recovery(), Some(expected));
        assert_eq!(client.usage(&Tokens).unwrap().available(), 8);
        if expected == Recovery::RefreshPlan {
            client.close_allowance(Credits).unwrap();
        }
    }
}

#[tokio::test]
async fn downgrade_preserves_debt_and_the_original_charge_mapping() {
    let client = MemoryClient::manual(|_| Charge::Fixed);
    drop(client.reserve_one(Credits, 3).await.unwrap());
    let first = plan(1, Credits.policy());
    client.publish(Credits, first).unwrap();
    let amounts = BTreeMap::from([(Credits, 2)]);
    let hold = client
        .reserve_configured(amounts.clone(), [2], BTreeMap::from([(Credits, first)]))
        .await
        .unwrap();
    let second = BucketConfig {
        charge: Charge::Fixed,
        ..plan(2, Policy::Allowance { capacity: 1 })
    };
    client.publish(Credits, second).unwrap();
    let snapshot = client.usage(&Credits).unwrap();
    assert_eq!(
        snapshot,
        calcugator::Usage::Balance {
            capacity: 1,
            spent: 3,
            held: 2,
        }
    );
    assert_eq!(snapshot.available(), 0);
    assert_eq!(client.usage(&Credits).unwrap().available(), 0);
    hold.dispatch([2]).unwrap().finish([1]).unwrap();
    drop(hold);
    assert_eq!(client.usage(&Credits).unwrap().available(), 0);
    let third = BucketConfig {
        revision: 3,
        policy: Policy::Allowance { capacity: 6 },
        ..second
    };
    client.publish(Credits, third).unwrap();
    assert_eq!(client.usage(&Credits).unwrap().available(), 2);
    let fixed = client
        .reserve_configured(amounts, [2], BTreeMap::from([(Credits, third)]))
        .await
        .unwrap();
    client.publish(Credits, plan(4, Credits.policy())).unwrap();
    drop(fixed);
    assert_eq!(client.usage(&Credits).unwrap().available(), 2);
}

#[tokio::test]
async fn refill_switches_at_publication_and_cleanup_keeps_the_revision() {
    let client = MemoryClient::manual(|_| Charge::Fixed);
    drop(client.reserve_one(Tokens, 8).await.unwrap());
    client.advance(Duration::from_secs(2)).unwrap();
    let config = plan(7, tokens(3, 2));
    client.publish(Tokens, config).unwrap();
    client.publish(Tokens, config).unwrap();
    let reserve = |cfg| {
        client.reserve_configured(
            BTreeMap::from([(Tokens, 2), (Credits, 2)]),
            [2],
            BTreeMap::from([(Tokens, cfg)]),
        )
    };
    let Err(error) = reserve(config).await else {
        panic!("debt lost")
    };
    assert_eq!(error.recovery(), Some(Recovery::RetryAfter { seconds: 3 }));
    client.advance(Duration::from_secs(2)).unwrap();
    assert_eq!(client.usage(&Tokens).unwrap().available(), 1);
    client.advance(Duration::from_secs(1)).unwrap();
    assert_eq!(client.usage(&Tokens).unwrap().available(), 3);
    for wrong in [
        plan(6, config.policy),
        plan(7, tokens(3, 1)),
        BucketConfig {
            charge: Charge::Fixed,
            ..config
        },
    ] {
        assert!(matches!(
            client.publish(Tokens, wrong),
            Err(Error::RevisionConflict)
        ));
        let Err(error) = reserve(wrong).await else {
            panic!("stale revision admitted")
        };
        assert_eq!(error.recovery(), Some(Recovery::RefreshPlan));
        assert!(matches!(error.payer(), Some(&Tokens)));
    }
    assert!(client.reserve_one(Tokens, 1).await.is_err());
    assert_eq!(client.usage(&Credits).unwrap().available(), 8);
    drop(reserve(config).await.unwrap());
    assert_eq!(client.usage(&Credits).unwrap().available(), 6);
    assert_eq!(client.usage(&Tokens).unwrap().available(), 3);
}

#[tokio::test]
async fn slower_rate_replaces_the_old_cleanup_deadline() {
    let client = MemoryClient::manual(|_| Charge::Fixed);
    drop(client.reserve_one(Tokens, 8).await.unwrap());
    client.publish(Tokens, plan(1, tokens(8, 0))).unwrap();
    client.advance(Duration::from_secs(8)).unwrap();
    assert_eq!(client.usage(&Tokens).unwrap().available(), 0);
}

#[tokio::test]
async fn replay_uses_original_terms_and_expiry_releases_revised_slots() {
    let store = MemoryStore::default();
    let first = plan(1, Slots.policy());
    store.publish(Slots, first).unwrap();
    let mut request = Request {
        id: store.issue(1).unwrap(),
        amounts: BTreeMap::from([(Slots, 5), (Tokens, 5)]),
        configs: BTreeMap::from([(Slots, first)]),
        ttl: Duration::from_secs(2),
    };
    let open = store.reserve(&request).await.unwrap();
    let second = plan(2, Policy::Concurrent { capacity: 1 });
    store.publish(Slots, second).unwrap();
    store.publish(Tokens, plan(2, tokens(3, 2))).unwrap();
    assert_eq!(store.reserve(&request).await.unwrap(), open);
    let mut changed = request.clone();
    changed.configs.insert(Slots, second);
    assert!(matches!(
        store.reserve(&changed).await,
        Err(ReserveError::Failed(Error::Conflict))
    ));
    store.advance(Duration::from_secs(2)).unwrap();
    assert_eq!(store.sweep_now(1.try_into().unwrap()).unwrap(), 1);
    assert_eq!(store.usage(&Slots).unwrap().available(), 1);
    assert_eq!(store.usage(&Tokens).unwrap().available(), 0);
    store.advance(Duration::from_secs(2)).unwrap();
    assert_eq!(store.usage(&Tokens).unwrap().available(), 2);
    assert_eq!(
        store.reserve(&request).await.unwrap(),
        Status::Closed(Outcome::Expired)
    );
    request.id = store.issue(2).unwrap();
    assert!(matches!(
        store.reserve(&request).await,
        Err(ReserveError::Denied {
            recovery: Recovery::RefreshPlan,
            ..
        })
    ));
}

#[tokio::test]
async fn windows_keep_their_debit_history() {
    let client = MemoryClient::manual(|_| Charge::Fixed);
    let amounts = BTreeMap::from([(Daily, 6), (Rolling, 6)]);
    drop(client.reserve(amounts, [6]).await.unwrap());
    for key in [Daily, Rolling] {
        let mut policy = key.policy();
        match &mut policy {
            Policy::FixedWindow { capacity, .. } | Policy::SlidingWindow { capacity, .. } => {
                *capacity = 2;
            }
            _ => unreachable!(),
        }
        client.publish(key, plan(1, policy)).unwrap();
        assert_eq!(client.usage(&key).unwrap().available(), 0);
        assert!(matches!(
            client.publish(key, plan(2, Credits.policy())),
            Err(Error::InvalidBucket)
        ));
        match &mut policy {
            Policy::FixedWindow { offset_secs, .. } => *offset_secs = 1,
            Policy::SlidingWindow { period_secs, .. } => *period_secs = 20.try_into().unwrap(),
            _ => unreachable!(),
        }
        assert!(matches!(
            client.publish(key, plan(2, policy)),
            Err(Error::InvalidBucket)
        ));
    }
    client.advance(Duration::from_secs(10)).unwrap();
    assert_eq!(client.usage(&Rolling).unwrap().available(), 2);
    assert_eq!(client.usage(&Daily).unwrap().available(), 0);
    client.advance(Duration::from_hours(24)).unwrap();
    assert_eq!(client.usage(&Daily).unwrap().available(), 2);
}

// Compare lazy balances to a clock that refills every tick. Each run ends
// before lease expiry, which the replay test covers separately.
#[tokio::test]
async fn plan_changes_match_eager_accounting() {
    let mut seed = 0x5eed_u64;
    let mut sample = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for _ in 0..250 {
        let client = MemoryClient::manual(|_| Charge::Fixed);
        let mut current = plan(1, Tokens.policy());
        client.publish(Tokens, current).unwrap();
        let mut spent = 0_u64;
        let mut reserved = 0;
        let mut active = Vec::new();
        for _ in 0..55 {
            let free = current.policy.capacity().saturating_sub(reserved + spent);
            assert_eq!(client.usage(&Tokens).unwrap().available(), free);
            match sample() % 5 {
                0 => {
                    let Policy::TokenBucket { refill_per_sec, .. } = current.policy else {
                        unreachable!()
                    };
                    spent = spent.saturating_sub(refill_per_sec);
                    client.advance(Duration::from_secs(1)).unwrap();
                }
                1 => {
                    current = plan(current.revision + 1, tokens(sample() % 17, sample() % 4));
                    if sample().is_multiple_of(2) {
                        current.charge = Charge::Fixed;
                    }
                    client.publish(Tokens, current).unwrap();
                }
                2 if !active.is_empty() => {
                    let index = usize::try_from(sample() % active.len() as u64).unwrap();
                    let (hold, maximum, debit) = active.swap_remove(index);
                    drop(hold);
                    reserved -= maximum;
                    spent += debit;
                }
                _ => {
                    let maximum = 1 + sample() % 5;
                    let result = client
                        .reserve_configured(
                            BTreeMap::from([(Tokens, maximum)]),
                            [maximum],
                            BTreeMap::from([(Tokens, current)]),
                        )
                        .await;
                    assert_eq!(result.is_ok(), maximum <= free);
                    if let Ok(hold) = result {
                        let actual = sample() % (maximum + 1);
                        hold.dispatch([maximum]).unwrap().finish([actual]).unwrap();
                        let debit = match current.charge {
                            Charge::Fixed => maximum,
                            Charge::Meter(_) => actual,
                        };
                        reserved += maximum;
                        active.push((hold, maximum, debit));
                    }
                }
            }
        }
        for (hold, _, debit) in active {
            drop(hold);
            spent += debit;
        }
        assert_eq!(
            client.usage(&Tokens).unwrap().available(),
            current.policy.capacity().saturating_sub(spent)
        );
    }
}

#[tokio::test]
async fn nonrefilling_spend_dominates_a_hold_on_an_earlier_key() {
    let client = MemoryClient::manual(|_| Charge::Fixed);
    let hold = client.reserve_one(Credits, 8).await.unwrap();
    let config = plan(1, tokens(8, 0));
    client.publish(Tokens, config).unwrap();
    let plans = BTreeMap::from([(Tokens, config)]);
    let debit = client
        .reserve_configured(BTreeMap::from([(Tokens, 8)]), [8], plans.clone())
        .await
        .unwrap();
    let both = || {
        client.reserve_configured(
            BTreeMap::from([(Credits, 1), (Tokens, 1)]),
            [1],
            plans.clone(),
        )
    };
    let Err(pending) = both().await else {
        panic!("unexpected admission")
    };
    assert_eq!(pending.recovery(), Some(Recovery::WaitForCapacity));
    debit.dispatch([8]).unwrap().finish([8]).unwrap();
    drop(debit);
    let Err(exhausted) = both().await else {
        panic!("unexpected admission")
    };
    assert_eq!(exhausted.recovery(), Some(Recovery::RequestQuota));
    drop(hold);
}
