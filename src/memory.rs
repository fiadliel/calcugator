//! Shared accounting for the local client and replayable memory store.
use crate::{
    Bucket, BucketConfig, Capabilities, Error, GrantSettlement, PayerReport, Policy, QuotaReport,
    Recovery, ReserveError, Usage, sliding,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};

pub(super) struct Buckets<K>(Mutex<Ledger<K>>);

struct Ledger<K> {
    now: Duration,
    windows: sliding::Windows<K>,
    schedules: BTreeMap<u32, crate::Schedule>,
    #[cfg(feature = "calendar")]
    calendars: BTreeMap<u32, crate::Calendar>,
    configs: BTreeMap<K, BucketConfig>,
    grants: BTreeSet<K>,
    // Disjoint from ordinary closed keys, which are eligible for automatic cleanup.
    finalizing: BTreeSet<K>,
    grant_cleanup: BTreeSet<(u64, K)>,
    closed: BTreeSet<K>,
    balances: BTreeMap<K, Balance>,
    cleanup: BTreeSet<(u64, K)>,
}

#[derive(Clone, Copy)]
struct Balance {
    spent: u64,
    held: u64,
    tick: u64,
}

impl Balance {
    // A downgrade can put both held and spent above capacity. Only clamp
    // the displayed headroom, so a later refund cannot erase debt.
    fn free(self, policy: Policy) -> u64 {
        policy
            .capacity()
            .saturating_sub(self.held)
            .saturating_sub(self.spent)
    }

    // When this entry can be forgotten without changing any future read.
    fn cleanup_at(self, policy: Policy, schedules: &BTreeMap<u32, crate::Schedule>) -> Option<u64> {
        let delay = match policy {
            Policy::TokenBucket { refill_per_sec, .. } if self.held == 0 && refill_per_sec > 0 => {
                self.spent.div_ceil(refill_per_sec)
            }
            _ => policy.window_left(self.tick, schedules)?,
        };
        self.tick.checked_add(delay)
    }
}

impl<K: Bucket> Ledger<K> {
    fn blocked(&self, key: &K, policy: Policy) -> bool {
        self.closed.contains(key)
            || (policy.grant_deadline().is_some() && !self.grants.contains(key))
    }

    // A local release reschedules a pinned grant. Replayable stores also
    // check for retirement when removing the final receipt.
    fn sweep_grants(&mut self, limit: usize, pinned: impl Fn(&K) -> bool) -> usize {
        let mut count = 0;
        while count < limit
            && self
                .grant_cleanup
                .first()
                .is_some_and(|(at, _)| Duration::from_millis(*at) <= self.now)
        {
            let Some((_, key)) = self.grant_cleanup.pop_first() else {
                break;
            };
            if !pinned(&key) && self.balances.get(&key).is_none_or(|b| b.held == 0) {
                self.remove_grant(&key);
            }
            count += 1;
        }
        count
    }

    fn reschedule_grant(&mut self, key: &K, create_before_ms: u64) {
        if self.closed.contains(key) {
            self.grant_cleanup.insert((create_before_ms, key.clone()));
        }
    }

    fn last_receipt(&mut self, key: &K, create_before_ms: u64) {
        if self.now >= Duration::from_millis(create_before_ms) && self.closed.contains(key) {
            self.grant_cleanup.remove(&(create_before_ms, key.clone()));
            self.remove_grant(key);
        }
    }

    fn remove_grant(&mut self, key: &K) {
        self.finalizing.remove(key);
        self.closed.remove(key);
        self.balances.remove(key);
        self.configs.remove(key);
    }

    fn policy(&self, key: &K, fallback: Policy) -> Policy {
        self.configs
            .get(key)
            .map_or(fallback, |config| config.policy)
    }

    fn ensure_coverage(&mut self, policy: Policy) -> Result<(), Error> {
        if !self.uncovered(policy) {
            return Ok(());
        }
        #[cfg(feature = "calendar")]
        if let Policy::ScheduledWindow { schedule, .. } = policy
            && let Some(calendar) = self.calendars.get(&schedule)
        {
            let old = self.schedules.get(&schedule);
            let now = self.now.as_secs();
            let mut proposal = calendar.proposal(now, old)?;
            if proposal.activate(old, now)? {
                self.schedules.insert(schedule, proposal);
            }
            return Ok(());
        }
        Err(Error::ScheduleUnavailable)
    }

    fn uncovered(&self, policy: Policy) -> bool {
        matches!(policy, Policy::ScheduledWindow { .. })
            && policy
                .window_left(self.now.as_secs(), &self.schedules)
                .is_none()
    }

    fn usage(&mut self, key: &K) -> Usage {
        let default = key.policy();
        if self.blocked(key, default) {
            return Usage::Blocked;
        }
        let policy = self.policy(key, default);
        if self.uncovered(policy) {
            return Usage::Blocked;
        }
        let capacity = policy.capacity();
        let (spent, held) = if let Policy::SlidingWindow { .. } = policy {
            let used = self.windows.used(key, self.now);
            let held = self.windows.held(key);
            (used - held, held)
        } else {
            let Balance { spent, held, .. } = self.balance(key, policy);
            (spent, held)
        };
        Usage::Balance {
            capacity,
            spent,
            held,
        }
    }

    // The capacity check runs first, so capacity - amount cannot underflow.
    fn shortage(&mut self, key: &K, policy: Policy, amount: u64) -> Option<Recovery> {
        let room = policy.capacity() - amount;
        if let Policy::SlidingWindow { .. } = policy {
            let used = self.windows.used(key, self.now);
            if used <= room {
                return None;
            }
            return Some(
                self.windows
                    .delay(key, self.now, used - room)
                    .map_or(Recovery::WaitForCapacity, |seconds| Recovery::RetryAfter {
                        seconds,
                    }),
            );
        }
        let balance = self.balance(key, policy);
        if amount <= balance.free(policy) {
            return None;
        }
        if let Some(seconds) = policy.window_left(self.now.as_secs(), &self.schedules) {
            return Some(Recovery::RetryAfter { seconds });
        }
        if let Policy::TokenBucket { refill_per_sec, .. } = policy
            && refill_per_sec > 0
        {
            return Some(if balance.held > room {
                Recovery::WaitForCapacity
            } else {
                Recovery::RetryAfter {
                    seconds: (balance.spent - (room - balance.held)).div_ceil(refill_per_sec),
                }
            });
        }
        // Even a full refund cannot restore a depleted allowance.
        Some(if balance.spent > room {
            Recovery::RequestQuota
        } else {
            Recovery::WaitForCapacity
        })
    }

    // Cleanup is optional for correctness. Reads always apply elapsed time,
    // including before releasing a hold, when it still excludes refill.
    fn balance(&self, key: &K, policy: Policy) -> Balance {
        let full = Balance {
            spent: 0,
            held: 0,
            tick: self.now.as_secs(),
        };
        let Some(mut b) = self.balances.get(key).copied() else {
            return full;
        };
        if policy.rolled_over(b.tick, self.now.as_secs(), &self.schedules) {
            return full;
        }
        if let Policy::TokenBucket { refill_per_sec, .. } = policy {
            let elapsed = self.now.as_secs() - b.tick;
            b.spent = b
                .spent
                .saturating_sub(elapsed.saturating_mul(refill_per_sec));
        }
        b.tick = self.now.as_secs();
        b
    }

    fn save(&mut self, key: &K, policy: Policy, b: Balance) {
        let idle = b.spent == 0 && b.held == 0;
        let old = if idle {
            self.balances.remove(key)
        } else {
            self.balances.insert(key.clone(), b)
        };
        if let Some(at) = old.and_then(|previous| previous.cleanup_at(policy, &self.schedules)) {
            self.cleanup.remove(&(at, key.clone()));
        }
        if !idle && let Some(at) = b.cleanup_at(policy, &self.schedules) {
            self.cleanup.insert((at, key.clone()));
        }
    }

    fn prune(&mut self, limit: usize) {
        self.windows.prune(self.now, limit);
        for _ in 0..limit {
            if self
                .cleanup
                .first()
                .is_none_or(|(at, _)| *at > self.now.as_secs())
            {
                break;
            }
            // An old scheduled deadline may still be queued after the shared
            // calendar advanced and a newer balance replaced this payer's.
            if let Some((at, key)) = self.cleanup.pop_first()
                && self
                    .balances
                    .get(&key)
                    .is_some_and(|balance| balance.tick < at)
            {
                self.balances.remove(&key);
            }
        }
    }
}

impl<K: Bucket> Buckets<K> {
    /// Start with every bucket at capacity.
    #[must_use]
    pub(super) fn new() -> Arc<Self> {
        Self::starting_at(Duration::ZERO)
    }

    pub(super) fn starting_at(now: Duration) -> Arc<Self> {
        Arc::new(Self(Mutex::new(Ledger {
            now,
            windows: sliding::Windows::new(),
            schedules: BTreeMap::new(),
            #[cfg(feature = "calendar")]
            calendars: BTreeMap::new(),
            configs: BTreeMap::new(),
            grants: BTreeSet::new(),
            finalizing: BTreeSet::new(),
            grant_cleanup: BTreeSet::new(),
            closed: BTreeSet::new(),
            balances: BTreeMap::new(),
            cleanup: BTreeSet::new(),
        })))
    }

    // Local clients have no receipts. Replayable stores only reclaim grants
    // in sweep_now, which can inspect the receipt counts.
    pub(super) fn advance_to(&self, now: Duration, local_cleanup: usize) -> Result<(), Error> {
        let mut ledger = self.0.lock().map_err(|_| Error::Internal)?;
        let tick = now.as_secs() > ledger.now.as_secs();
        ledger.now = now;
        ledger.sweep_grants(local_cleanup, |_| false);
        if tick {
            ledger.prune(64);
        }
        Ok(())
    }

    #[cfg(test)]
    fn refill(&self, seconds: u64) -> Result<(), Error> {
        let now = self.0.lock().map_err(|_| Error::Internal)?.now;
        self.advance_to(now + Duration::from_secs(seconds), 0)
    }

    pub(super) fn last_receipt(&self, key: &K, create_before_ms: u64) -> Result<(), Error> {
        self.0
            .lock()
            .map_err(|_| Error::Unavailable)?
            .last_receipt(key, create_before_ms);
        Ok(())
    }

    pub(super) fn sweep_grants(
        &self,
        limit: usize,
        pinned: impl Fn(&K) -> bool,
    ) -> Result<usize, Error> {
        Ok(self
            .0
            .lock()
            .map_err(|_| Error::Unavailable)?
            .sweep_grants(limit, pinned))
    }

    pub(super) fn usage(&self, key: &K) -> Result<Usage, Error> {
        Ok(self.0.lock().map_err(|_| Error::Unavailable)?.usage(key))
    }
}

impl<K: Bucket> Buckets<K> {
    pub(super) fn create_grant(&self, key: K) -> std::result::Result<(), Error> {
        let Policy::Grant {
            create_before_ms, ..
        } = key.policy()
        else {
            return Err(Error::InvalidBucket);
        };
        Capabilities::MEMORY.validate(key.policy())?;
        let mut ledger = self.0.lock().map_err(|_| Error::Unavailable)?;
        if ledger.grants.contains(&key) {
            return Ok(());
        }
        if ledger.closed.contains(&key)
            || ledger.finalizing.contains(&key)
            || ledger.now >= Duration::from_millis(create_before_ms)
        {
            return Err(Error::AllowanceClosed);
        }
        ledger.grants.insert(key);
        Ok(())
    }

    pub(super) fn close_allowance(&self, key: K) -> std::result::Result<(), Error> {
        let mut ledger = self.0.lock().map_err(|_| Error::Unavailable)?;
        match key.policy() {
            Policy::Grant {
                create_before_ms, ..
            } => {
                Capabilities::MEMORY.validate(key.policy())?;
                if ledger.finalizing.contains(&key) {
                    return Ok(());
                }
                if !ledger.grants.remove(&key)
                    && ledger.now >= Duration::from_millis(create_before_ms)
                {
                    return Ok(());
                }
                ledger.grant_cleanup.insert((create_before_ms, key.clone()));
            }
            Policy::Allowance { .. } => {}
            _ => return Err(Error::InvalidBucket),
        }
        ledger.closed.insert(key);
        Ok(())
    }

    pub(super) fn finalize_grant(&self, key: &K) -> std::result::Result<GrantSettlement, Error> {
        let policy = key.policy();
        if !matches!(policy, Policy::Grant { .. }) {
            return Err(Error::InvalidBucket);
        }
        Capabilities::MEMORY.validate(policy)?;
        let mut ledger = self.0.lock().map_err(|_| Error::Unavailable)?;
        if ledger.grants.remove(key) {
            ledger.finalizing.insert(key.clone());
        } else if !ledger.finalizing.contains(key) {
            return Err(Error::AllowanceClosed);
        }
        let balance = ledger.balance(key, policy);
        Ok(GrantSettlement::new(balance.spent, balance.held))
    }

    pub(super) fn retire_allowance(
        &self,
        key: &K,
        pending: bool,
    ) -> std::result::Result<bool, Error> {
        let mut ledger = self.0.lock().map_err(|_| Error::Unavailable)?;
        if let Policy::Grant {
            create_before_ms, ..
        } = key.policy()
        {
            if ledger.grants.contains(key) {
                return Err(Error::InvalidBucket);
            }
            if pending
                || ledger.now < Duration::from_millis(create_before_ms)
                || ledger.balances.get(key).is_some_and(|b| b.held != 0)
            {
                return Ok(false);
            }
            ledger
                .grant_cleanup
                .remove(&(create_before_ms, key.clone()));
            ledger.remove_grant(key);
            return Ok(true);
        }
        if !ledger.closed.contains(key) {
            return Err(Error::InvalidBucket);
        }
        if pending || ledger.balances.get(key).is_some_and(|b| b.held != 0) {
            return Ok(false);
        }
        ledger.balances.remove(key);
        ledger.configs.remove(key);
        Ok(true)
    }

    #[cfg(feature = "calendar")]
    pub(super) fn register_calendar(
        &self,
        id: u32,
        calendar: crate::Calendar,
    ) -> Result<(), Error> {
        self.0
            .lock()
            .map_err(|_| Error::Unavailable)?
            .calendars
            .insert(id, calendar);
        Ok(())
    }

    pub(super) fn schedule(&self, id: u32) -> std::result::Result<Option<crate::Schedule>, Error> {
        Ok(self
            .0
            .lock()
            .map_err(|_| Error::Unavailable)?
            .schedules
            .get(&id)
            .cloned())
    }

    pub(super) fn publish_schedule(
        &self,
        id: u32,
        mut schedule: crate::Schedule,
    ) -> Result<(), Error> {
        let mut ledger = self.0.lock().map_err(|_| Error::Unavailable)?;
        if schedule.activate(ledger.schedules.get(&id), ledger.now.as_secs())? {
            ledger.schedules.insert(id, schedule);
        }
        Ok(())
    }

    pub(super) fn publish(&self, key: K, config: BucketConfig) -> std::result::Result<(), Error> {
        let mut ledger = self.0.lock().map_err(|_| Error::Unavailable)?;
        let default = key.policy();
        if default.grant_deadline() != config.policy.grant_deadline() {
            return Err(Error::InvalidBucket);
        }
        if ledger.blocked(&key, default) {
            return Err(Error::AllowanceClosed);
        }
        if let Some(old) = ledger.configs.get(&key) {
            if *old == config {
                return Ok(());
            }
            if config.revision <= old.revision {
                return Err(Error::RevisionConflict);
            }
        }
        let previous = ledger.policy(&key, default);
        if !previous.compatible(config.policy) {
            return Err(Error::InvalidBucket);
        }
        // Apply the previous rate and remove its cleanup deadline before
        // replacing the configuration. Sliding counters retain their expiry.
        let balance = ledger.balance(&key, previous);
        if let Some(at) = ledger
            .balances
            .remove(&key)
            .and_then(|b| b.cleanup_at(previous, &ledger.schedules))
        {
            ledger.cleanup.remove(&(at, key.clone()));
        }
        ledger.save(&key, config.policy, balance);
        ledger.configs.insert(key, config);
        Ok(())
    }

    #[cfg(test)]
    fn reserve(
        self: &Arc<Self>,
        amounts: &BTreeMap<K, u64>,
    ) -> Result<MemoryHold<K>, ReserveError<K>> {
        self.reserve_configured(Self::prepare(amounts), &BTreeMap::new())
    }

    // Build the hold directly from the request. Only the immutable defaults
    // are safe to resolve before locking the client's accounting state.
    pub(super) fn prepare(amounts: &BTreeMap<K, u64>) -> Vec<(K, u64, Policy)> {
        amounts
            .iter()
            .map(|(key, &amount)| (key.clone(), amount, key.policy()))
            .collect()
    }

    pub(super) fn reserve_configured(
        self: &Arc<Self>,
        mut amounts: Vec<(K, u64, Policy)>,
        configs: &BTreeMap<K, BucketConfig>,
    ) -> Result<MemoryHold<K>, ReserveError<K>> {
        let mut ledger = self.0.lock().map_err(|_| Error::Internal)?;
        let mut stale = None;
        for (key, _, policy) in &mut amounts {
            let config = configs.get(key);
            if let Some(plan) = config {
                if policy.grant_deadline() != plan.policy.grant_deadline() {
                    return Err(Error::InvalidBucket.into());
                }
                *policy = plan.policy;
            }
            if ledger.blocked(key, *policy) {
                return Err(ReserveError::denied(key, Recovery::AllowanceClosed));
            }
            // Closure takes precedence over a stale plan on an earlier payer.
            if stale.is_none() && ledger.configs.get(key) != config {
                stale = Some(&*key);
            }
        }
        if let Some(key) = stale {
            return Err(ReserveError::denied(key, Recovery::RefreshPlan));
        }
        for (_, _, policy) in &amounts {
            ledger.ensure_coverage(*policy)?;
        }
        // Zero amounts still participate in closure and revision checks.
        amounts.retain(|(_, amount, _)| *amount != 0);
        // An impossible requirement takes precedence over temporary shortages.
        if let Some((key, _, _)) = amounts
            .iter()
            .find(|(_, amount, policy)| *amount > policy.capacity())
        {
            return Err(ReserveError::denied(key, Recovery::ReduceRequest));
        }
        let admitted = ledger.now;
        let second = admitted.as_secs();
        ledger.prune(4);
        // A non-refilling shortage dominates a live hold, which in turn
        // rules out a timed retry. Match the Redis script in any key order.
        let mut timed = None;
        let mut blocked = None;
        for (scope, amount, policy) in &amounts {
            match ledger.shortage(scope, *policy, *amount) {
                None => {}
                Some(Recovery::RetryAfter { seconds }) => {
                    if timed.is_none_or(|(_, longest)| seconds > longest) {
                        timed = Some((scope, seconds));
                    }
                }
                Some(Recovery::WaitForCapacity) => {
                    blocked.get_or_insert(scope);
                }
                Some(other) => return Err(ReserveError::denied(scope, other)),
            }
        }
        if let Some(key) = blocked {
            return Err(ReserveError::denied(key, Recovery::WaitForCapacity));
        }
        if let Some((key, seconds)) = timed {
            return Err(ReserveError::denied(key, Recovery::RetryAfter { seconds }));
        }
        for &(ref scope, amount, policy) in &amounts {
            if let Some(at) = policy.sliding_expiry(admitted) {
                ledger.windows.debit(scope, at, amount);
                continue;
            }
            let b = ledger.balance(scope, policy);
            ledger.save(
                scope,
                policy,
                Balance {
                    tick: second,
                    spent: b.spent,
                    held: b.held + amount,
                },
            );
        }

        Ok(MemoryHold {
            store: self.clone(),
            admitted,
            amounts,
        })
    }
}

/// Outstanding in-memory reservation.
pub(super) struct MemoryHold<K: Bucket> {
    store: Arc<Buckets<K>>,
    admitted: Duration,
    pub(super) amounts: Vec<(K, u64, Policy)>,
}

#[cfg(test)]
impl<K: Bucket> MemoryHold<K> {
    fn settle(mut self, usage: impl Fn(&K, u64) -> u64) {
        let _ = self.try_settle(usage);
    }
}

impl<K: Bucket> MemoryHold<K> {
    pub(super) fn try_settle(&mut self, usage: impl Fn(&K, u64) -> u64) -> Option<usize> {
        // Evaluate application code outside the lock. A panic or invalid usage
        // leaves the original reservation intact for conservative Drop.
        let actual: Vec<_> = self
            .amounts
            .iter()
            .map(|&(ref key, amount, _)| {
                let used = usage(key, amount);
                (used <= amount).then_some(used)
            })
            .collect::<Option<_>>()?;
        self.release(Some(&actual)).ok()
    }

    // Only positive debits are in this hold. Expiry charges all of them in full.
    pub(super) fn release(&mut self, actual: Option<&[u64]>) -> Result<usize, Error> {
        let mut ledger = self.store.0.lock().map_err(|_| Error::Unavailable)?;
        let clock = ledger.now;
        let now = clock.as_secs();
        let mut refunded = 0;
        let mut credits = Vec::new();
        let mut updates = Vec::with_capacity(self.amounts.len());
        for (i, &(ref key, amount, policy)) in self.amounts.iter().enumerate() {
            let used = actual.map_or(amount, |units| units[i]);
            if let Some(at) = policy.sliding_expiry(self.admitted) {
                if at > clock.as_nanos() {
                    if !ledger.windows.can_release(key, at, amount) {
                        return Err(Error::Unavailable);
                    }
                    // Every slice fits if the total across all live slices fits.
                    if used > amount {
                        ledger
                            .windows
                            .used(key, clock)
                            .checked_add(used - amount)
                            .ok_or(Error::BalanceOverflow)?;
                    }
                    refunded += usize::from(used < amount);
                    credits.push((key, at, amount, used));
                }
                continue;
            }
            if policy.rolled_over(self.admitted.as_secs(), now, &ledger.schedules) {
                continue;
            }
            let charge = if matches!(policy, Policy::Concurrent { .. }) {
                0
            } else {
                refunded += usize::from(used < amount);
                used
            };
            let policy = ledger.policy(key, policy);
            let b = ledger.balance(key, policy);
            let held = b.held.checked_sub(amount).ok_or(Error::Unavailable)?;
            let spent = b.spent.checked_add(charge).ok_or(Error::BalanceOverflow)?;
            // Other leases must still be able to expire at their maxima.
            spent.checked_add(held).ok_or(Error::BalanceOverflow)?;
            updates.push((
                key,
                policy,
                Balance {
                    spent,
                    held,
                    tick: now,
                },
            ));
        }
        for (key, at, amount, used) in credits {
            ledger.windows.release(key, at, amount, used);
        }
        for (key, policy, b) in updates {
            ledger.save(key, policy, b);
            if let Policy::Grant {
                create_before_ms, ..
            } = policy
                && b.held == 0
            {
                ledger.reschedule_grant(key, create_before_ms);
            }
        }
        drop(ledger);
        self.amounts.clear();
        Ok(refunded)
    }
}

impl<K: Bucket> Drop for MemoryHold<K> {
    fn drop(&mut self) {
        if !self.amounts.is_empty() {
            let _ = self.release(None);
        }
    }
}

impl<K: Bucket> Buckets<K> {
    pub(super) fn report(&self, keys: &[K]) -> Result<QuotaReport<K>, Error> {
        if keys.is_empty() {
            return Err(Error::InvalidBucket);
        }
        let mut ledger = self.0.lock().map_err(|_| Error::Unavailable)?;
        let second = ledger.now.as_secs();
        let as_of_ms = u64::try_from(ledger.now.as_millis()).map_err(|_| Error::Internal)?;
        let mut payers = BTreeMap::new();
        for key in keys {
            let usage = ledger.usage(key);
            let policy = ledger.policy(key, key.policy());
            let revision = ledger
                .configs
                .get(key)
                .filter(|_| usage != Usage::Blocked)
                .map(|config| config.revision);
            let refill_per_sec = match policy {
                Policy::TokenBucket { refill_per_sec, .. } => Some(refill_per_sec),
                _ => None,
            };
            let reset_at_ms = policy
                .window_left(second, &ledger.schedules)
                .map(|left| {
                    second
                        .checked_add(left)
                        .and_then(|at| at.checked_mul(1000))
                        .ok_or(Error::Internal)
                })
                .transpose()?;
            // usage() has already discarded every expired counter for this key.
            let next_expiry_ms = ledger
                .windows
                .next_expiry(key)
                .map(|ns| u64::try_from(ns.div_ceil(1_000_000)).map_err(|_| Error::Internal))
                .transpose()?;
            let row = PayerReport {
                usage,
                revision,
                refill_per_sec,
                reset_at_ms,
                next_expiry_ms,
            };
            if payers.insert(key.clone(), row).is_some() {
                return Err(Error::InvalidBucket);
            }
        }
        Ok(QuotaReport { as_of_ms, payers })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
    struct Account(String);

    impl Bucket for Account {
        fn policy(&self) -> Policy {
            if self.0 == "session" {
                Policy::Grant {
                    capacity: 10,
                    create_before_ms: 100,
                }
            } else if self.0 == "fixed" {
                Policy::Allowance { capacity: 10 }
            } else {
                Policy::TokenBucket {
                    capacity: 10,
                    refill_per_sec: 2,
                }
            }
        }
    }

    #[test]
    fn closed_grant_releases_its_last_record() {
        let store = Buckets::new();
        let key = Account("session".into());
        store.create_grant(key.clone()).unwrap();
        let hold = store.reserve(&BTreeMap::from([(key.clone(), 2)])).unwrap();
        store.close_allowance(key.clone()).unwrap();
        store.advance_to(Duration::from_millis(100), 1).unwrap();
        assert!(store.0.lock().unwrap().closed.contains(&key));
        drop(hold);
        store.advance_to(Duration::from_millis(101), 1).unwrap();
        let ledger = store.0.lock().unwrap();
        assert!(ledger.grants.is_empty() && ledger.grant_cleanup.is_empty());
        assert!(ledger.closed.is_empty() && ledger.balances.is_empty());
    }

    fn charges(a: u64, b: u64) -> BTreeMap<Account, u64> {
        BTreeMap::from([(Account("a".into()), a), (Account("fixed".into()), b)])
    }

    #[test]
    fn delayed_cleanup_never_loses_a_new_hold_or_delays_refill() {
        let store = Buckets::new();
        let keys = (0..100)
            .map(|id| (Account(format!("{id:02}")), 2))
            .collect();
        drop(store.reserve(&keys).unwrap());
        store.refill(1).unwrap();
        // The last entry is past its refill time but still queued.
        let key = Account("99".into());
        assert!(store.0.lock().unwrap().balances.contains_key(&key));
        assert_eq!(store.usage(&key).unwrap().available(), 10);
        let hold = store.reserve(&BTreeMap::from([(key.clone(), 10)])).unwrap();
        store.refill(1).unwrap();
        assert!(store.0.lock().unwrap().cleanup.is_empty());
        assert_eq!(store.usage(&key).unwrap().available(), 0);
        hold.settle(|_, _| 3);
        assert_eq!(store.usage(&key).unwrap().available(), 7);
        store.refill(1).unwrap();
        assert_eq!(store.usage(&key).unwrap().available(), 9);
        store.refill(1).unwrap();
        assert!(store.0.lock().unwrap().balances.is_empty());
    }

    #[test]
    fn admission_and_refunds_are_atomic() {
        let store = Buckets::new();
        let a = Account("a".into());
        let b = Account("fixed".into());
        let held = store.reserve(&charges(7, 6)).unwrap();
        store.refill(u64::MAX - 1).unwrap();
        assert_eq!(store.usage(&a).unwrap().available(), 3);
        assert!(store.reserve(&charges(3, 5)).is_err());
        assert_eq!(store.usage(&a).unwrap().available(), 3);
        held.settle(|key, max| if *key == a { 2 } else { max });
        assert_eq!(store.usage(&a).unwrap().available(), 8);
        assert_eq!(store.usage(&b).unwrap().available(), 4);
        store.refill(1).unwrap();
        assert_eq!(store.usage(&a).unwrap().available(), 10);
        assert!(store.reserve(&charges(0, 5)).is_err());
        assert_eq!(store.usage(&b).unwrap().available(), 4);
    }

    #[test]
    fn invalid_or_missing_reports_charge_in_full_and_release_capacity() {
        let store = Buckets::new();
        let a = Account("a".into());
        let held = store.reserve(&charges(7, 6)).unwrap();
        held.settle(|key, max| if *key == a { 0 } else { max + 1 });
        assert_eq!(store.usage(&a).unwrap().available(), 3);
        drop(store.reserve(&charges(3, 0)).unwrap());
        assert_eq!(store.usage(&a).unwrap().available(), 0);
        store.refill(5).unwrap();
        assert_eq!(store.usage(&a).unwrap().available(), 10);
    }

    #[test]
    fn unwind_during_settlement_keeps_debit_without_poisoning_store() {
        let store = Buckets::new();
        let held = store.reserve(&charges(4, 0)).unwrap();
        assert!(std::panic::catch_unwind(|| held.settle(|_, _| panic!("missing usage"))).is_err());
        assert_eq!(store.usage(&Account("a".into())).unwrap().available(), 6);
        store.refill(2).unwrap();
        assert_eq!(store.usage(&Account("a".into())).unwrap().available(), 10);
    }

    #[test]
    fn poisoned_store_reports_internal_failure() {
        let store = Buckets::new();
        let held = store.reserve(&charges(1, 0)).unwrap();
        let panic = std::panic::catch_unwind(|| {
            let _guard = store.0.lock().unwrap();
            panic!("simulate failed bookkeeping");
        });
        assert!(panic.is_err());
        drop(held);
        let Err(error) = store.reserve(&charges(1, 0)) else {
            panic!("poisoned store admitted a request");
        };
        assert!(matches!(error, ReserveError::Failed(Error::Internal)));
        assert_eq!(store.refill(1).unwrap_err(), Error::Internal);
    }
}
