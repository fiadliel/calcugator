use super::Lease;
use crate::{Bucket, Error};
use std::{sync::Mutex, time::Duration};

/// How a payer is charged when the execution ends.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Charge {
    /// Report the entire debit. Concurrent buckets still release their slots.
    Fixed,
    /// Charge usage in this zero-based dimension of the dispatch array.
    Meter(usize),
}

struct Payers<K> {
    lease: Lease<K>,
    // Same order as the immutable lease keys. No policy callbacks in Drop.
    charges: Vec<Charge>,
}

/// Tracks usage of `N` resources for one execution.
///
/// Use the same resource order for the limits, dispatch maxima, and usage
/// reports. Dropping the reservation submits one report per lease, even on
/// cancellation. Each store settles independently.
#[must_use]
pub struct Reservation<K, const N: usize> {
    limits: [u64; N],
    used: Mutex<[u64; N]>,
    margin: Duration,
    payers: Vec<Payers<K>>,
    charge: fn(&K) -> Charge,
}

impl<K: Bucket + Send + Sync + 'static, const N: usize> Reservation<K, N> {
    /// Bind an unused lease to resource limits. Allow a clock margin before expiry.
    ///
    /// # Errors
    /// Returns the same errors as [`Self::attach`].
    pub fn new(
        lease: Lease<K>,
        limits: [u64; N],
        margin: Duration,
        charge: fn(&K) -> Charge,
    ) -> Result<Self, Error> {
        let mut reservation = Self {
            limits,
            used: Mutex::new([0; N]),
            margin,
            payers: Vec::new(),
            charge,
        };
        reservation.attach(lease)?;
        Ok(reservation)
    }

    /// Add another unused lease during admission, before dispatching work.
    ///
    /// # Errors
    /// Returns [`Error::Internal`] for outstanding charges, invalid meter indices, or
    /// mismatched limits. Returns [`Error::Closed`] if any lease has at most
    /// the dispatch margin left. On error, reports zero usage for the new lease.
    pub fn attach(&mut self, mut lease: Lease<K>) -> Result<(), Error> {
        let charges: Vec<_> = lease
            .amounts
            .keys()
            .map(|key| {
                lease
                    .configs
                    .get(key)
                    .map_or_else(|| (self.charge)(key), |config| config.charge)
            })
            .collect();
        let invalid = self.used.get_mut().map_or(true, |used| *used != [0; N])
            || charges.iter().zip(lease.amounts.values()).any(|(charge, amount)| {
                matches!(charge, Charge::Meter(i) if self.limits.get(*i) != Some(amount))
            });
        if invalid || lease.remaining() <= self.margin || self.expiring() {
            lease.settle(|_, _| 0);
            return Err(if invalid {
                Error::Internal
            } else {
                Error::Closed
            });
        }
        lease.configs.clear();
        self.payers.push(Payers { lease, charges });
        Ok(())
    }

    fn expiring(&self) -> bool {
        self.payers
            .iter()
            .any(|payer| payer.lease.remaining() <= self.margin)
    }

    /// Debit all dimensions together immediately before dispatching external work.
    /// Dropping the ticket leaves the maximum charged.
    ///
    /// # Errors
    /// Returns [`Error::Closed`] if any lease has at most the dispatch margin
    /// left, [`Error::BudgetExceeded`] if a resource would exceed its limit, or [`Error::Internal`] if the
    /// accounting lock is poisoned. An error leaves all balances unchanged.
    pub fn dispatch(&self, maximum: [u64; N]) -> Result<Dispatch<'_, N>, Error> {
        let mut used = self.used.lock().map_err(|_| Error::Internal)?;
        if self.expiring() {
            return Err(Error::Closed);
        }
        for i in 0..N {
            if maximum[i] > self.limits[i] - used[i] {
                return Err(Error::BudgetExceeded);
            }
        }
        for (total, amount) in used.iter_mut().zip(maximum) {
            *total += amount;
        }
        Ok(Dispatch {
            used: &self.used,
            maximum,
        })
    }
}

impl<K, const N: usize> Drop for Reservation<K, N> {
    fn drop(&mut self) {
        // Poisoned counters cannot justify a refund. Lease drop charges maxima.
        let Ok(used) = self.used.get_mut() else {
            return;
        };
        for payer in &mut self.payers {
            for (amount, charge) in payer.lease.amounts.values_mut().zip(&payer.charges) {
                if let Charge::Meter(i) = charge {
                    *amount = used[*i];
                }
            }
        }
        // Each Lease now sends its adjusted amounts through its close handler.
    }
}

/// One in-flight dispatch. Only a definitive report can reduce its debit.
pub struct Dispatch<'a, const N: usize> {
    used: &'a Mutex<[u64; N]>,
    maximum: [u64; N],
}

impl<const N: usize> Dispatch<'_, N> {
    /// Refund unused resources exactly once.
    ///
    /// # Errors
    /// Returns [`Error::BudgetExceeded`] for an overrun in any resource or [`Error::Internal`] for a
    /// poisoned lock. Both errors retain the entire dispatch debit.
    pub fn finish(self, actual: [u64; N]) -> Result<(), Error> {
        if actual.iter().zip(self.maximum).any(|(&n, max)| n > max) {
            return Err(Error::BudgetExceeded);
        }
        let mut used = self.used.lock().map_err(|_| Error::Internal)?;
        for ((total, max), n) in used.iter_mut().zip(self.maximum).zip(actual) {
            *total -= max - n;
        }
        Ok(())
    }
}
