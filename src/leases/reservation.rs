use super::Lease;
use crate::{Bucket, BucketConfig, Error};
use std::collections::BTreeMap;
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

struct DispatchState<const N: usize> {
    used: [u64; N],
    started: bool,
}

/// A reservation renewal stopped before confirming a safe dispatch interval.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RenewalError {
    /// Number of leases confirmed in attachment order, starting with the original.
    /// The next lease may also have renewed if its response was lost.
    pub confirmed: usize,
    /// The first failure, or [`Error::Closed`] if the dispatch margin ran out.
    pub error: Error,
}

impl std::fmt::Display for RenewalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Renewal failed after {} confirmed leases ({})",
            self.confirmed, self.error
        )
    }
}

impl std::error::Error for RenewalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// Tracks usage of `N` resources for one execution.
///
/// Use the same resource order for the limits, dispatch maxima, and usage
/// reports. Dropping the reservation submits one report per lease, even on
/// cancellation. Each store settles independently.
#[must_use]
pub struct Reservation<K, const N: usize> {
    #[cfg(feature = "shadow")]
    pub(crate) shadow: Option<Box<crate::shadow::Sample<N>>>,
    limits: [u64; N],
    state: Mutex<DispatchState<N>>,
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
        let charges = Self::charges(&lease.amounts, &lease.configs, limits, charge);
        Self::bind(lease, limits, margin, charge, charges)
    }

    // Resolve the mapping exactly once, before a client acquires capacity.
    pub(crate) fn charges(
        amounts: &BTreeMap<K, u64>,
        configs: &BTreeMap<K, BucketConfig>,
        limits: [u64; N],
        charge: fn(&K) -> Charge,
    ) -> Result<Vec<Charge>, Error> {
        if amounts.is_empty() {
            return Err(Error::InvalidBucket);
        }
        let mut charges = Vec::with_capacity(amounts.len());
        for (key, amount) in amounts {
            let mapping = configs
                .get(key)
                .map_or_else(|| charge(key), |plan| plan.charge);
            if let Charge::Meter(i) = mapping
                && limits.get(i) != Some(amount)
            {
                return Err(Error::InvalidMapping);
            }
            charges.push(mapping);
        }
        Ok(charges)
    }

    pub(crate) fn bind(
        lease: Lease<K>,
        limits: [u64; N],
        margin: Duration,
        charge: fn(&K) -> Charge,
        charges: Result<Vec<Charge>, Error>,
    ) -> Result<Self, Error> {
        let mut reservation = Self {
            #[cfg(feature = "shadow")]
            shadow: None,
            limits,
            state: Mutex::new(DispatchState {
                used: [0; N],
                started: false,
            }),
            margin,
            payers: Vec::new(),
            charge,
        };
        reservation.add(lease, charges)?;
        Ok(reservation)
    }

    /// Add another unused lease during admission, before dispatching work.
    ///
    /// # Errors
    /// Returns [`Error::AlreadyDispatched`] after any successful dispatch,
    /// [`Error::InvalidMapping`] for invalid meters or mismatched limits, and
    /// [`Error::Closed`] inside the dispatch margin. On error the new lease
    /// reports zero usage.
    pub fn attach(&mut self, lease: Lease<K>) -> Result<(), Error> {
        let charges = Self::charges(&lease.amounts, &lease.configs, self.limits, self.charge);
        self.add(lease, charges)
    }

    fn add(
        &mut self,
        mut lease: Lease<K>,
        charges: Result<Vec<Charge>, Error>,
    ) -> Result<(), Error> {
        let checked = self
            .state
            .get_mut()
            .map_err(|_| Error::Internal)
            .map(|state| state.started);
        let checked = match checked {
            Err(error) => Err(error),
            Ok(true) => Err(Error::AlreadyDispatched),
            Ok(false) if lease.remaining() <= self.margin || self.expiring() => Err(Error::Closed),
            Ok(false) => charges,
        };
        let charges = match checked {
            Ok(charges) => charges,
            Err(error) => {
                lease.settle(|_, _| 0)?;
                return Err(error);
            }
        };
        lease.configs.clear();
        self.payers.push(Payers { lease, charges });
        Ok(())
    }

    fn expiring(&self) -> bool {
        self.payers
            .iter()
            .any(|payer| payer.lease.remaining() <= self.margin)
    }

    /// Time left for dispatch on the earliest lease, after the safety margin.
    /// This snapshot includes every attachment and can reach zero during renewal.
    #[must_use]
    pub fn remaining(&self) -> Duration {
        self.payers
            .iter()
            .map(|payer| payer.lease.remaining())
            .min()
            .unwrap_or_default()
            .saturating_sub(self.margin)
    }

    /// Request a total lifetime from each lease's own admission time.
    /// Returns the shortest remaining dispatch interval after the margin.
    /// In-flight dispatches retain their debits. No lock spans a store call.
    ///
    /// # Errors
    /// Stops at the first failure in attachment order. Confirmed extensions
    /// survive failure or cancellation. A lost reply can hide an extension.
    /// Retry the same target while the last confirmed deadlines permit work.
    /// Returns [`Error::Closed`] if no dispatch time remains after all replies.
    pub async fn renew(&self, lifetime: Duration) -> Result<Duration, RenewalError> {
        for (confirmed, payer) in self.payers.iter().enumerate() {
            payer
                .lease
                .renew(lifetime)
                .await
                .map_err(|error| RenewalError { confirmed, error })?;
            // Only the original lease participates in shadow accounting.
            // A later attachment can fail or be cancelled independently.
            #[cfg(feature = "shadow")]
            if confirmed == 0
                && let Some(sample) = &self.shadow
            {
                sample.renew(lifetime);
            }
        }
        let remaining = self.remaining();
        if remaining.is_zero() {
            return Err(RenewalError {
                confirmed: self.payers.len(),
                error: Error::Closed,
            });
        }
        Ok(remaining)
    }

    #[cfg(feature = "shadow")]
    pub(crate) fn original_amounts(&self) -> &BTreeMap<K, u64> {
        &self.payers[0].lease.amounts
    }

    // Shadow reservations have identical limits and no independent dispatches.
    #[cfg(feature = "shadow")]
    pub(crate) fn record_usage(&self, used: [u64; N]) {
        self.state.lock().unwrap().used = used;
    }

    /// Debit all dimensions together immediately before dispatching external work.
    /// Dropping the ticket leaves the maximum charged.
    ///
    /// # Errors
    /// Returns [`Error::Closed`] if any lease has at most the dispatch margin
    /// left, [`Error::BudgetExceeded`] if a resource would exceed its limit, or [`Error::Internal`] if the
    /// accounting lock is poisoned. An error leaves all balances unchanged.
    pub fn dispatch(&self, maximum: [u64; N]) -> Result<Dispatch<'_, N>, Error> {
        let mut state = self.state.lock().map_err(|_| Error::Internal)?;
        if self.expiring() {
            return Err(Error::Closed);
        }
        for i in 0..N {
            if maximum[i] > self.limits[i] - state.used[i] {
                return Err(Error::BudgetExceeded);
            }
        }
        for (total, amount) in state.used.iter_mut().zip(maximum) {
            *total += amount;
        }
        state.started = true;
        Ok(Dispatch {
            state: &self.state,
            maximum,
        })
    }
}

impl<K, const N: usize> Drop for Reservation<K, N> {
    fn drop(&mut self) {
        #[cfg(feature = "shadow")]
        if let Some(sample) = self.shadow.take() {
            sample.finish(self.state.get_mut().map_or(self.limits, |state| state.used));
        }
        // Poisoned counters cannot justify a refund. Lease drop charges maxima.
        let Ok(state) = self.state.get_mut() else {
            return;
        };
        for payer in &mut self.payers {
            for (amount, charge) in payer.lease.amounts.values_mut().zip(&payer.charges) {
                if let Charge::Meter(i) = charge {
                    *amount = state.used[*i];
                }
            }
        }
        // Each Lease now sends its adjusted amounts through its close handler.
    }
}

/// One in-flight dispatch. Only a definitive report can reduce its debit.
pub struct Dispatch<'a, const N: usize> {
    state: &'a Mutex<DispatchState<N>>,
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
        let mut state = self.state.lock().map_err(|_| Error::Internal)?;
        for ((total, max), n) in state.used.iter_mut().zip(self.maximum).zip(actual) {
            *total -= max - n;
        }
        Ok(())
    }
}
