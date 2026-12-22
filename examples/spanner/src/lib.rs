//! An external, emulator-only store for static allowances and concurrent slots.
#[cfg(test)]
mod experiment;
mod transport;

use calcugator::{
    Bucket, Error, PayerReport, Policy, QuotaReport, QuotaReporter, QuotaStore, Recovery,
    ReserveError, Usage,
    leases::{Outcome, REPLAY_WINDOW, Request, ReservationId, Settlement, Status, validate_ttl},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    time::Duration,
};
use transport::{Emulator, Result as DbResult, Transaction};

pub trait SpannerKey: Bucket + Send + Sync {
    fn name(&self) -> &str;
}

pub struct Store {
    emulator: Emulator,
    domain: String,
}

const LIMIT: u64 = u32::MAX as u64;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Term {
    name: String,
    capacity: u64,
    slot: bool,
    amount: u64,
}

fn terms<'a, K: SpannerKey + 'a>(
    items: impl Iterator<Item = (&'a K, u64)>,
) -> Result<Vec<Term>, Error> {
    let mut names = BTreeSet::new();
    let mut terms = Vec::new();
    for (key, amount) in items {
        let name = key.name();
        let policy = key.policy();
        let slot = match policy {
            Policy::Allowance { .. } => false,
            Policy::Concurrent { .. } => true,
            _ => return Err(Error::InvalidBucket),
        };
        if !names.insert(name)
            || name.chars().count() > 256
            || amount > LIMIT
            || policy.capacity() > LIMIT
        {
            return Err(Error::InvalidBucket);
        }
        terms.push(Term {
            name: name.to_owned(),
            capacity: policy.capacity(),
            slot,
            amount,
        });
    }
    if terms.is_empty() {
        return Err(Error::InvalidBucket);
    }
    Ok(terms)
}

#[derive(Clone, Copy, Serialize, Deserialize)]
struct Balance {
    capacity: u64,
    slot: bool,
    spent: u64,
    held: u64,
}

type Balances = BTreeMap<String, Balance>;

#[derive(Serialize, Deserialize)]
struct Receipt {
    terms: Vec<Term>,
    ttl: u64,
    admitted: u64,
    deadline: u64,
    cutoff: u64,
    phase: Phase,
}

#[derive(Serialize, Deserialize)]
enum Phase {
    Open,
    Expired,
    Settled { actual: bool, usage: Vec<u64> },
}

enum Action {
    Reserve,
    Renew(u64),
    Settle {
        actual: bool,
        usage: Option<Vec<u64>>,
    },
}

impl Transaction<'_> {
    async fn load(&self, balances: &mut Balances, terms: &[Term]) -> DbResult<()> {
        for t in terms {
            if !balances.contains_key(&t.name) {
                let b = self.balance(&t.name).await?.unwrap_or(Balance {
                    capacity: t.capacity,
                    slot: t.slot,
                    spent: 0,
                    held: 0,
                });
                balances.insert(t.name.clone(), b);
            }
            let b = &balances[&t.name];
            if (b.capacity, b.slot) != (t.capacity, t.slot) {
                return Err(Error::InvalidBucket.into());
            }
        }
        Ok(())
    }

    fn save(&mut self, balances: Balances) -> DbResult<()> {
        for (name, b) in balances {
            self.save_balance(name, b)?;
        }
        Ok(())
    }

    fn receipt(&mut self, id: &str, r: &Receipt) -> DbResult<()> {
        let due = if matches!(r.phase, Phase::Open) {
            r.deadline
        } else {
            self.cleanup_at(r.cutoff)
        };
        self.mutations
            .push(json!({"insertOrUpdate":{"table":"Receipts",
            "columns":["DomainId","ReceiptId","DueMs","Payload"],
            "values":[[self.domain,id,due.to_string(),serde_json::to_string(r)?]]}}));
        Ok(())
    }
}

fn shortage(terms: &[Term], balances: &Balances) -> Option<(usize, Recovery)> {
    let mut blocked = None;
    let mut depleted = None;
    for (i, t) in terms.iter().enumerate() {
        let b = &balances[&t.name];
        if t.amount > b.capacity {
            return Some((i, Recovery::ReduceRequest));
        }
        if t.amount == 0 {
            continue;
        }
        if b.spent + t.amount > b.capacity {
            depleted.get_or_insert((i, Recovery::RequestQuota));
        } else if b.spent + b.held + t.amount > b.capacity {
            blocked.get_or_insert((i, Recovery::WaitForCapacity));
        }
    }
    depleted.or(blocked)
}

fn release(balances: &mut Balances, terms: &[Term], usage: Option<&[u64]>) -> Result<(), Error> {
    for (i, t) in terms.iter().enumerate() {
        let b = balances.get_mut(&t.name).ok_or(Error::Backend)?;
        b.held = b.held.checked_sub(t.amount).ok_or(Error::Backend)?;
        if !b.slot {
            b.spent += usage.map_or(t.amount, |u| u[i]);
        }
        if b.spent + b.held > 2 * LIMIT {
            return Err(Error::BalanceOverflow);
        }
    }
    Ok(())
}

impl Store {
    pub fn local(port: u16, domain: String) -> Self {
        Self {
            emulator: Emulator::new(port),
            domain,
        }
    }

    /// Experimental relaxed clock. Use a separate domain. Observations across
    /// unrelated payers can regress by 99 ms. Ambiguous deadlines are unavailable.
    pub fn local_checkpointed(port: u16, domain: String) -> Self {
        let mut store = Self::local(port, domain);
        store.emulator.step = 100;
        store
    }

    pub async fn issue(&self, nonce: u128) -> Result<ReservationId, Error> {
        self.emulator
            .run(&self.domain, |tx| {
                Box::pin(async move {
                    Ok(ReservationId {
                        issued_ms: tx.now,
                        nonce,
                    })
                })
            })
            .await
    }

    // Only the conformance adapter moves the persisted clock into the future.
    pub async fn advance_floor(&self, ms: u64) -> Result<(), Error> {
        self.emulator
            .run(&self.domain, |tx| {
                Box::pin(async move {
                    tx.now = tx.now.max(ms);
                    Ok(())
                })
            })
            .await
    }

    async fn apply<K: SpannerKey>(
        &self,
        req: &Request<K>,
        action: Action,
    ) -> Result<Status, ReserveError<K>> {
        req.validate()?;
        if !req.configs.is_empty() {
            return Err(Error::InvalidBucket.into());
        }
        let terms = terms(req.amounts.iter().map(|(k, &v)| (k, v)))?;
        let ttl = req.ttl.as_millis() as u64;
        let issued = req.id.issued_ms;
        let id = format!("{:032x}:{issued}", req.id.nonce);
        let first_cutoff = issued.saturating_add(REPLAY_WINDOW.as_millis() as u64);
        let (terms, id, action) = (&terms, &id, &action);
        self.emulator
            .run(&self.domain, |tx| {
                Box::pin(async move {
                    tx.observe(terms.iter().map(|t| t.name.as_str())).await?;
                    let now = tx.now;
                    let upper = tx.upper();
                    let mut balances = Balances::new();
                    if let Some(mut r) = tx.read::<Receipt>("Receipts", id).await? {
                        if now >= r.cutoff {
                            return Ok(Err(Error::OutsideWindow.into()));
                        }
                        if upper >= r.cutoff {
                            return Ok(Err(Error::Unavailable.into()));
                        }
                        if r.ttl != ttl || r.terms != *terms {
                            return Ok(Err(Error::Conflict.into()));
                        }
                        if let Phase::Settled { actual, usage } = &r.phase {
                            if let Action::Settle {
                                actual: a,
                                usage: u,
                            } = action
                                && (a != actual || u.as_ref() != Some(usage))
                            {
                                return Ok(Err(Error::Conflict.into()));
                            }
                            return Ok(Ok(Status::Closed(Outcome::Settled)));
                        }
                        if now >= r.deadline || matches!(r.phase, Phase::Expired) {
                            return Ok(Ok(Status::Closed(Outcome::Expired)));
                        }
                        if upper >= r.deadline {
                            return Ok(Err(Error::Unavailable.into()));
                        }
                        match action {
                            Action::Reserve => {}
                            Action::Renew(target) => {
                                r.deadline = r.deadline.max(r.admitted + target);
                                r.cutoff = r.cutoff.max(r.deadline);
                                tx.receipt(id, &r)?;
                            }
                            Action::Settle { actual, usage } => {
                                let Some(usage) = usage else {
                                    return Ok(Err(Error::InvalidUsage.into()));
                                };
                                tx.load(&mut balances, terms).await?;
                                if let Err(e) = release(&mut balances, terms, Some(usage)) {
                                    return Ok(Err(e.into()));
                                }
                                tx.save(balances)?;
                                r.phase = Phase::Settled {
                                    actual: *actual,
                                    usage: usage.clone(),
                                };
                                tx.receipt(id, &r)?;
                                return Ok(Ok(Status::Closed(Outcome::Settled)));
                            }
                        }
                        return Ok(Ok(Status::Open {
                            remaining: Duration::from_millis(r.deadline - upper),
                        }));
                    }
                    if issued > upper || now >= first_cutoff {
                        return Ok(Err(Error::OutsideWindow.into()));
                    }
                    if issued > now || upper >= first_cutoff {
                        return Ok(Err(Error::Unavailable.into()));
                    }
                    if !matches!(action, Action::Reserve) {
                        return Ok(Err(Error::Unknown.into()));
                    }
                    let deadline = now + ttl;
                    if upper >= deadline {
                        return Ok(Err(Error::Unavailable.into()));
                    }
                    tx.load(&mut balances, terms).await?;
                    if let Some((i, recovery)) = shortage(terms, &balances) {
                        let payer = req.amounts.keys().nth(i).ok_or(Error::Internal)?.clone();
                        return Ok(Err(ReserveError::Denied { payer, recovery }));
                    }
                    for t in terms {
                        balances.get_mut(&t.name).ok_or(Error::Internal)?.held += t.amount;
                    }
                    tx.save(balances)?;
                    tx.receipt(
                        id,
                        &Receipt {
                            terms: terms.clone(),
                            ttl,
                            admitted: now,
                            deadline,
                            cutoff: deadline.max(first_cutoff),
                            phase: Phase::Open,
                        },
                    )?;
                    Ok(Ok(Status::Open {
                        remaining: Duration::from_millis(deadline - upper),
                    }))
                })
            })
            .await?
    }

    async fn submit<K: SpannerKey>(
        &self,
        req: &Request<K>,
        usage: &BTreeMap<K, u64>,
        mode: Settlement,
    ) -> Result<Outcome, Error> {
        let action = Action::Settle {
            actual: mode == Settlement::Actual,
            usage: mode
                .valid(req, usage, LIMIT)
                .then(|| usage.values().copied().collect()),
        };
        match self
            .apply(req, action)
            .await
            .map_err(ReserveError::into_receipt_error)?
        {
            Status::Closed(result) => Ok(result),
            Status::Open { .. } => Err(Error::Backend),
        }
    }

    pub async fn sweep(&self, limit: NonZeroUsize) -> Result<usize, Error> {
        self.emulator
            .run(&self.domain, |tx| {
                Box::pin(async move {
                    let sql = format!(
                        "SELECT ReceiptId,Payload FROM Receipts
                     WHERE DomainId=@domain AND DueMs <= {}
                     ORDER BY DueMs,ReceiptId LIMIT {}",
                        tx.now,
                        limit.get().min(256)
                    );
                    let rows = tx.query(&sql).await?;
                    let mut due = Vec::new();
                    for row in &rows {
                        let id = row[0].as_str().ok_or(Error::Backend)?;
                        let r: Receipt =
                            serde_json::from_str(row[1].as_str().ok_or(Error::Backend)?)?;
                        due.push((id, r));
                    }
                    let names: Vec<_> = due
                        .iter()
                        .flat_map(|(_, r)| &r.terms)
                        .map(|t| t.name.as_str())
                        .collect();
                    tx.observe(names.into_iter()).await?;
                    let mut balances = Balances::new();
                    for (id, mut r) in due {
                        if matches!(r.phase, Phase::Open) {
                            tx.load(&mut balances, &r.terms).await?;
                            release(&mut balances, &r.terms, None)?;
                            r.phase = Phase::Expired;
                        }
                        if tx.checkpoint() >= r.cutoff {
                            tx.mutations.push(json!({"delete": {
                                "table": "Receipts", "keySet": {"keys": [[tx.domain, id]]}
                            }}));
                        } else {
                            tx.receipt(id, &r)?;
                        }
                    }
                    tx.save(balances)?;
                    Ok(rows.len())
                })
            })
            .await
    }
}

impl<K: SpannerKey> QuotaStore<K> for Store {
    async fn reserve(&self, req: &Request<K>) -> Result<Status, ReserveError<K>> {
        self.apply(req, Action::Reserve).await
    }
    async fn renew(&self, req: &Request<K>, target: Duration) -> Result<Status, Error> {
        validate_ttl(target)?;
        self.apply(req, Action::Renew(target.as_millis() as u64))
            .await
            .map_err(ReserveError::into_receipt_error)
    }
    async fn settle(&self, req: &Request<K>, usage: &BTreeMap<K, u64>) -> Result<Outcome, Error> {
        self.submit(req, usage, Settlement::Strict).await
    }
    async fn settle_actual(
        &self,
        req: &Request<K>,
        usage: &BTreeMap<K, u64>,
    ) -> Result<Outcome, Error> {
        self.submit(req, usage, Settlement::Actual).await
    }
    async fn sweep(&self, limit: NonZeroUsize) -> Result<usize, Error> {
        self.sweep(limit).await
    }
}

impl<K: SpannerKey> QuotaReporter<K> for Store {
    async fn report(&self, keys: &[K]) -> Result<QuotaReport<K>, Error> {
        let terms = &terms(keys.iter().map(|k| (k, 0)))?;
        self.emulator
            .run(&self.domain, |tx| {
                Box::pin(async move {
                    tx.observe(terms.iter().map(|t| t.name.as_str())).await?;
                    let mut balances = Balances::new();
                    tx.load(&mut balances, terms).await?;
                    let mut payers = BTreeMap::new();
                    for (key, t) in keys.iter().zip(terms) {
                        let b = &balances[&t.name];
                        payers.insert(
                            key.clone(),
                            PayerReport {
                                usage: Usage::Balance {
                                    capacity: b.capacity,
                                    spent: b.spent,
                                    held: b.held,
                                },
                                revision: None,
                                refill_per_sec: None,
                                reset_at_ms: None,
                                next_expiry_ms: None,
                            },
                        );
                    }
                    Ok(QuotaReport {
                        as_of_ms: tx.now,
                        payers,
                    })
                })
            })
            .await
    }
}
