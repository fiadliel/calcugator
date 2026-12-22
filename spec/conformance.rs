// Shared test runner. Include in a test crate with serde, serde_json and Tokio.
use calcugator::{
    Availability, Bucket, BucketConfig, Charge, Error, GrantSettlement, MemoryStore, Policy,
    Precision, QuotaAdmin, QuotaReport, QuotaReporter, QuotaStore, Recovery, ReserveError, Usage,
    leases::{Outcome, Request, ReservationId, Status},
    telemetry::Event,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    num::NonZeroU32,
    sync::{Arc, Barrier},
    time::Duration,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Suite {
    contract: String,
    epoch_ms: u64,
    scenarios: Vec<Scenario>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Scenario {
    name: String,
    telemetry: Option<BTreeMap<String, usize>>,
    payers: BTreeMap<String, Rule>,
    #[serde(default)]
    plans: BTreeMap<String, Plan>,
    requests: BTreeMap<String, Terms>,
    steps: Vec<(Operation, Value)>,
}

#[derive(Clone, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Rule {
    Allowance(u64),
    Concurrent(u64),
    Grant {
        capacity: u64,
        create_before_ms: u64,
    },
    Token {
        capacity: u64,
        refill_per_sec: u64,
    },
    Window {
        capacity: u64,
        period_secs: NonZeroU32,
        offset_secs: u32,
    },
    Sliding {
        capacity: u64,
        period_secs: NonZeroU32,
        slices: NonZeroU32,
    },
}

impl Rule {
    fn policy(&self) -> Policy {
        match *self {
            Self::Allowance(capacity) => Policy::Allowance { capacity },
            Self::Concurrent(capacity) => Policy::Concurrent { capacity },
            Self::Grant {
                capacity,
                create_before_ms,
            } => Policy::Grant {
                capacity,
                create_before_ms,
            },
            Self::Token {
                capacity,
                refill_per_sec,
            } => Policy::TokenBucket {
                capacity,
                refill_per_sec,
            },
            Self::Window {
                capacity,
                period_secs,
                offset_secs,
            } => Policy::FixedWindow {
                capacity,
                period_secs,
                offset_secs,
            },
            Self::Sliding {
                capacity,
                period_secs,
                slices,
            } => Policy::SlidingWindow {
                capacity,
                period_secs,
                precision: Precision::Rotating { slices },
            },
        }
    }
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct Key(String, Rule);

impl Bucket for Key {
    fn policy(&self) -> Policy {
        self.1.policy()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    revision: u64,
    policy: Rule,
}

impl Plan {
    fn config(&self) -> BucketConfig {
        BucketConfig {
            revision: self.revision,
            policy: self.policy.policy(),
            charge: Charge::Meter(0),
        }
    }
}

type Amounts = BTreeMap<String, u64>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Terms {
    nonce: u64,
    #[serde(default)]
    issued_ms: u64,
    ttl_ms: u64,
    amounts: Amounts,
    #[serde(default)]
    plans: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Operation {
    Advance(u64),
    Reserve(String),
    Renew(String, u64),
    Race(String, String),
    Settle(String, Amounts),
    SettleActual(String, Amounts),
    Sweep(u16),
    Usage(String),
    Report(Vec<String>),
    Publish(String, String),
    Create(String),
    Close(String),
    Finalize(String),
    Retire(String),
}

impl Scenario {
    #[allow(dead_code)]
    fn static_balances(&self) -> bool {
        self.plans.is_empty()
            && self
                .payers
                .values()
                .all(|rule| matches!(rule, Rule::Allowance(_) | Rule::Concurrent(_)))
    }

    fn key(&self, name: &str) -> Key {
        Key(name.into(), self.payers[name].clone())
    }

    fn amounts(&self, amounts: &Amounts) -> BTreeMap<Key, u64> {
        amounts.iter().map(|(key, &n)| (self.key(key), n)).collect()
    }

    fn request(&self, name: &str, epoch: u64) -> Request<Key> {
        let terms = &self.requests[name];
        Request {
            id: ReservationId {
                issued_ms: epoch + terms.issued_ms,
                nonce: terms.nonce.into(),
            },
            ttl: Duration::from_millis(terms.ttl_ms),
            amounts: self.amounts(&terms.amounts),
            configs: terms
                .plans
                .iter()
                .map(|(key, plan)| (self.key(key), self.plans[plan].config()))
                .collect(),
        }
    }
}

fn terminal(outcome: Outcome) -> Value {
    match outcome {
        Outcome::Settled => json!("settled"),
        Outcome::Expired => json!("expired"),
    }
}

fn failure(error: Error) -> Value {
    json!(match error {
        Error::BalanceOverflow => "balance_overflow",
        Error::AllowanceClosed => "allowance_closed",
        Error::Conflict => "conflict",
        Error::Unknown => "unknown",
        Error::OutsideWindow => "outside_window",
        Error::InvalidDuration => "invalid_duration",
        Error::InvalidBucket => "invalid_bucket",
        Error::InvalidUsage => "invalid_usage",
        Error::RevisionConflict => "revision_conflict",
        other => panic!("unexpected store failure: {other}"),
    })
}

fn admission(result: Result<Status, ReserveError<Key>>) -> Value {
    match result {
        Ok(Status::Open { remaining }) => json!({"open_ms":remaining.as_millis()}),
        Ok(Status::Closed(outcome)) => terminal(outcome),
        Err(ReserveError::Failed(error)) => failure(error),
        Err(ReserveError::Denied { payer, recovery }) => {
            let code = match recovery {
                Recovery::WaitForCapacity => "wait_for_capacity",
                Recovery::RequestQuota => "request_quota",
                Recovery::ReduceRequest => "reduce_request",
                Recovery::AllowanceClosed => "allowance_closed",
                Recovery::RefreshPlan => "refresh_plan",
                Recovery::RetryAfter { seconds } => {
                    return json!({"denied":"retry_after","payer":payer.0,"seconds":seconds});
                }
                other => panic!("unexpected recovery: {other:?}"),
            };
            json!({"denied":code,"payer":payer.0})
        }
    }
}

fn snapshot(usage: Usage) -> Value {
    let free = usage.available();
    match usage {
        Usage::Blocked => json!("blocked"),
        Usage::Balance {
            capacity,
            spent,
            held,
        } => json!({"capacity":capacity,"spent":spent,"held":held,"free":free}),
    }
}

fn report_json(report: QuotaReport<Key>) -> Value {
    let mut payers = serde_json::Map::new();
    for (key, row) in report.payers {
        let state = match row.availability() {
            Availability::Available => "available",
            Availability::Temporary => "temporary",
            Availability::Exhausted => "exhausted",
            Availability::Closed => "closed",
        };
        let mut fields = match row.usage {
            Usage::Blocked => json!({"free": 0}),
            usage @ Usage::Balance { .. } => snapshot(usage),
        };
        fields["state"] = json!(state);
        for (name, value) in [
            ("revision", row.revision),
            ("refill_per_sec", row.refill_per_sec),
            ("reset_at_ms", row.reset_at_ms),
            ("next_expiry_ms", row.next_expiry_ms),
        ] {
            if let Some(value) = value {
                fields[name] = json!(value);
            }
        }
        payers.insert(key.0, fields);
    }
    json!({"as_of_ms":report.as_of_ms, "payers":payers})
}

trait Fixture {
    type Store: QuotaStore<Key> + QuotaReporter<Key> + 'static;
    fn store(&self) -> &Arc<Self::Store>;
    async fn advance(&mut self, ms: u64);
    async fn usage(&self, key: &Key) -> Usage;
    async fn admin(&self, scenario: &Scenario, op: &Operation) -> Value;
}

impl Fixture for Arc<MemoryStore<Key>> {
    type Store = MemoryStore<Key>;
    async fn admin(&self, scenario: &Scenario, op: &Operation) -> Value {
        scenario.admin(self.as_ref(), op).await
    }
    fn store(&self) -> &Self {
        self
    }
    async fn advance(&mut self, ms: u64) {
        MemoryStore::advance(self, Duration::from_millis(ms)).unwrap();
    }
    fn usage(&self, key: &Key) -> impl Future<Output = Usage> {
        std::future::ready(MemoryStore::usage(self, key).unwrap())
    }
}

// Release both callers together, including on the single-threaded test runtime.
async fn race<S: QuotaStore<Key> + 'static>(
    store: &Arc<S>,
    a: Request<Key>,
    b: Request<Key>,
) -> Value {
    let gate = Arc::new(Barrier::new(2));
    let start = |request| {
        let gate = gate.clone();
        let store = store.clone();
        tokio::task::spawn_blocking(move || {
            gate.wait();
            tokio::runtime::Handle::current()
                .block_on(async { admission(store.reserve(&request).await) })
        })
    };
    let (a, b) = tokio::join!(start(a), start(b));
    let mut replies = [a.unwrap(), b.unwrap()];
    replies.sort_by_key(|r| r.get("open_ms").is_none());
    json!(replies)
}

impl Scenario {
    async fn admin(&self, store: &impl QuotaAdmin<Key>, op: &Operation) -> Value {
        match op {
            Operation::Publish(key, plan) => store
                .publish(self.key(key), self.plans[plan].config())
                .await
                .map_or_else(failure, |()| json!("published")),
            Operation::Create(key) => store
                .create_grant(self.key(key))
                .await
                .map_or_else(failure, |()| json!("active")),
            Operation::Close(key) => store
                .close_allowance(self.key(key))
                .await
                .map_or_else(failure, |()| json!("closed")),
            Operation::Finalize(key) => {
                store
                    .finalize_grant(&self.key(key))
                    .await
                    .map_or_else(failure, |result| match result {
                        GrantSettlement::Draining { spent, held } => {
                            json!({"state":"draining","spent":spent,"held":held})
                        }
                        GrantSettlement::Final { spent } => {
                            json!({"state":"final","spent":spent})
                        }
                    })
            }
            Operation::Retire(key) => {
                store
                    .retire_allowance(&self.key(key))
                    .await
                    .map_or_else(failure, |done| {
                        if done {
                            json!("retired")
                        } else {
                            json!("pending")
                        }
                    })
            }
            _ => unreachable!(),
        }
    }

    async fn run(
        &self,
        mut fixture: impl Fixture,
        epoch: u64,
        events: Option<std::sync::mpsc::Receiver<Event>>,
    ) {
        fixture.advance(epoch).await;
        assert!(!self.steps.is_empty());
        for (i, (op, expected)) in self.steps.iter().enumerate() {
            let store = fixture.store();
            let request = |name: &str| self.request(name, epoch);
            let actual = match op {
                Operation::Advance(ms) => {
                    fixture.advance(*ms).await;
                    json!("advanced")
                }
                Operation::Reserve(name) => admission(store.reserve(&request(name)).await),
                Operation::Renew(name, ms) => admission(
                    store
                        .renew(&request(name), Duration::from_millis(*ms))
                        .await
                        .map_err(Into::into),
                ),
                Operation::Race(a, b) => race(store, request(a), request(b)).await,
                Operation::Settle(name, amounts) => store
                    .settle(&request(name), &self.amounts(amounts))
                    .await
                    .map_or_else(failure, terminal),
                Operation::SettleActual(name, amounts) => store
                    .settle_actual(&request(name), &self.amounts(amounts))
                    .await
                    .map_or_else(failure, terminal),
                Operation::Report(names) => {
                    let keys: Vec<_> = names.iter().map(|name| self.key(name)).collect();
                    store.report(&keys).await.map_or_else(failure, report_json)
                }
                Operation::Usage(name) => snapshot(fixture.usage(&self.key(name)).await),
                Operation::Sweep(limit) => {
                    let count = store
                        .sweep(usize::from(*limit).try_into().unwrap())
                        .await
                        .unwrap();
                    assert!(count <= usize::from(*limit));
                    json!("swept")
                }
                other => fixture.admin(self, other).await,
            };
            assert_eq!(&actual, expected, "{} step {} {op:?}", self.name, i + 1);
        }
        if let (Some(expected), Some(events)) = (&self.telemetry, events) {
            let mut totals = BTreeMap::new();
            for event in events.try_iter() {
                let key = match event.name {
                    "attempt"
                        if matches!(event.operation, "reserve" | "renew" | "settle" | "sweep") =>
                    {
                        assert!(event.elapsed.is_some());
                        format!("attempt.{}", event.operation)
                    }
                    "attempt" => continue,
                    "denied" => {
                        format!("denied.{}.{}", event.reason.unwrap(), event.policy.unwrap())
                    }
                    other => other.to_owned(),
                };
                *totals.entry(key).or_insert(0) += event.count;
            }
            assert_eq!(&totals, expected, "{} telemetry", self.name);
        }
    }
}

fn suite() -> Suite {
    let mut suite: Suite = serde_json::from_str(include_str!("conformance.json")).unwrap();
    assert_eq!(suite.contract, "1.0");
    assert!(!suite.scenarios.is_empty());
    for extension in [
        include_str!("grant-finalization.json"),
        include_str!("lease-renewal.json"),
        include_str!("overage.json"),
    ] {
        let cases: Vec<Scenario> = serde_json::from_str(extension).unwrap();
        assert!(!cases.is_empty());
        suite.scenarios.extend(cases);
    }
    suite
}
