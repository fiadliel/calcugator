//! Reproducible cross-store traces on an isolated logical clock.
use calcugator::{
    Bucket, BucketConfig, Charge, MemoryStore, Policy, Precision, QuotaReporter, QuotaStore,
    leases::{Request, ReservationId, Status},
    redis::{RedisKey, RedisStore},
};
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::{collections::BTreeMap, time::Duration};

const START: u64 = 4_102_444_800_000;
const STEPS: usize = 512;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Key {
    Credits,
    Tokens,
    Window,
    Rolling,
    Slots,
    Grant,
    LongGrant,
}
use Key::{Credits, Grant, LongGrant, Rolling, Slots, Tokens, Window};
const KEYS: [Key; 7] = [Credits, Tokens, Window, Rolling, Slots, Grant, LongGrant];

impl Bucket for Key {
    fn policy(&self) -> Policy {
        match self {
            Credits => Policy::Allowance { capacity: 14 },
            Tokens => Policy::TokenBucket {
                capacity: 11,
                refill_per_sec: 2,
            },
            Window => Policy::FixedWindow {
                capacity: 9,
                period_secs: 5.try_into().unwrap(),
                offset_secs: 1,
            },
            Rolling => Policy::SlidingWindow {
                capacity: 7,
                period_secs: 4.try_into().unwrap(),
                precision: Precision::Rotating {
                    slices: 8.try_into().unwrap(),
                },
            },
            Slots => Policy::Concurrent { capacity: 3 },
            Grant | LongGrant => Policy::Grant {
                capacity: 10,
                create_before_ms: if *self == Grant {
                    START + 10_000
                } else {
                    99_999_999_999_999
                },
            },
        }
    }
}

impl RedisKey for Key {
    fn redis_key(&self) -> String {
        format!("{self:?}")
    }
}

fn request(rng: &mut StdRng, now: u64, step: usize, plan: Option<BucketConfig>) -> Request<Key> {
    let mut amounts = BTreeMap::new();
    for _ in 0..rng.random_range(1..=4) {
        let key = KEYS[rng.random_range(0..KEYS.len())];
        let amount = if rng.random_ratio(1, 10) {
            key.policy().capacity() + 1
        } else {
            rng.random_range(0..=3)
        };
        amounts.insert(key, amount);
    }
    let mut configs = BTreeMap::new();
    if let Some(plan) = plan
        && amounts.contains_key(&Tokens)
        && rng.random_ratio(4, 5)
    {
        configs.insert(Tokens, plan);
    }
    let ttl = [1, 500, 1000, 5000, 65_000];
    Request {
        id: ReservationId {
            issued_ms: now,
            nonce: step as u128,
        },
        ttl: Duration::from_millis(ttl[rng.random_range(0..ttl.len())]),
        amounts,
        configs,
    }
}

// Stores schedule different internal cleanup entries. Compare balances
// only after draining both queues to the same clock boundary.
async fn drain(memory: &MemoryStore<Key>, redis: &RedisStore) {
    let limit = 64.try_into().unwrap();
    for _ in 0..STEPS {
        let a = memory.sweep_now(limit).unwrap();
        let b = redis.sweep(limit).await.unwrap();
        assert!(a <= limit.get() && b <= limit.get());
        if a == 0 && b == 0 {
            return;
        }
    }
    panic!("sweeper stalled");
}

async fn revisit(
    memory: &MemoryStore<Key>,
    redis: &RedisStore,
    history: &[Request<Key>],
    rng: &mut StdRng,
    op: u8,
    context: &str,
) {
    let first = history.len().saturating_sub(8);
    let mut req = history[rng.random_range(first..history.len())].clone();
    if op < 49 {
        if op < 43 {
            req.ttl += Duration::from_millis(1);
        }
        assert_eq!(
            memory.reserve(&req).await,
            redis.reserve(&req).await,
            "{context} replay {req:?}"
        );
    } else {
        let mut used = req.amounts.clone();
        for value in used.values_mut() {
            *value = rng.random_range(0..=*value);
        }
        if op < 52 {
            used.pop_first();
        } else if op >= 61 {
            for (key, units) in &mut used {
                if *key != Slots && req.amounts[key] > 0 {
                    *units += 3;
                }
            }
            assert_eq!(
                memory.settle_actual(&req, &used).await,
                redis.settle_actual(&req, &used).await,
                "{context} settle_actual {req:?} {used:?}"
            );
            return;
        }
        assert_eq!(
            memory.settle(&req, &used).await,
            redis.settle(&req, &used).await,
            "{context} settle {req:?} {used:?}"
        );
    }
}

async fn run(seed: u64) {
    let (redis, mut conn, ns) = super::isolated_store().await;
    let memory = MemoryStore::default();
    let mut rng = StdRng::seed_from_u64(seed);
    let mut now = 0;
    let mut advance = async |delta: u64| {
        now += delta;
        redis::cmd("SET")
            .arg(format!("calcugator:{{{ns}}}:v1:clock"))
            .arg(now)
            .query_async::<()>(&mut conn)
            .await
            .unwrap();
        memory.advance(Duration::from_millis(delta)).unwrap();
        now
    };
    let mut clock = advance(START).await;
    for key in [Grant, LongGrant] {
        memory.create_grant(key).unwrap();
        redis.create_grant(key).await.unwrap();
    }
    let mut history: Vec<Request<Key>> = Vec::new();
    let mut plan = None;
    for step in 0..STEPS {
        let op = rng.random_range(0..100);
        let context = format!("seed {seed} step {step} clock {clock} op {op}");
        match op {
            0..=39 => {
                let req = request(&mut rng, clock, step, plan);
                let result = memory.reserve(&req).await;
                let other = redis.reserve(&req).await;
                assert_eq!(result, other, "{context} {req:?}");
                if matches!(result, Ok(Status::Open { .. })) {
                    history.push(req);
                }
            }
            40..=68 if !history.is_empty() => {
                revisit(&memory, &redis, &history, &mut rng, op, &context).await;
            }
            69..=79 => {
                let deltas = [1, 499, 500, 999, 1000, 5000, 60_000];
                clock = advance(deltas[rng.random_range(0..deltas.len())]).await;
            }
            80..=86 => drain(&memory, &redis).await,
            87..=94 => {
                let next = BucketConfig {
                    revision: u64::MAX - rng.random_range(0..=32),
                    policy: Policy::TokenBucket {
                        capacity: rng.random_range(1..=14),
                        refill_per_sec: rng.random_range(0..=4),
                    },
                    charge: Charge::Meter(0),
                };
                let result = memory.publish(Tokens, next);
                assert_eq!(
                    result,
                    redis.publish(Tokens, next).await,
                    "{context} {next:?}"
                );
                if result.is_ok() {
                    plan = Some(next);
                }
            }
            95 => assert_eq!(
                memory.close_allowance(Grant),
                redis.close_allowance(Grant).await,
                "{context}"
            ),
            96..=97 => assert_eq!(
                memory.retire_allowance(&Grant),
                redis.retire_allowance(&Grant).await,
                "{context}"
            ),
            _ => assert_eq!(
                memory.create_grant(Grant),
                redis.create_grant(Grant).await,
                "{context}"
            ),
        }
        assert_eq!(
            memory.report(&KEYS).await.unwrap(),
            redis.report(&KEYS).await.unwrap(),
            "{context}"
        );
    }
    advance(66_000).await;
    drain(&memory, &redis).await;
    assert_eq!(
        memory.report(&KEYS).await.unwrap(),
        redis.report(&KEYS).await.unwrap(),
        "seed {seed} final"
    );
}

#[tokio::test]
#[ignore = "requires disposable CALCUGATOR_TEST_REDIS_URL"]
async fn seeded_operations_match() {
    if let Ok(seed) = std::env::var("CALCUGATOR_TEST_SEED") {
        run(seed.parse().expect("expected a decimal u64 seed")).await;
    } else {
        for seed in [0, 1, 42, u64::MAX] {
            run(seed).await;
        }
    }
}
