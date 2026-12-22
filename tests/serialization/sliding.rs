//! Compare the production adaptive layout with four fixed alternatives.
use super::{BASE, BATCH, Codec, Probe, Reply, Row, Storage, cmd, payer};
use calcugator::{
    Bucket, MemoryStore, Policy, Precision, QuotaReporter, QuotaStore, Recovery,
    leases::{Request, ReservationId, Status},
};
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::{collections::BTreeMap, time::Duration};

const LAYOUTS: [Storage; 5] = [
    Storage::Json,
    Storage::Buckets,
    Storage::Relative,
    Storage::Ring,
    Storage::Adaptive,
];
const SIZES: [u64; 4] = [8, 32, 128, 256];

pub(super) fn layout(mut lua: String, storage: Storage) -> String {
    match storage {
        Storage::Adaptive => return lua,
        Storage::Relative => {
            let start = lua.find("-- Sliding storage.").unwrap();
            let end = lua.find("local function balance(p)").unwrap();
            lua.replace_range(start..end, include_str!("relative.lua"));
            return lua;
        }
        Storage::Sparse | Storage::Ring => {
            let start = lua.find("    -- Hysteresis").unwrap();
            let end = lua
                .find("    if b.cells then return cmsgpack.pack(b)")
                .unwrap();
            let force = match storage {
                Storage::Sparse => "    if b.cells then toSparse(b) end\n",
                _ => "    if not b.cells then toRing(b) end\n",
            };
            lua.replace_range(start..end, force);
            return lua;
        }
        _ => {}
    }
    // Use the original sliding functions for the two absolute baselines.
    let start = lua.find("-- Sliding storage.").unwrap();
    let end = lua.find("local function balance(p)").unwrap();
    lua.replace_range(start..end, include_str!("absolute.lua"));
    for (old, new) in [
        (
            "cleanup,lastAt(b),idle",
            "cleanup,b.slices[#b.slices][1],idle",
        ),
        (
            "local first = b.kind == 'sliding' and firstAt(b) or 0",
            "local first = b.slices and b.slices[1]",
        ),
        (
            "b.reset*1000 or 0, first}",
            "b.reset*1000 or 0, first and first[1] or 0}",
        ),
        ("b = decodeBucket(raw)", "b = cjson.decode(raw)"),
        ("decodeBucket(raw).held", "cjson.decode(raw).held"),
        ("name,encodeBucket(b)", "name,cjson.encode(b)"),
    ] {
        assert_eq!(lua.matches(old).count(), 1);
        lua = lua.replace(old, new);
    }
    lua
}

fn clear(p: &mut Probe) {
    cmd("DEL").arg(&p.keys).query::<u64>(&mut p.conn).unwrap();
}

fn seed(p: &mut Probe, slices: u64, dense: bool) -> (Row, u64, Vec<u8>) {
    p.reset();
    let row = payer(0, "sliding", slices * 2, slices);
    let mut spent = 0;
    for i in 0..slices {
        if dense || i == 0 || i == slices - 1 {
            p.clock(BASE + 2000 * i);
            let one = std::slice::from_ref(&row);
            assert_eq!(p.lease("reserve", i, one, &[]).0, "open");
            assert_eq!(p.lease("settle", i, one, b"[7]").0, "settled");
            spent += 7;
        }
    }
    p.usage(&row, spent, 0);
    let raw = cmd("HGET")
        .arg(&p.keys[0])
        .arg(&row.0)
        .query(&mut p.conn)
        .unwrap();
    (row, spent, raw)
}

// Replay identical starting balances on independent keys. Cloning the
// settled history and its cleanup score is outside the measurement.
fn copies(p: &mut Probe, row: &Row, raw: &[u8], base: u64, n: u64, last: u64) -> Vec<[Row; 1]> {
    let mut pipe = redis::pipe();
    let rows: Vec<_> = (base + 1..=base + n)
        .map(|id| {
            let copy = payer(usize::try_from(id).unwrap(), "sliding", row.5, row.6);
            pipe.cmd("HSET")
                .arg(&p.keys[0])
                .arg(&copy.0)
                .arg(raw)
                .ignore()
                .cmd("ZADD")
                .arg(&p.keys[4])
                .arg(last + row.5 * 1000)
                .arg(format!("b:{}", copy.0))
                .ignore();
            [copy]
        })
        .collect();
    pipe.query::<()>(&mut p.conn).unwrap();
    rows
}

fn workload(p: &mut Probe, slices: u64, dense: bool, n: u64) {
    let (row, spent, raw) = seed(p, slices, dense);
    let density = if dense { "dense" } else { "sparse" };
    let label = |op: &str| format!("{op}-{density}-{slices}");
    let rows = std::slice::from_ref(&row);
    p.measure(&label("reserve"), n, |p, i| {
        assert_eq!(p.lease("reserve", slices + i, rows, &[]).0, "open");
    });
    p.usage(&row, spent, n * 10);
    p.measure(&label("settle"), n, |p, i| {
        assert_eq!(p.lease("settle", slices + i, rows, b"[7]").0, "settled");
    });
    p.usage(&row, spent + n * 7, 0);

    // Advance one slice, then far past the last live counter.
    for (op, at, expected, base) in [
        ("rotate", BASE + slices * 2000, spent - 7, 0),
        ("idle", BASE + slices * 20_000, 0, n),
    ] {
        let keys = copies(p, &row, &raw, base, n, BASE + (slices - 1) * 2000);
        p.clock(at);
        p.measure(&label(op), n, |p, i| {
            let key = &keys[usize::try_from(i).unwrap()];
            assert_eq!(p.lease("reserve", i, key, &[]).0, "open");
        });
        p.usage(&keys[0][0], expected, 10);
    }

    // Give each timed batch exactly 16 expired leases. All were opened
    // in the last populated slice, which stays live for at least 16 s.
    let (row, _, _) = seed(p, slices, dense);
    for i in 0..n {
        assert_eq!(
            p.lease("reserve", slices + i, std::slice::from_ref(&row), &[])
                .0,
            "open"
        );
    }
    p.clock(p.now + 10_000);
    p.measure(&label("sweep16"), n / BATCH, |p, _| {
        assert_eq!(
            p.call::<Reply>("sweep", "16", &[], &[]),
            ("swept".into(), 16, 0)
        );
    });
    p.usage(&row, 10 * n + if dense { 7 * (slices - 5) } else { 7 }, 0);
    if p.round > 0 {
        println!(
            "balance,{},{:?},{density},{slices},{}",
            p.round,
            p.storage,
            raw.len()
        );
    }
}

#[test]
#[ignore = "release sliding layout benchmark on an isolated Redis 8 instance"]
fn layouts() {
    let client = redis::Client::open(std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap()).unwrap();
    super::header();
    for round in 0..=LAYOUTS.len() {
        for offset in 0..LAYOUTS.len() {
            let storage = LAYOUTS[(round + offset) % LAYOUTS.len()];
            let mut probe =
                Probe::new(&client, Codec::Json, storage, u64::try_from(round).unwrap());
            for slices in SIZES {
                for dense in [false, true] {
                    workload(&mut probe, slices, dense, if round == 0 { 32 } else { 512 });
                }
            }
            clear(&mut probe);
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct Key(u64);
impl Bucket for Key {
    fn policy(&self) -> Policy {
        Policy::SlidingWindow {
            capacity: self.0 + 2,
            period_secs: u32::try_from(self.0 / 8).unwrap().try_into().unwrap(),
            precision: Precision::Rotating {
                slices: u32::try_from(self.0).unwrap().try_into().unwrap(),
            },
        }
    }
}

async fn check_report(memory: &MemoryStore<Key>, p: &mut Probe, key: Key, context: &str) {
    type Balance = (String, u64, u64, u64, String, i64, u64, u64);
    let sample = memory.report(&[key]).await.unwrap().payers[&key];
    let calcugator::Usage::Balance {
        capacity,
        spent,
        held,
    } = sample.usage
    else {
        panic!("blocked")
    };
    let mut row = payer(0, "sliding", key.0 / 8, key.0);
    row.1 = capacity;
    row.3 = 0;
    let (code, at, balances): (String, u64, Vec<Balance>) =
        p.call("report", "", &Codec::Json.encode(&[row]), &[]);
    assert_eq!(code, "report");
    assert_eq!(at, p.now);
    assert_eq!(
        balances,
        [(
            "balance".into(),
            capacity,
            spent,
            held,
            String::new(),
            -1,
            0,
            sample.next_expiry_ms.unwrap_or_default()
        )],
        "{context}"
    );
}

pub(super) async fn trace(p: &mut Probe, slices: u64, seed: u64) {
    use calcugator::{Error, leases::Outcome};
    p.reset();
    let memory = MemoryStore::default();
    memory.advance(Duration::from_millis(BASE)).unwrap();
    let key = Key(slices);
    let mut rng = StdRng::seed_from_u64(seed);
    let mut pending: Vec<Request<Key>> = Vec::new();
    let mut row = payer(0, "sliding", slices / 8, slices);
    row.1 = key.policy().capacity();
    for step in 0..slices + 513 {
        let context = format!("{:?} slices={slices} seed={seed} step={step}", p.storage);
        // Keep all slices+1 live at once, then drive wraparound, holes,
        // retries after a shortage, partial refunds, overage and long gaps.
        let delta = match step {
            0 => 0,
            1 => 1,
            i if i <= slices => 125,
            _ => [0, 1, 124, 125, 126, 250, 0, 0, 1, 124][rng.random_range(0..10)],
        };
        let delta = if step > slices && step % 137 == 0 {
            slices * 500 + 10000
        } else {
            delta
        };
        memory.advance(Duration::from_millis(delta)).unwrap();
        p.clock(p.now + delta);
        let choice = if step <= slices {
            0
        } else {
            rng.random_range(0..100)
        };
        if choice < 55 || pending.is_empty() {
            let amount = if step <= slices {
                1
            } else {
                rng.random_range(1..=slices / 2)
            };
            row.3 = amount;
            let req = Request {
                id: ReservationId {
                    issued_ms: p.now,
                    nonce: u128::from(step),
                },
                ttl: Duration::from_secs(10),
                amounts: BTreeMap::from([(key, amount)]),
                configs: BTreeMap::new(),
            };
            let expected = match memory.reserve(&req).await {
                Ok(Status::Open { .. }) => {
                    pending.push(req);
                    ("open".into(), 10000, 0)
                }
                Err(e) if let Some(Recovery::RetryAfter { seconds }) = e.recovery() => {
                    ("quota".into(), seconds, 1)
                }
                other => panic!("{context} {other:?}"),
            };
            assert_eq!(
                p.lease("reserve", step, std::slice::from_ref(&row), &[]),
                expected,
                "{context}"
            );
        } else if choice < 91 {
            let req = pending.swap_remove(rng.random_range(0..pending.len()));
            row.3 = req.amounts[&key];
            let used = rng.random_range(0..=row.3 + 2);
            let expected = match memory
                .settle_actual(&req, &BTreeMap::from([(key, used)]))
                .await
            {
                Ok(Outcome::Settled) => "settled",
                Ok(Outcome::Expired) => "expired",
                Err(Error::OutsideWindow) => "stale",
                other => panic!("{context} {other:?}"),
            };
            let id = format!("{:020}:{:039}", req.id.issued_ms, req.id.nonce);
            let payload = Codec::Json.encode(&[&row]);
            let result: Reply = p.call_issued(
                "settle_actual",
                &id,
                &payload,
                &Codec::Json.encode(&[used]),
                req.id.issued_ms,
            );
            assert_eq!(result.0, expected, "{context}");
        } else {
            while memory.sweep_now(256.try_into().unwrap()).unwrap() > 0 {}
            while p.call::<Reply>("sweep", "256", &[], &[]).1 > 0 {}
        }
        check_report(&memory, p, key, &context).await;
    }
}

#[tokio::test]
#[ignore = "compare experimental Redis layouts with memory"]
async fn equivalent() {
    let client = redis::Client::open(std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap()).unwrap();
    for storage in LAYOUTS {
        let mut p = Probe::new(&client, Codec::Json, storage, 0);
        for size in SIZES {
            for seed in [17, 901] {
                trace(&mut p, size, seed).await;
            }
        }
        clear(&mut p);
    }
}

fn raw_balance(p: &mut Probe, row: &Row) -> Vec<u8> {
    cmd("HGET")
        .arg(&p.keys[0])
        .arg(&row.0)
        .query(&mut p.conn)
        .unwrap()
}

#[test]
#[ignore = "exercise Redis layout changes with live holds"]
fn density_changes() {
    let client = redis::Client::open(std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap()).unwrap();
    let mut p = Probe::new(&client, Codec::Json, Storage::Adaptive, 0);
    p.reset();
    let row = payer(0, "sliding", 48, 24);
    let one = std::slice::from_ref(&row);
    for i in 0..3 {
        p.clock(BASE + 2000 * i);
        assert_eq!(p.lease("reserve", i, one, &[]).0, "open");
        if i < 2 {
            assert_eq!(p.lease("settle", i, one, b"[7]").0, "settled");
        }
    }
    assert_eq!(raw_balance(&mut p, &row)[0], b'{');
    p.usage(&row, 14, 10);

    // The fourth occupied slice promotes the bucket with a hold still open.
    p.clock(BASE + 6000);
    assert_eq!(p.lease("reserve", 3, one, &[]).0, "open");
    let dense = raw_balance(&mut p, &row);
    let _: serde_json::Value = rmp_serde::from_slice(&dense).unwrap();
    p.usage(&row, 14, 20);
    assert_eq!(p.lease("reserve", 3, one, &[]).0, "open");
    assert_eq!(raw_balance(&mut p, &row), dense);
    let issued = BASE + 4000;
    let id = format!("{issued:020}:{:039}", 2);
    let payload = p.wire.encode(&one);
    for _ in 0..2 {
        let reply: Reply = p.call_issued("settle", &id, &payload, b"[3]", issued);
        assert_eq!(reply.0, "settled");
    }
    p.usage(&row, 17, 10);

    // Two slices remain when the sweep charges the expired hold.
    p.clock(BASE + 50_000);
    assert_eq!(p.call::<Reply>("sweep", "16", &[], &[]).0, "swept");
    p.usage(&row, 13, 0);
    assert_eq!(raw_balance(&mut p, &row)[0], b'{');
    p.clock(BASE + 54_000);
    p.usage(&row, 0, 0);
    clear(&mut p);
}

// Twenty-second slices keep all counters live during a ten-second lease.
// Spread occupied slices across the period to include holes during conversion.
fn occupancy(p: &mut Probe, slices: u64, count: u64, n: u64) {
    p.reset();
    let row = payer(0, "sliding", slices * 20, slices);
    let one = std::slice::from_ref(&row);
    let label = |op: &str| format!("{op}-{count}-{slices}");
    for i in 0..count {
        let index = i * (slices - 1) / (count - 1).max(1);
        p.clock(BASE + index * 20_000);
        assert_eq!(p.lease("reserve", i, one, &[]).0, "open");
        assert_eq!(p.lease("settle", i, one, b"[7]").0, "settled");
    }
    let last = p.now;
    let raw = raw_balance(p, &row);
    if p.round > 0 {
        println!(
            "balance,{},{:?},{count},{slices},{}",
            p.round,
            p.storage,
            raw.len()
        );
    }
    p.measure(&label("reserve"), n, |p, i| {
        assert_eq!(p.lease("reserve", count + i, one, &[]).0, "open");
    });
    p.usage(&row, 7 * count, n * 10);
    p.measure(&label("settle"), n, |p, i| {
        assert_eq!(p.lease("settle", count + i, one, b"[7]").0, "settled");
    });
    for i in 0..n {
        assert_eq!(p.lease("reserve", count + n + i, one, &[]).0, "open");
    }
    p.clock(p.now + 10_000);
    p.measure(&label("expire"), n, |p, _| {
        assert_eq!(
            p.call::<Reply>("sweep", "1", &[], &[]),
            ("swept".into(), 1, 0)
        );
    });
    p.usage(&row, 7 * count + 17 * n, 0);

    // Time independent copies of the same rotation, forcing conversion
    // on every write in one arm. Alternate order to limit warm-cache bias.
    let other = match p.storage {
        Storage::Sparse => Storage::Ring,
        _ => Storage::Sparse,
    };
    for pass in 0..2 {
        let convert = (pass + p.round).is_multiple_of(2);
        let target = if convert { other } else { p.storage };
        p.script = super::script(p.wire, target);
        p.script.load(&mut p.conn).unwrap();
        let keys = copies(p, &row, &raw, pass * n, n, last);
        p.clock(BASE + slices * 20_000);
        let op = if convert { "convert" } else { "rotate" };
        p.measure(&label(op), n, |p, i| {
            let key = &keys[usize::try_from(i).unwrap()];
            assert_eq!(p.lease("reserve", pass * n + i, key, &[]).0, "open");
        });
        p.usage(&keys[0][0], 7 * (count - 1), 10);
        assert_eq!(
            raw_balance(p, &keys[0][0])[0] == b'{',
            matches!(target, Storage::Sparse)
        );
    }
    p.script = super::script(p.wire, p.storage);
}

#[test]
#[ignore = "release occupancy benchmark on an isolated Redis 8 instance"]
fn crossover() {
    let client = redis::Client::open(std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap()).unwrap();
    super::header();
    for round in 0..=5 {
        for slices in SIZES {
            let mut counts = std::collections::BTreeSet::from([1, 2, 4, 8]);
            counts.extend((1..=20).map(|i| (i * slices + 10) / 20).filter(|&n| n > 0));
            for count in counts {
                let mut modes = [Storage::Ring, Storage::Sparse];
                if (round + count) % 2 == 1 {
                    modes.reverse();
                }
                for storage in modes {
                    let mut p = Probe::new(&client, Codec::Json, storage, round);
                    occupancy(&mut p, slices, count, if round == 0 { 16 } else { 256 });
                    clear(&mut p);
                }
            }
        }
    }
}

// Revisit the promotion threshold immediately after a refund, then
// let enough counters expire to hit the demotion threshold on admission.
fn fluctuate(p: &mut Probe, slices: u64, n: u64) {
    p.reset();
    let up = slices.div_ceil(6);
    let down = (slices / 12).max(1);
    let row = payer(0, "sliding", slices * 2, slices);
    let one = std::slice::from_ref(&row);
    for i in 0..up - 1 {
        p.clock(BASE + i * 2000);
        assert_eq!(p.lease("reserve", i, one, &[]).0, "open");
        assert_eq!(p.lease("settle", i, one, b"[7]").0, "settled");
    }
    let raw = raw_balance(p, &row);
    let keys = copies(p, &row, &raw, 0, n, p.now);
    p.clock(BASE + (up - 1) * 2000);
    for (phase, op, report, nonce) in [
        ("promote", "reserve", &[][..], 0),
        ("refund", "settle", b"[0]", 0),
        ("reenter", "reserve", &[], n),
        ("decline", "reserve", &[], 2 * n),
    ] {
        if phase == "decline" {
            for (i, key) in (0..n).zip(&keys) {
                assert_eq!(p.lease("settle", n + i, key, b"[7]").0, "settled");
            }
            p.clock(BASE + (slices + up - down) * 2000);
        }
        p.measure(&format!("{phase}-{slices}"), n, |p, i| {
            let key = &keys[usize::try_from(i).unwrap()];
            let expected = if op == "reserve" { "open" } else { "settled" };
            assert_eq!(p.lease(op, nonce + i, key, report).0, expected);
        });
        let sparse = match p.storage {
            // At eight slices the decline expires the entire old balance.
            Storage::Adaptive => phase == "decline",
            Storage::Sparse => true,
            _ => false,
        };
        assert_eq!(raw_balance(p, &keys[0][0])[0] == b'{', sparse);
        let occupied = if phase == "decline" { down } else { up };
        p.usage(
            &keys[0][0],
            7 * (occupied - 1),
            if op == "reserve" { 10 } else { 0 },
        );
    }
}

#[test]
#[ignore = "release threshold benchmark on an isolated Redis 8 instance"]
fn thresholds() {
    let client = redis::Client::open(std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap()).unwrap();
    super::header();
    let mut modes = [Storage::Sparse, Storage::Ring, Storage::Adaptive];
    for round in 0..=5 {
        for slices in SIZES {
            for storage in modes {
                let mut p = Probe::new(&client, Codec::Json, storage, round);
                fluctuate(&mut p, slices, if round == 0 { 16 } else { 512 });
                clear(&mut p);
            }
            modes.rotate_left(1);
        }
    }
}
