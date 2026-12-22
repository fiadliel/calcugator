//! Opt-in Redis codec experiment. See bench/serialization.md.
#![cfg(feature = "redis")]

#[path = "serialization/sliding.rs"]
mod sliding;
#[path = "serialization/split.rs"]
mod split;

use redis::{Connection, FromRedisValue, InfoDict, Script, cmd};
use serde::Serialize;
use std::time::Instant;

const LUA: &str = include_str!("../src/leases.lua");
const KEYS: [&str; 8] = [
    "buckets",
    "records",
    "deadlines",
    "clock",
    "cleanup",
    "configs",
    "refs",
    "schedules",
];
// Freeze the isolated namespace beyond wall time. All IDs have identical widths.
const BASE: u64 = 4_000_000_000_000;
const BATCH: u64 = 16;
type Reply = (String, u64, u64);
type Row = (
    String,
    u64,
    u64,
    u64,
    &'static str,
    u64,
    u64,
    &'static str,
    &'static str,
);
type Schedule = (u64, String, String, String, u64, u64, u64);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Codec {
    Json,
    Pack,
}

impl Codec {
    fn encode(self, data: &impl Serialize) -> Vec<u8> {
        match self {
            Self::Json => serde_json::to_vec(data).unwrap(),
            Self::Pack => rmp_serde::to_vec(data).unwrap(),
        }
    }

    fn decode(self) -> &'static str {
        match self {
            Self::Json => "cjson.decode",
            Self::Pack => "cmsgpack.unpack",
        }
    }

    fn pack(self) -> &'static str {
        match self {
            Self::Json => "cjson.encode",
            Self::Pack => "cmsgpack.pack",
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Storage {
    Json,
    Buckets,
    Relative,
    Sparse,
    Ring,
    Adaptive,
    Pack,
}

// Only change the codec call sites. In particular receipts must still store
// and compare the original wire bytes, including nested payloads on sweep.
fn script(wire: Codec, storage: Storage) -> Script {
    let mut lua = sliding::layout(LUA.to_owned(), storage);
    let storage = match storage {
        Storage::Json => Codec::Json,
        Storage::Pack => Codec::Pack,
        Storage::Relative | Storage::Sparse | Storage::Ring | Storage::Adaptive => {
            return Script::new(&lua);
        }
        Storage::Buckets => {
            for (json, pack) in [
                ("b = cjson.decode(raw)", "b = cmsgpack.unpack(raw)"),
                ("cjson.decode(raw).held", "cmsgpack.unpack(raw).held"),
                ("cjson.encode(b)", "cmsgpack.pack(b)"),
            ] {
                assert_eq!(lua.matches(json).count(), 1);
                lua = lua.replace(json, pack);
            }
            return Script::new(&lua);
        }
    };
    for input in [
        "payload",
        "report",
        "r.payload",
        "cjson.decode(raw).payload",
    ] {
        let pattern = format!("cjson.decode({input})");
        assert!(lua.contains(&pattern));
        lua = lua.replace(&pattern, &format!("WIRE({input})"));
    }
    assert!(lua.contains("pcall(cjson.decode,report)"));
    lua = lua
        .replace("pcall(cjson.decode,report)", "pcall(WIRE,report)")
        .replace("cjson.decode", storage.decode())
        .replace("cjson.encode", storage.pack())
        .replace("WIRE", wire.decode());
    if wire != storage {
        // read_schedule is the only measured reply with an encoded body.
        let raw = "return {'schedule',redis.call('HGET',schedules,id) or '',0}";
        assert!(lua.contains(raw));
        let convert = format!(
            "local s=redis.call('HGET',schedules,id)\n    return {{'schedule',s and {}({}(s)) or '',0}}",
            wire.pack(),
            storage.decode()
        );
        lua = lua.replace(raw, &convert);
    }
    Script::new(&lua)
}

struct Stats {
    cpu: f64,
    lua: u64,
    bytes: u64,
}

fn number(fields: &str, key: &str) -> u64 {
    fields
        .split([',', ' '])
        .find_map(|s| s.strip_prefix(key))
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

fn stats(observer: &mut Connection, id: u64) -> Stats {
    let clients: String = cmd("CLIENT")
        .arg("LIST")
        .arg("ID")
        .arg(id)
        .query(observer)
        .unwrap();
    let info: InfoDict = cmd("INFO")
        .arg("cpu")
        .arg("commandstats")
        .query(observer)
        .unwrap();
    let eval = info.get::<String>("cmdstat_evalsha").unwrap_or_default();
    Stats {
        cpu: info.get::<f64>("used_cpu_user").unwrap() + info.get::<f64>("used_cpu_sys").unwrap(),
        lua: if eval.is_empty() {
            0
        } else {
            number(&eval, "usec=")
        },
        bytes: number(&clients, "tot-net-in=") + number(&clients, "tot-net-out="),
    }
}

struct Probe {
    conn: Connection,
    observer: Connection,
    id: u64,
    keys: Vec<String>,
    split: Option<split::Layout>,
    script: Script,
    wire: Codec,
    storage: Storage,
    round: u64,
    now: u64,
}

impl Probe {
    fn new(client: &redis::Client, wire: Codec, storage: Storage, round: u64) -> Self {
        let mut conn = client.get_connection().unwrap();
        let id = cmd("CLIENT").arg("ID").query(&mut conn).unwrap();
        let prefix = format!("calcugator:{{codec_{:032x}}}:v1", rand::random::<u128>());
        let script = script(wire, storage);
        script.load(&mut conn).unwrap();
        Self {
            conn,
            observer: client.get_connection().unwrap(),
            id,
            keys: KEYS.map(|key| format!("{prefix}:{key}")).into(),
            split: None,
            script,
            wire,
            storage,
            round,
            now: BASE,
        }
    }

    fn clock(&mut self, now: u64) {
        self.now = now;
        cmd("SET")
            .arg(&self.keys[3])
            .arg(now)
            .query::<()>(&mut self.conn)
            .unwrap();
    }

    fn reset(&mut self) {
        cmd("DEL")
            .arg(&self.keys)
            .query::<u64>(&mut self.conn)
            .unwrap();
        self.clock(BASE);
    }

    fn call<T: FromRedisValue>(&mut self, op: &str, id: &str, payload: &[u8], report: &[u8]) -> T {
        self.call_issued(op, id, payload, report, self.now)
    }

    fn call_issued<T: FromRedisValue>(
        &mut self,
        op: &str,
        id: &str,
        payload: &[u8],
        report: &[u8],
        issued_ms: u64,
    ) -> T {
        let mut call = self.script.prepare_invoke();
        for key in &self.keys {
            call.key(key);
        }
        let lease = matches!(op, "reserve" | "renew" | "settle" | "settle_actual");
        let issued = if lease {
            issued_ms.to_string()
        } else {
            String::new()
        };
        call.arg(op)
            .arg(id)
            .arg(issued)
            .arg(if lease { "10000" } else { "" })
            .arg(payload)
            .arg(report)
            .arg("60000")
            .invoke(&mut self.conn)
            .unwrap()
    }

    fn lease(&mut self, op: &str, nonce: u64, rows: &[Row], report: &[u8]) -> Reply {
        let id = format!("{:020}:{nonce:039}", self.now);
        self.call(op, &id, &self.wire.encode(&rows), report)
    }

    fn usage(&mut self, row: &Row, spent: u64, held: u64) {
        let response: (String, u64, u64, u64) =
            self.call("usage", "", &self.wire.encode(&[row]), &[]);
        assert_eq!(response, ("balance".into(), row.1, spent, held));
    }

    fn memory(&mut self) -> (u64, u64) {
        let sizes: Vec<_> = self
            .keys
            .iter()
            .map(|key| {
                cmd("MEMORY")
                    .arg("USAGE")
                    .arg(key)
                    .arg("SAMPLES")
                    .arg(0)
                    .query::<Option<u64>>(&mut self.observer)
                    .unwrap()
                    .unwrap_or_default()
            })
            .collect();
        (sizes.iter().sum(), sizes[0])
    }

    fn measure(&mut self, label: &str, n: u64, mut operation: impl FnMut(&mut Self, u64)) {
        if let Some(mode) = self.split
            && self.round == 0
        {
            split::count(self, mode, label, n, operation);
            return;
        }
        let mut samples = Vec::new();
        let writes = self.split.map(|_| split::writes(&mut self.observer));
        let before = stats(&mut self.observer, self.id);
        let start = Instant::now();
        for i in 0..n {
            let at = Instant::now();
            operation(self, i);
            samples.push(at.elapsed().as_nanos());
        }
        let elapsed = start.elapsed().as_nanos();
        let after = stats(&mut self.observer, self.id);
        let delta = writes.map(|(aof, repl)| {
            let (a, r) = split::writes(&mut self.observer);
            (a - aof, r - repl)
        });
        let (retained, buckets) = self.memory();
        if self.round == 0 {
            return;
        }
        samples.sort_unstable();
        let [p50, p95, p99] = [50, 95, 99].map(|p| samples[(samples.len() * p).div_ceil(100) - 1]);
        let cpu = (after.cpu - before.cpu) * 1e6;
        if let (Some(layout), Some((aof, repl))) = (self.split, delta) {
            println!(
                "split,{},{layout:?},{label},{n},{elapsed},{p50},{p95},{p99},{cpu:.0},{},{retained},{aof},{repl}",
                self.round,
                after.lua - before.lua
            );
            return;
        }
        println!(
            "codec,{},{:?},{:?},{label},{n},{elapsed},{p50},{p95},{p99},{cpu:.0},{},{},{retained},{buckets}",
            self.round,
            self.wire,
            self.storage,
            after.lua - before.lua,
            after.bytes - before.bytes
        );
    }

    fn lifecycle(&mut self, count: usize, n: u64) {
        self.reset();
        let rows: Vec<_> = (0..count).map(|i| payer(i, "allowance", 0, 0)).collect();
        self.measure(&format!("reserve{count}"), n, |p, i| {
            assert_eq!(p.lease("reserve", i, &rows, &[]), ("open".into(), 10000, 0));
        });
        self.usage(&rows[0], 0, n * 10);
        self.measure(&format!("renew{count}"), n, |p, i| {
            assert_eq!(
                p.lease("renew", i, &rows, b"20000"),
                ("open".into(), 20000, 0)
            );
        });
        self.measure(&format!("replay{count}"), n, |p, i| {
            assert_eq!(p.lease("reserve", i, &rows, &[]), ("open".into(), 20000, 0));
        });
        let usage = vec![7; count];
        self.measure(&format!("settle{count}"), n, |p, i| {
            assert_eq!(
                p.lease("settle", i, &rows, &p.wire.encode(&usage)).0,
                "settled"
            );
        });
        self.measure(&format!("settled{count}"), n, |p, i| {
            assert_eq!(
                p.lease("settle", i, &rows, &p.wire.encode(&usage)).0,
                "settled"
            );
        });
        let mut conflict = rows.clone();
        conflict[0].3 += 1;
        assert_eq!(self.lease("reserve", 0, &conflict, &[]).0, "conflict");
        assert_eq!(
            self.lease("settle", 0, &rows, &self.wire.encode(&vec![6; count]))
                .0,
            "conflict"
        );
        for row in &rows {
            self.usage(row, n * 7, 0);
        }
        self.clock(BASE + 60_000);
        for _ in 0..n.div_ceil(256) {
            assert_eq!(self.call::<Reply>("sweep", "256", &[], &[]).0, "swept");
        }
        for index in [1, 6] {
            assert_eq!(
                cmd("HLEN")
                    .arg(&self.keys[index])
                    .query::<u64>(&mut self.conn)
                    .unwrap(),
                0
            );
        }
    }

    fn sliding(&mut self, slices: u64, n: u64) {
        self.reset();
        let rows = [payer(0, "sliding", slices, slices)];
        for i in 0..slices {
            self.clock(BASE + 1000 * i);
            assert_eq!(self.lease("reserve", i, &rows, &[]).0, "open");
        }
        self.measure(&format!("sliding{slices}"), n, |p, i| {
            assert_eq!(p.lease("reserve", slices + i, &rows, &[]).0, "open");
        });
        self.usage(&rows[0], 0, 10 * (n + slices));
    }

    fn sweep(&mut self, n: u64) {
        self.reset();
        let rows = [payer(0, "allowance", 0, 0)];
        for i in 0..n {
            assert_eq!(self.lease("reserve", i, &rows, &[]).0, "open");
        }
        self.clock(BASE + 10_000);
        self.measure("sweep16", n / BATCH, |p, _| {
            assert_eq!(
                p.call::<Reply>("sweep", &BATCH.to_string(), &[], &[]),
                ("swept".into(), BATCH, 0)
            );
        });
        self.usage(&rows[0], n * 10, 0);
    }

    fn publish(&mut self, i: u64, day: u64) {
        let start = BASE / 1000 + (day - 1) * 86400;
        let payload = self.wire.encode(&(
            day,
            "day",
            "Europe/Copenhagen",
            "test",
            start,
            start + 86400,
            7200,
        ));
        assert_eq!(
            self.call::<Reply>("schedule", &i.to_string(), &payload, &[])
                .0,
            "published"
        );
    }

    fn calendar(&mut self, n: u64) {
        self.reset();
        self.measure("publish", n, |p, i| p.publish(i, 1));
        let rows = [payer(0, "scheduled", 0, 0)];
        self.measure("active", n, |p, i| {
            assert_eq!(p.lease("reserve", i, &rows, &[]).0, "open");
        });
        self.usage(&rows[0], 0, n * 10);
        self.clock(BASE + 86_400_000);
        self.measure("rollover", n, |p, i| {
            let rows = [payer(usize::try_from(i).unwrap(), "scheduled", i, 0)];
            let id = format!("{:020}:{i:039}", p.now);
            let payload = p.wire.encode(&rows);
            assert_eq!(
                p.call::<Reply>("reserve", &id, &payload, &[]),
                ("schedule_unavailable".into(), p.now / 1000, 1)
            );
            let (_, raw, _): (String, Vec<u8>, u64) =
                p.call("read_schedule", &i.to_string(), &[], &[]);
            let old: Schedule = match p.wire {
                Codec::Json => serde_json::from_slice(&raw).unwrap(),
                Codec::Pack => rmp_serde::from_slice(&raw).unwrap(),
            };
            assert_eq!(old.0, 1);
            p.publish(i, 2);
            assert_eq!(p.call::<Reply>("reserve", &id, &payload, &[]).0, "open");
        });
        self.usage(&rows[0], 0, 10);
    }
}

fn payer(i: usize, kind: &'static str, period: u64, offset: u64) -> Row {
    (
        format!("tenant:ø:{i:06}"),
        1_000_000,
        0,
        10,
        kind,
        period,
        offset,
        "",
        "",
    )
}

fn header() {
    println!(
        "\ncodec,round,wire,storage,operation,count,elapsed_ns,p50_ns,p95_ns,p99_ns,cpu_us,eval_us,network_bytes,retained_bytes,bucket_bytes"
    );
}

#[test]
#[ignore = "release codec experiment on an isolated Redis 8 server"]
fn serialization() {
    use Codec::{Json, Pack};
    let client = redis::Client::open(std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap()).unwrap();
    let modes = [
        (Json, Storage::Json),
        (Json, Storage::Buckets),
        (Json, Storage::Pack),
        (Pack, Storage::Pack),
        (Pack, Storage::Json),
    ];
    header();
    for round in 0..=modes.len() {
        let n = if round == 0 { 64 } else { 1024 };
        for offset in 0..modes.len() {
            let (wire, storage) = modes[(round + offset) % modes.len()];
            let mut probe = Probe::new(&client, wire, storage, u64::try_from(round).unwrap());
            probe.lifecycle(1, n);
            probe.lifecycle(8, n);
            probe.calendar(n);
            probe.sliding(8, n);
            probe.sliding(128, n);
            probe.sweep(n);
            cmd("DEL")
                .arg(&probe.keys)
                .query::<u64>(&mut probe.conn)
                .unwrap();
        }
    }
}
