//! Independent storage experiments. The baseline uses the production script.
use super::{BASE, Codec, LUA, Probe, Reply, Storage, cmd, payer, sliding};
use redis::{Connection, InfoDict, Script};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Layout {
    Baseline,
    Terms,
    Policy,
    Fields,
}
const MODES: [Layout; 4] = [
    Layout::Baseline,
    Layout::Terms,
    Layout::Policy,
    Layout::Fields,
];

// Assert every splice against the production source to catch script drift.
fn patch(lua: &mut String, old: &str, new: &str) {
    assert_eq!(lua.matches(old).count(), 1, "{old}");
    *lua = lua.replace(old, new);
}

fn script(mode: Layout) -> String {
    let mut lua = LUA.to_owned();
    match mode {
        Layout::Baseline => {}
        Layout::Terms => {
            patch(
                &mut lua,
                "            local r = cjson.decode(raw)",
                "            local r = receipt(raw,key)",
            );
            patch(
                &mut lua,
                "local r = cjson.decode(raw)",
                "local r = receipt(raw,id)",
            );
            assert_eq!(lua.matches("cjson.encode(r)").count(), 3);
            lua = lua.replace("cjson.encode(r)", "metadata(r)");
            patch(
                &mut lua,
                "admitted=now,opened=second,payload=payload,ttl=ttl,",
                "",
            );
            patch(
                &mut lua,
                "redis.call('HSET',records,id,encoded)",
                "redis.call('HSET',KEYS[9],id,cmsgpack.pack({payload,ttl,now}))\nredis.call('HSET',records,id,encoded)",
            );
            patch(
                &mut lua,
                "cjson.decode(cjson.decode(raw).payload)",
                "cjson.decode((terms(receipt)))",
            );
            let delete = "redis.call('HDEL',records,key)";
            assert_eq!(lua.matches(delete).count(), 2);
            lua = lua.replace(delete, &format!("{delete}; redis.call('HDEL',KEYS[9],key)"));
            lua.insert_str(0, include_str!("terms.lua"));
        }
        Layout::Policy => {
            patch(
                &mut lua,
                "b = decodeBucket(raw)",
                "b = decodeBucket(raw); policy(b,p[KEY])",
            );
            patch(
                &mut lua,
                "b = {spent=0, held=0,",
                "b = {fresh=true, spent=0, held=0,",
            );
            patch(
                &mut lua,
                "else redis.call('HSET',buckets,name,encodeBucket(b))",
                "else storePolicy(b,name); redis.call('HSET',buckets,name,encodeBucket(b))",
            );
            for name in ["name", "p[KEY]", "string.sub(key,3)"] {
                let delete = format!("redis.call('HDEL',buckets,{name})");
                assert_eq!(
                    lua.matches(&delete).count(),
                    if name == "name" { 2 } else { 1 }
                );
                lua = lua.replace(
                    &delete,
                    &format!("{delete}; redis.call('HDEL',KEYS[9],{name})"),
                );
            }
            assert_eq!(lua.matches("cjson.encode(b)").count(), 2);
            lua = lua.replace("cjson.encode(b)", "cjson.encode(strip(b))");
            patch(&mut lua, "cmsgpack.pack(b)", "cmsgpack.pack(strip(b))");
            lua.insert_str(
                lua.find("-- Sliding storage.").unwrap(),
                include_str!("policy.lua"),
            );
        }
        Layout::Fields => {
            let start = lua.find("-- Sliding storage.").unwrap();
            let end = lua.find("local function balance(p)").unwrap();
            lua.replace_range(start..end, include_str!("fields.lua"));
            patch(&mut lua, "        rotate(b)", "        rotate(b,p[KEY])");
            patch(
                &mut lua,
                "        -- Reservation IDs",
                "        flush(b)\n        -- Reservation IDs",
            );
            patch(
                &mut lua,
                "redis.call('HDEL',buckets,string.sub(key,3))",
                "idleBucket(string.sub(key,3))",
            );
        }
    }
    lua
}

fn probe(client: &redis::Client, mode: Layout, round: u64) -> Probe {
    let mut p = Probe::new(client, Codec::Json, Storage::Adaptive, round);
    if mode != Layout::Baseline {
        p.keys
            .push(p.keys[0].strip_suffix("buckets").unwrap().to_owned() + "extra");
        p.script = Script::new(&script(mode));
        p.script.load(&mut p.conn).unwrap();
    }
    p
}

// Replay the same workload before timing. The counter hash is the last
// script key and shares the namespace hash tag. Never time the wrappers.
fn instrument(p: &mut Probe, mode: Layout) {
    let source = script(mode)
        .replace("redis.call('HGET',", "get(")
        .replace("redis.call('HSET',", "set(");
    let counters = r"
end
local reply = run()
for name,n in pairs({reads=reads,writes=writes,got=got,put=put}) do
    redis.call('HINCRBY',KEYS[#KEYS],name,n)
end
return reply";
    let script = format!("{}{source}\n{counters}", include_str!("count.lua"));
    p.keys
        .push(p.keys[0].strip_suffix("buckets").unwrap().to_owned() + "counts");
    p.script = Script::new(&script);
    p.script.load(&mut p.conn).unwrap();
}

pub(super) fn count(
    p: &mut Probe,
    mode: Layout,
    label: &str,
    n: u64,
    mut operation: impl FnMut(&mut Probe, u64),
) {
    let key = p.keys.last().unwrap().clone();
    cmd("DEL").arg(&key).query::<u64>(&mut p.conn).unwrap();
    for i in 0..n {
        operation(p, i);
    }
    let (reads, writes, got, put): (u64, u64, u64, u64) = cmd("HMGET")
        .arg(&key)
        .arg(&["reads", "writes", "got", "put"])
        .query(&mut p.conn)
        .unwrap();
    println!("hash,{mode:?},{label},{n},{reads},{writes},{got},{put}");
}

pub(super) fn writes(observer: &mut Connection) -> (u64, u64) {
    let info: InfoDict = cmd("INFO")
        .arg("persistence")
        .arg("replication")
        .query(observer)
        .unwrap();
    assert_eq!(
        info.get::<u64>("aof_enabled"),
        Some(1),
        "enable AOF for this probe"
    );
    assert_eq!(info.get::<u64>("aof_rewrite_in_progress"), Some(0));
    assert_eq!(
        info.get::<u64>("connected_slaves"),
        Some(1),
        "attach one isolated replica"
    );
    assert!(
        info.get::<String>("slave0")
            .unwrap()
            .contains("state=online")
    );
    (
        info.get("aof_current_size").unwrap(),
        info.get("master_repl_offset").unwrap(),
    )
}

fn empty_extra(p: &mut Probe) {
    if let Some(key) = p.keys.get(8).filter(|key| key.ends_with(":extra")) {
        assert_eq!(cmd("HLEN").arg(key).query::<u64>(&mut p.conn).unwrap(), 0);
    }
}

fn sliding_load(p: &mut Probe, count: u64, n: u64) {
    p.reset();
    let rows = [payer(0, "sliding", 256, 256)];
    for i in 0..count {
        p.clock(BASE + i * 1000);
        assert_eq!(p.lease("reserve", i, &rows, &[]).0, "open");
        assert_eq!(p.lease("settle", i, &rows, b"[7]").0, "settled");
    }
    let seed = count * 7;
    p.measure(&format!("reserve-s{count}"), n, |p, i| {
        assert_eq!(p.lease("reserve", count + i, &rows, &[]).0, "open");
    });
    p.usage(&rows[0], seed, 10 * n);
    p.measure(&format!("settle-s{count}"), n, |p, i| {
        assert_eq!(p.lease("settle", count + i, &rows, b"[7]").0, "settled");
    });
    p.measure(&format!("usage-s{count}"), n, |p, _| {
        p.usage(&rows[0], seed + 7 * n, 0);
    });
    for (phase, scan) in [("first", 1), ("half", count / 2), ("all", count)] {
        let mut denied = rows.clone();
        let available = denied[0].1 - seed - 7 * n;
        denied[0].3 = if scan == count {
            denied[0].1
        } else {
            available + 7 * scan
        };
        p.measure(&format!("deny-{phase}-s{count}"), n, |p, i| {
            assert_eq!(
                p.lease("reserve", count + n + i, &denied, &[]),
                ("quota".into(), 256 - count + scan, 1)
            );
        });
    }
    if count == 256 {
        // Each timed pair advances the namespace clock and admits into a
        // new slice. Earlier holds age out of the sliding balance.
        p.measure("rotate-s256", n, |p, i| {
            p.clock(p.now + 1000);
            assert_eq!(p.lease("reserve", i, &rows, &[]).0, "open");
        });
        let left = count.saturating_sub(n);
        p.usage(
            &rows[0],
            if left == 0 { 0 } else { 7 * (left + n) },
            10 * n.min(count),
        );
    }
    p.clock(p.now + 300_000);
    while p.call::<Reply>("sweep", "256", &[], &[]).1 != 0 {}
    empty_extra(p);
}

fn client() -> redis::Client {
    redis::Client::open(std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap()).unwrap()
}

fn revise_with_hold(p: &mut Probe) {
    p.reset();
    let rows = [payer(0, "sliding", 8, 8)];
    assert_eq!(p.lease("reserve", 1, &rows, &[]).0, "open");
    let mut plan = rows.clone();
    plan[0].1 = 15;
    plan[0].7 = "00000000000000000001";
    plan[0].8 = "fixed";
    let reply: Reply = p.call("publish", "", &p.wire.encode(&plan), &p.wire.encode(&rows));
    assert_eq!(reply.0, "published");
    assert_eq!(p.lease("reserve", 2, &rows, &[]).0, "revision");
    assert_eq!(p.lease("reserve", 2, &plan, &[]).0, "quota");
    p.usage(&plan[0], 0, 10);
    assert_eq!(p.lease("settle", 1, &rows, b"[5]").0, "settled");
    assert_eq!(p.lease("reserve", 2, &plan, &[]).0, "open");
    p.usage(&plan[0], 5, 10);
    p.clock(BASE + 61_000);
    while p.call::<Reply>("sweep", "256", &[], &[]).1 != 0 {}
    empty_extra(p);
}

#[tokio::test]
#[ignore = "check split layouts against memory on isolated Redis"]
async fn equivalent() {
    let client = client();
    for mode in MODES {
        let mut p = probe(&client, mode, 0);
        revise_with_hold(&mut p);
        p.lifecycle(8, 16);
        if mode == Layout::Terms {
            empty_extra(&mut p);
        }
        for count in [2, 64, 256] {
            sliding_load(&mut p, count, 16);
        }
        for size in [8, 32, 128, 256] {
            for seed in [17, 901] {
                sliding::trace(&mut p, size, seed).await;
            }
        }
        cmd("DEL").arg(&p.keys).query::<u64>(&mut p.conn).unwrap();
    }
}

#[test]
#[ignore = "split layout benchmark requires isolated primary with AOF and one replica"]
fn layouts() {
    let client = client();
    println!();
    let mut modes = MODES;
    for round in 0..=4 {
        for mode in modes {
            let mut p = probe(&client, mode, round);
            p.split = Some(mode);
            if round == 0 {
                instrument(&mut p, mode);
            }
            let n = 512;
            for count in [1, 8] {
                p.lifecycle(count, n);
            }
            p.sweep(n);
            for count in [2, 64, 256] {
                sliding_load(&mut p, count, n);
            }
            assert_eq!(
                cmd("WAIT")
                    .arg(1)
                    .arg(5000)
                    .query::<u64>(&mut p.conn)
                    .unwrap(),
                1
            );
            cmd("DEL").arg(&p.keys).query::<u64>(&mut p.conn).unwrap();
        }
        modes.rotate_left(1);
    }
}
