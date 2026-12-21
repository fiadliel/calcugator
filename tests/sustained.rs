//! Opt-in real-time Redis admission and receipt cleanup probe.
#![cfg(feature = "redis")]

#[path = "sustained/groups.rs"]
mod groups;
#[path = "sustained/relay.rs"]
mod relay;

use calcugator::{
    Bucket, Charge, Policy, QuotaReporter,
    leases::REPLAY_WINDOW,
    redis::{RedisClient, RedisConfig, RedisKey, RedisStore},
};
use futures::future::join_all;
use redis::aio::MultiplexedConnection;
use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::Arc,
    time::{Duration, Instant},
};

const WRITERS: usize = 16;
const BATCH: NonZeroUsize = NonZeroUsize::new(256).unwrap();
const KEYS: [Payer; 4] = [Payer(0), Payer(1), Payer(2), Payer(3)];

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Payer(u8);

impl Bucket for Payer {
    fn policy(&self) -> Policy {
        Policy::Allowance { capacity: 100_000 }
    }
}

impl RedisKey for Payer {
    fn redis_key(&self) -> String {
        self.0.to_string()
    }
}

fn percentiles(samples: &mut [Duration]) -> [u128; 3] {
    samples.sort_unstable();
    [50, 95, 99].map(|p| samples[(p * samples.len()).div_ceil(100) - 1].as_micros())
}

async fn writer(client: &RedisClient<Payer>, start: Instant) -> [Vec<Duration>; 2] {
    let mut samples = [Vec::new(), Vec::new()];
    while start.elapsed() < REPLAY_WINDOW * 2 {
        let amounts = BTreeMap::from(KEYS.map(|key| (key, 1)));
        let before = Instant::now();
        let hold = client.reserve(amounts, [1]).await.unwrap();
        let latency = before.elapsed();
        hold.dispatch([1]).unwrap().finish([0]).unwrap();
        drop(hold);
        samples[usize::from(before - start >= REPLAY_WINDOW)].push(latency);
    }
    samples
}

async fn sweep(store: &RedisStore, start: Instant) -> usize {
    let mut total = 0;
    let mut times = Vec::new();
    while start.elapsed() < REPLAY_WINDOW * 2 {
        let before = Instant::now();
        let n = store.sweep(BATCH).await.unwrap();
        if before - start >= REPLAY_WINDOW {
            times.push(before.elapsed());
        }
        total += n;
        if n < BATCH.get() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    println!(
        "swept {total}, second window sweep p50/95/99 us {:?}",
        percentiles(&mut times)
    );
    total
}

async fn counts(conn: &mut MultiplexedConnection, prefix: &str) -> (usize, usize, usize) {
    // Use Redis time and sample the three indexes atomically, off the load connection.
    redis::Script::new(
        r"
        local t = redis.call('TIME')
        local now = t[1]*1000 + math.floor(t[2]/1000)
        return {redis.call('HLEN',KEYS[1]),redis.call('ZCOUNT',KEYS[2],'-inf',now),
                redis.call('ZCARD',KEYS[3])}
    ",
    )
    .key(format!("{prefix}:records"))
    .key(format!("{prefix}:cleanup"))
    .key(format!("{prefix}:deadlines"))
    .invoke_async(conn)
    .await
    .unwrap()
}

async fn monitor(conn: &mut MultiplexedConnection, prefix: &str, start: Instant) {
    let mut peak = (0, 0, 0);
    let mut next = Duration::from_secs(30);
    while start.elapsed() < REPLAY_WINDOW * 2 {
        let (records, due, open) = counts(conn, prefix).await;
        peak = (peak.0.max(records), peak.1.max(due), peak.2.max(open));
        if start.elapsed() >= next {
            println!(
                "{}s records {records}, due {due}, open {open}",
                next.as_secs()
            );
            next += Duration::from_secs(30);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    println!("sampled peak records/due/open {peak:?}");
}

async fn verify(
    store: &RedisStore,
    conn: &mut MultiplexedConnection,
    prefix: &str,
    total: usize,
    swept: usize,
) {
    let (records, due, open) = counts(conn, prefix).await;
    println!("after shutdown records {records}, due {due}, open {open}");
    assert_eq!(open, 0);
    assert_eq!(records + swept, total);
    assert!(swept > 0);
    let report = store.report(&KEYS).await.unwrap();
    for key in KEYS {
        assert_eq!(report.payers[&key].usage.available(), 100_000);
    }
    // Only after measuring, expire the remaining receipts in this private namespace.
    redis::cmd("SET")
        .arg(format!("{prefix}:clock"))
        .arg(report.as_of_ms + u64::try_from(REPLAY_WINDOW.as_millis()).unwrap() + 1)
        .query_async::<()>(conn)
        .await
        .unwrap();
    let mut removed = 0;
    while removed < records {
        let n = store.sweep(BATCH).await.unwrap();
        assert!(n > 0);
        removed += n;
    }
    assert_eq!(removed, records);
    assert_eq!(counts(conn, prefix).await, (0, 0, 0));
    for suffix in ["cleanup", "refs"] {
        assert!(
            !redis::cmd("EXISTS")
                .arg(format!("{prefix}:{suffix}"))
                .query_async::<bool>(conn)
                .await
                .unwrap()
        );
    }
}

async fn with_store(run: impl AsyncFnOnce(Arc<RedisStore>, MultiplexedConnection, String)) {
    let url = std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap();
    let delay: u64 = std::env::var("CALCUGATOR_RTT_MS").map_or(1, |s| s.parse().unwrap());
    let (endpoint, task) = relay::start(&url, Duration::from_millis(delay));
    let namespace = format!("sustained_{}", rand::random::<u128>());
    let prefix = format!("calcugator:{{{namespace}}}:v1");
    let store = Arc::new(
        RedisStore::new(RedisConfig {
            url: &endpoint,
            namespace: &namespace,
        })
        .unwrap(),
    );
    let conn = redis::Client::open(url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    println!("added {delay} ms RTT");
    run(store, conn, prefix).await;
    tokio::task::spawn_blocking(move || task.join().unwrap())
        .await
        .unwrap();
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "two replay windows, requires disposable loopback CALCUGATOR_TEST_REDIS_URL"]
async fn sustained() {
    with_store(measure).await;
}

async fn measure(store: Arc<RedisStore>, mut conn: MultiplexedConnection, prefix: String) {
    let client =
        RedisClient::new(store.clone(), Duration::from_secs(10), |_| Charge::Meter(0)).unwrap();
    store.issue(0).await.unwrap();
    let mut times = Vec::new();
    for nonce in 1..=100 {
        let before = Instant::now();
        store.issue(nonce).await.unwrap();
        times.push(before.elapsed());
    }
    println!("idle issue p50/95/99 us {:?}", percentiles(&mut times));
    let start = Instant::now();
    let workload = async {
        let samples = join_all((0..WRITERS).map(|_| writer(&client, start))).await;
        let drain = Instant::now();
        client.shutdown().await;
        println!("shutdown {} us", drain.elapsed().as_micros());
        samples
    };
    let (samples, swept, ()) = tokio::join!(
        workload,
        sweep(&store, start),
        monitor(&mut conn, &prefix, start)
    );
    let mut total = 0;
    for phase in 0..2 {
        let mut times: Vec<_> = samples
            .iter()
            .flat_map(|s| s[phase].iter().copied())
            .collect();
        total += times.len();
        println!(
            "window {}: {} admissions, {} /s, p50/95/99 us {:?}",
            phase + 1,
            times.len(),
            times.len() as u128 / u128::from(REPLAY_WINDOW.as_secs()),
            percentiles(&mut times)
        );
    }
    verify(&store, &mut conn, &prefix, total, swept).await;
}
