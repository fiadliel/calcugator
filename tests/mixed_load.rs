//! Opt-in admission, reporting and settlement probes. See bench/quota.md.
use calcugator::{Bucket, Charge, MemoryClient, Policy, QuotaClient, QuotaReporter};
use futures::executor::block_on;
use std::{
    collections::BTreeMap,
    sync::{
        Barrier, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Payer(u8);

const KEYS: [Payer; 4] = [Payer(0), Payer(1), Payer(2), Payer(3)];
const CAPACITY: u64 = 100_000;

impl Bucket for Payer {
    fn policy(&self) -> Policy {
        Policy::Allowance { capacity: CAPACITY }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Load {
    Off,
    Dashboard,
    Continuous,
}

const LOADS: [Load; 3] = [Load::Off, Load::Dashboard, Load::Continuous];

async fn write(
    client: &impl QuotaClient<Payer>,
    count: usize,
    active: &AtomicUsize,
) -> (Vec<Duration>, Instant) {
    let mut samples = Vec::with_capacity(count);
    for _ in 0..count {
        let amounts = BTreeMap::from(KEYS.map(|key| (key, 1)));
        let start = Instant::now();
        let hold = client.reserve(amounts, [1]).await.unwrap();
        samples.push(start.elapsed());
        hold.dispatch([1]).unwrap().finish([0]).unwrap();
        drop(hold);
    }
    let end = Instant::now();
    active.fetch_sub(1, Ordering::Relaxed);
    (samples, end)
}

async fn snapshot(client: &impl QuotaReporter<Payer>) -> u64 {
    let report = client.report(&KEYS).await.unwrap();
    let usage = report.payers[&KEYS[0]].usage;
    for key in KEYS {
        assert_eq!(report.payers[&key].usage, usage);
    }
    usage.available()
}

async fn read(
    client: &impl QuotaReporter<Payer>,
    load: Load,
    active: &AtomicUsize,
    pause: impl AsyncFn(),
) -> usize {
    let mut reads = 0;
    while load != Load::Off && active.load(Ordering::Relaxed) != 0 {
        snapshot(client).await;
        reads += 1;
        if load == Load::Dashboard {
            pause().await;
        }
    }
    reads
}

#[derive(Default)]
struct Results {
    admissions: Vec<Duration>,
    elapsed: Duration,
    reads: usize,
    peak: usize,
    pending: usize,
    drain: Duration,
}

impl Results {
    fn record(&mut self, start: Instant, writers: Vec<(Vec<Duration>, Instant)>, reads: usize) {
        let mut last = start;
        for (samples, end) in writers {
            self.admissions.extend(samples);
            last = last.max(end);
        }
        self.elapsed += last - start;
        self.reads += reads;
    }

    fn print(&mut self, workers: usize, load: Load, connections: usize) {
        self.admissions.sort_unstable();
        let n = self.admissions.len();
        let rate = |count: usize| count as u128 * 1_000_000_000 / self.elapsed.as_nanos();
        let ns = [50, 95, 99].map(|p| self.admissions[(n * p).div_ceil(100) - 1].as_nanos());
        println!(
            "{workers} callers, {load:?}, {connections} connections: {} admissions/s, {} reports/s, p50/95/99 ns {ns:?}, peak {}, end {}, drain {} us",
            rate(n),
            rate(self.reads),
            self.peak,
            self.pending,
            self.drain.as_micros()
        );
    }
}

#[test]
#[ignore = "release mixed load probe"]
fn memory_load() {
    for workers in [1, 4, 16, 64] {
        let mut results = LOADS.map(|_| Results::default());
        for round in 0..3 {
            for offset in 0..3 {
                let index = (round + offset) % 3;
                let load = LOADS[index];
                let client = MemoryClient::new(|_| Charge::Meter(0));
                let active = AtomicUsize::new(workers);
                let barrier = Barrier::new(workers + 1);
                let start = OnceLock::new();
                let begin = || {
                    barrier.wait();
                    start.get_or_init(Instant::now);
                };
                std::thread::scope(|scope| {
                    let tasks: Vec<_> = (0..workers)
                        .map(|_| {
                            scope.spawn(|| {
                                begin();
                                block_on(write(&client, 128_000 / workers, &active))
                            })
                        })
                        .collect();
                    begin();
                    let reads = block_on(read(&client, load, &active, async || {
                        std::thread::sleep(Duration::from_millis(10));
                    }));
                    let writers = tasks.into_iter().map(|t| t.join().unwrap()).collect();
                    results[index].record(*start.get().unwrap(), writers, reads);
                });
                assert_eq!(block_on(snapshot(&client)), CAPACITY);
            }
        }
        for (load, mut result) in LOADS.into_iter().zip(results) {
            result.print(workers, load, 0);
        }
    }
}

#[cfg(feature = "redis")]
mod remote {
    use super::*;
    use calcugator::{
        Telemetry,
        redis::{RedisClient, RedisConfig, RedisKey, RedisStore},
    };
    use futures::future::join_all;
    use std::sync::Arc;

    impl RedisKey for Payer {
        fn redis_key(&self) -> String {
            self.0.to_string()
        }
    }

    async fn run(workers: usize, load: Load, connections: usize, result: &mut Results) {
        let url = std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap();
        let namespace = format!("load_{}", rand::random::<u128>());
        let (sink, events) = Telemetry::channel(65_536.try_into().unwrap());
        let clients: Vec<_> = (0..connections)
            .map(|_| {
                let store = RedisStore::new(RedisConfig {
                    url: &url,
                    namespace: &namespace,
                })
                .unwrap()
                .with_telemetry(sink.clone());
                RedisClient::new(Arc::new(store), Duration::from_secs(10), |_| {
                    Charge::Meter(0)
                })
                .unwrap()
            })
            .collect();

        // Warm each connection, script and timestamp cache before sampling.
        let warm = AtomicUsize::new(connections);
        join_all(clients.iter().map(|c| write(c, 1, &warm))).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            let mut settled = 0;
            while settled < connections {
                tokio::task::yield_now().await;
                settled += events.try_iter().filter(|e| e.name == "settled").count();
            }
        })
        .await
        .unwrap();
        assert_eq!(snapshot(&clients[0]).await, CAPACITY);

        let active = AtomicUsize::new(workers);
        let writers =
            (0..workers).map(|i| write(&clients[i % connections], 4096 / workers, &active));
        let reader = read(&clients[0], load, &active, async || {
            tokio::time::sleep(Duration::from_millis(10)).await;
        });
        let start = Instant::now();
        let drain = async {
            let writers = join_all(writers).await;
            let draining = Instant::now();
            join_all(clients.iter().map(RedisClient::shutdown)).await;
            (writers, draining.elapsed())
        };
        let ((writers, elapsed), reads) = tokio::join!(drain, reader);
        result.drain = result.drain.max(elapsed);
        result.record(start, writers, reads);

        // One Tokio thread, no yield from admission to drop. Only count
        // new acknowledgements, never replay replies or attempted sends.
        assert_eq!(sink.dropped(), 0);
        let mut pending = 0usize;
        let mut admitted = 0;
        for event in events.try_iter() {
            match event.name {
                "reserved" => {
                    admitted += 1;
                    pending += 1;
                    result.peak = result.peak.max(pending);
                    if admitted == 4096 {
                        result.pending = result.pending.max(pending);
                    }
                }
                "settled" => pending = pending.checked_sub(1).unwrap(),
                _ => {}
            }
        }
        assert_eq!(admitted, 4096);
        assert_eq!(pending, 0);
        assert_eq!(snapshot(&clients[0]).await, CAPACITY);
    }

    #[tokio::test(flavor = "current_thread")]
    #[ignore = "release load probe with disposable CALCUGATOR_TEST_REDIS_URL"]
    async fn redis_load() {
        for workers in [1, 4, 16, 64] {
            let mut cases: Vec<_> = LOADS.map(|load| (load, 1, Results::default())).into();
            if workers > 1 {
                cases.push((Load::Off, workers, Results::default()));
            }
            for round in 0..3 {
                for offset in 0..cases.len() {
                    let index = (round + offset) % cases.len();
                    let (load, connections, result) = &mut cases[index];
                    run(workers, *load, *connections, result).await;
                }
            }
            for (load, connections, mut result) in cases {
                result.print(workers, load, connections);
            }
        }
    }
}
