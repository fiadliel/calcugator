//! Exercise the same connection cache through repeated outages and drain bursts.
use super::*;
use futures::future::join_all;
use std::time::Instant;
use tokio::time::timeout;

const CALLERS: usize = 64;
const WAVES: usize = 8;
const BURST: usize = CALLERS * WAVES;

fn latency(label: &str, samples: &mut [Duration]) {
    samples.sort_unstable();
    let us = [50, 95, 99].map(|p| samples[(p * samples.len()).div_ceil(100) - 1].as_micros());
    println!("{label} n={} p50/95/99 us {us:?}", samples.len());
}

#[tokio::test]
#[ignore = "starts disposable redis-server"]
async fn repeated_reconnect_and_settlement_drain() {
    let mut server = Server::new();
    let (events, rx) = Telemetry::channel(16_384.try_into().unwrap());
    let store = Arc::new(server.store().with_telemetry(events.clone()));
    let mut offline = Vec::new();
    let mut cold = Vec::new();
    let mut warm = Vec::new();
    store.issue(0).await.unwrap();
    for cycle in 1..=3 {
        let client = client(store.clone());
        server.crash();
        // Exercise the dead socket and shared backoff before restarting.
        for _ in 0..4 {
            let wave = join_all((0..CALLERS).map(|_| async {
                let start = Instant::now();
                assert!(matches!(
                    client.reserve_one(Credits, 2).await,
                    Err(ReserveError::Failed(Error::Unavailable))
                ));
                start.elapsed()
            }));
            offline.extend(timeout(Duration::from_secs(5), wave).await.unwrap());
        }
        server.start();
        let recovered = Instant::now();
        let mut holds = Vec::with_capacity(BURST);
        for wave in 0..WAVES {
            let requests = join_all((0..CALLERS).map(|_| async {
                let start = Instant::now();
                let hold = client.reserve_one(Credits, 2).await.unwrap();
                let elapsed = start.elapsed();
                hold.dispatch([2]).unwrap().finish([1]).unwrap();
                (elapsed, hold)
            }));
            for (elapsed, hold) in timeout(Duration::from_secs(5), requests).await.unwrap() {
                if wave == 0 {
                    cold.push(elapsed);
                } else {
                    warm.push(elapsed);
                }
                holds.push(hold);
            }
            if wave == 0 {
                println!(
                    "cycle {cycle}: first wave after restart {:?}",
                    recovered.elapsed()
                );
            }
        }
        let mut admin = server.client().get_connection().unwrap();
        let clients: String = redis::cmd("CLIENT").arg("LIST").query(&mut admin).unwrap();
        assert_eq!(clients.lines().count(), 2, "one store and one inspector");
        let burst = u64::try_from(BURST).unwrap();
        assert_eq!(
            store.usage(&Credits).await.unwrap(),
            Usage::Balance {
                capacity: LIMIT,
                spent: (cycle - 1) * burst,
                held: 2 * burst,
            }
        );
        // On this single-thread runtime no delivery can start during the drop loop.
        redis::cmd("CLIENT")
            .arg("PAUSE")
            .arg(200)
            .query::<()>(&mut admin)
            .unwrap();
        let start = Instant::now();
        drop(holds);
        let queued = start.elapsed();
        let mut drain = std::pin::pin!(client.shutdown());
        assert!(futures::poll!(&mut drain).is_pending());
        assert!(matches!(
            client.reserve_one(Credits, 1).await,
            Err(ReserveError::Failed(Error::ClientClosed))
        ));
        timeout(Duration::from_secs(6), drain).await.unwrap();
        println!(
            "cycle {cycle}: queued {BURST} in {queued:?}, drop through shutdown {:?}",
            start.elapsed()
        );
        balances(&store, cycle * burst, 0).await;
        let mut settled = 0;
        for event in rx.try_iter() {
            match event.name {
                "settled" => settled += event.count,
                "settlement_unconfirmed" | "settlement_rejected" => panic!("{event:?}"),
                _ => {}
            }
        }
        assert_eq!(settled, BURST);
        assert_eq!(events.dropped(), 0);
    }
    latency("offline failures", &mut offline);
    latency("first wave admissions", &mut cold);
    latency("warm admissions", &mut warm);
}
