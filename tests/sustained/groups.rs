//! Compare independent reservations with dispatches on one bounded reservation.
use super::{
    Arc, Charge, Duration, Instant, KEYS, Payer, QuotaReporter, RedisClient, RedisStore, counts,
    join_all, percentiles, with_store,
};
use calcugator::{Error, Usage};
use std::collections::BTreeMap;

const CALLS: usize = 256;

#[derive(Clone, Copy, Debug)]
enum Mode {
    Independent(usize),
    Shared(usize),
}

impl Mode {
    fn width(self) -> usize {
        match self {
            Self::Independent(n) | Self::Shared(n) => n,
        }
    }

    fn receipts(self) -> usize {
        match self {
            Self::Independent(_) => CALLS,
            Self::Shared(n) => CALLS / n,
        }
    }
}

async fn execute(client: &RedisClient<Payer>, calls: usize) {
    let limit = 2 * u64::try_from(calls).unwrap();
    let amounts = BTreeMap::from(KEYS.map(|key| (key, limit)));
    let hold = client.reserve(amounts, [limit]).await.unwrap();
    for _ in 0..calls {
        hold.dispatch([2]).unwrap().finish([1]).unwrap();
    }
}

#[derive(Default)]
struct Samples {
    elapsed: Duration,
    groups: Vec<Duration>,
}

async fn round(mode: Mode, samples: &mut Samples) {
    with_store(async |store: Arc<RedisStore>, mut conn, prefix| {
        let client =
            RedisClient::new(store.clone(), Duration::from_secs(10), |_| Charge::Meter(0)).unwrap();
        // Warm the connection and timestamp cache. Check a full debit, an
        // unconfirmed dispatch and a partial refund before timing the run.
        let hold = client
            .reserve(KEYS.map(|key| (key, 4)).into(), [4])
            .await
            .unwrap();
        let ticket = hold.dispatch([2]).unwrap();
        let _unconfirmed = hold.dispatch([2]).unwrap();
        assert!(matches!(hold.dispatch([1]), Err(Error::BudgetExceeded)));
        ticket.finish([1]).unwrap();
        let report = store.report(&KEYS).await.unwrap();
        for key in KEYS {
            assert_eq!(
                report.payers[&key].usage,
                Usage::Balance {
                    capacity: 100_000,
                    spent: 0,
                    held: 4
                }
            );
        }
        drop(hold);
        tokio::time::timeout(Duration::from_secs(2), async {
            while client.usage(&KEYS[0]).await.unwrap().available() != 99_997 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let start = Instant::now();
        for _ in 0..CALLS / mode.width() {
            let before = Instant::now();
            match mode {
                Mode::Independent(1) => execute(&client, 1).await,
                Mode::Independent(n) => {
                    join_all((0..n).map(|_| execute(&client, 1))).await;
                }
                Mode::Shared(n) => execute(&client, n).await,
            }
            samples.groups.push(before.elapsed());
        }
        client.shutdown().await;
        samples.elapsed += start.elapsed();
        assert_eq!(
            counts(&mut conn, &prefix).await,
            (mode.receipts() + 1, 0, 0)
        );
        let report = store.report(&KEYS).await.unwrap();
        for key in KEYS {
            assert_eq!(
                report.payers[&key].usage,
                Usage::Balance {
                    capacity: 100_000,
                    spent: 3 + u64::try_from(CALLS).unwrap(),
                    held: 0,
                }
            );
        }
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "release dispatch probe with disposable loopback CALCUGATOR_TEST_REDIS_URL"]
async fn dispatch_groups() {
    let modes = [
        Mode::Independent(1),
        Mode::Independent(4),
        Mode::Shared(4),
        Mode::Independent(16),
        Mode::Shared(16),
    ];
    let mut samples = modes.map(|_| Samples::default());
    for iteration in 0..3 {
        for offset in 0..modes.len() {
            let i = (iteration * 2 + offset) % modes.len();
            round(modes[i], &mut samples[i]).await;
        }
    }
    for (mode, mut sample) in modes.into_iter().zip(samples) {
        let rate = (CALLS * 3) as u128 * 1_000_000_000 / sample.elapsed.as_nanos();
        println!(
            "{mode:?}: {rate} dispatches/s, {} receipts/round, group p50/95/99 us {:?}",
            mode.receipts(),
            percentiles(&mut sample.groups)
        );
    }
}
