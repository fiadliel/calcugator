//! Identical calendar traces against both store clocks.
use calcugator::{
    Bucket, Error, MemoryStore, Policy, QuotaAdmin, QuotaReporter, QuotaStore, Recovery,
    ReserveError, Schedule, Usage,
    leases::{Request, ReservationId, Status},
};
use std::{collections::BTreeMap, time::Duration};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct Key(u8);

impl Bucket for Key {
    fn policy(&self) -> Policy {
        Policy::ScheduledWindow {
            capacity: 1,
            schedule: 42,
        }
    }
}

#[cfg(feature = "redis")]
impl calcugator::redis::RedisKey for Key {
    fn redis_key(&self) -> String {
        self.0.to_string()
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "One shared sequence across store clocks"
)]
async fn trace(
    store: &(impl QuotaAdmin<Key> + QuotaStore<Key> + QuotaReporter<Key>),
    start: u64,
    mut advance: impl AsyncFnMut(u64),
    read: impl AsyncFn() -> Option<Schedule>,
) {
    let key = Key(0);
    let request = |nonce, second| Request {
        id: ReservationId {
            nonce,
            issued_ms: (start + second) * 1000,
        },
        ttl: Duration::from_secs(30),
        amounts: (0..8).map(|id| (Key(id), 1)).collect(),
        configs: BTreeMap::new(),
    };
    let first = request(1, 0);
    let unavailable = Err(ReserveError::Failed(Error::ScheduleUnavailable));
    assert_eq!(store.reserve(&first).await, unavailable);
    let march = Schedule {
        period_id: 2026 * 100 + 3,
        period: "month".into(),
        timezone: "Europe/Copenhagen".into(),
        tzdb_version: "a".into(),
        starts_at: start - 86400,
        ends_at: start + 10,
        tolerance_secs: 7200,
    };
    let publish = async |s| store.publish_schedule(42, s).await;
    assert_eq!(
        publish(Schedule {
            starts_at: start + 1,
            ..march.clone()
        })
        .await,
        Err(Error::InvalidBucket)
    );
    publish(march.clone()).await.unwrap();
    assert!(matches!(
        store.reserve(&first).await.unwrap(),
        Status::Open { .. }
    ));
    publish(Schedule {
        ends_at: start + 100,
        tzdb_version: "b".into(),
        ..march.clone()
    })
    .await
    .unwrap();
    assert_eq!(read().await, Some(march.clone()));
    let april = Schedule {
        period_id: 2026 * 100 + 4,
        starts_at: start + 3610,
        ends_at: start + 86400,
        tzdb_version: "b".into(),
        ..march.clone()
    };
    assert_eq!(publish(april.clone()).await, Err(Error::InvalidBucket));
    assert_eq!(
        store.reserve(&request(2, 0)).await.unwrap_err().recovery(),
        Some(Recovery::RetryAfter { seconds: 10 })
    );
    advance(10).await;
    let second = request(2, 10);
    assert_eq!(store.reserve(&second).await, unavailable);
    assert_eq!(
        store.report(&[key]).await.unwrap().payers[&key].usage,
        Usage::Blocked
    );
    assert_eq!(
        publish(march.clone()).await,
        Err(Error::ScheduleUnavailable)
    );
    assert_eq!(
        publish(Schedule {
            starts_at: start + 7211,
            ..april.clone()
        })
        .await,
        Err(Error::InvalidBucket)
    );
    publish(april.clone()).await.unwrap();
    assert_eq!(read().await.unwrap().starts_at, start + 10);
    assert_eq!(publish(march).await, Err(Error::RevisionConflict));
    assert!(matches!(
        store.reserve(&second).await.unwrap(),
        Status::Open { .. }
    ));
    assert!(matches!(
        store.reserve(&first).await,
        Ok(Status::Open { .. })
    ));
    store.settle(&first, &first.amounts).await.unwrap();
    assert!(store.reserve(&request(3, 10)).await.is_err());
    let row = store.report(&[key]).await.unwrap().payers[&key];
    assert_eq!(row.reset_at_ms, Some(april.ends_at * 1000));
    assert_eq!(
        row.usage,
        Usage::Balance {
            capacity: 1,
            held: 1,
            spent: 0
        }
    );
    advance(86390).await;
    let may = Schedule {
        period_id: 2026 * 100 + 5,
        starts_at: april.ends_at - 3600,
        ends_at: april.ends_at + 86400,
        ..april
    };
    let other = Schedule {
        ends_at: may.ends_at + 3600,
        ..may.clone()
    };
    let (a, b) = tokio::join!(publish(may.clone()), publish(other.clone()));
    a.unwrap();
    b.unwrap();
    let winner = read().await.unwrap();
    assert_eq!(winner.starts_at, start + 86400);
    assert!([may.ends_at, other.ends_at].contains(&winner.ends_at));
    assert!(matches!(
        store.reserve(&request(4, 86400)).await.unwrap(),
        Status::Open { .. }
    ));
    advance(10_000_000).await;
    publish(Schedule {
        period_id: 2026 * 100 + 11,
        starts_at: start + 10_000_000,
        ends_at: start + 11_000_000,
        ..may
    })
    .await
    .unwrap();
    assert!(matches!(
        store.reserve(&request(5, 10_086_400)).await.unwrap(),
        Status::Open { .. }
    ));
}

#[tokio::test]
async fn scheduled_memory() {
    let store = MemoryStore::default();
    let start = 1_800_000_000;
    store.advance(Duration::from_secs(start)).unwrap();
    trace(
        &store,
        start,
        async |seconds| store.advance(Duration::from_secs(seconds)).unwrap(),
        async || store.schedule(42).unwrap(),
    )
    .await;
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
async fn scheduled_redis() {
    use calcugator::redis::{RedisConfig, RedisStore};
    let url = std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap();
    let namespace = format!("schedule_{}", rand::random::<u64>());
    let store = RedisStore::new(RedisConfig {
        url: &url,
        namespace: &namespace,
    })
    .unwrap();
    let mut conn = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let mut start = store.issue(0).await.unwrap().issued_ms / 1000 + 60;
    let initial = start;
    let mut advance = async |seconds: u64| {
        start += seconds;
        redis::cmd("SET")
            .arg(format!("calcugator:{{{namespace}}}:v1:clock"))
            .arg(start * 1000)
            .query_async::<()>(&mut conn)
            .await
            .unwrap();
    };
    advance(0).await;
    trace(&store, initial, advance, async || {
        store.schedule(42).await.unwrap()
    })
    .await;
}

#[cfg(feature = "calendar")]
mod automatic {
    use super::*;
    use calcugator::Calendar;

    #[test]
    fn calendar_vectors() {
        type Row = (String, String, String, u32, u64, u64);
        let rows: Vec<Row> = serde_json::from_str(include_str!("../spec/calendar.json")).unwrap();
        for (day, period, zone, id, start, end) in rows {
            let calendar = match period.as_str() {
                "day" => Calendar::daily(&zone),
                "week" => Calendar::weekly(&zone),
                "month" => Calendar::monthly(&zone),
                "year" => Calendar::yearly(&zone),
                _ => panic!("invalid period"),
            }
            .unwrap();
            for second in [start, end - 1] {
                let s = calendar.window_at(second).unwrap();
                assert_eq!(
                    (s.period_id, s.starts_at, s.ends_at),
                    (id, start, end),
                    "{day} {zone}"
                );
                assert_eq!(s.period, period);
                assert_eq!(s.timezone, zone);
            }
            assert!(calendar.window_at(end).unwrap().period_id > id);
        }
        assert!(Calendar::daily("Unknown/Zone").is_err());
        assert!(
            Calendar::daily("UTC")
                .unwrap()
                .with_tolerance(Duration::from_millis(1))
                .is_err()
        );
    }

    fn request(at: u64, nonce: u128) -> Request<Key> {
        Request {
            id: ReservationId {
                issued_ms: at * 1000,
                nonce,
            },
            ttl: Duration::from_secs(30),
            amounts: BTreeMap::from([(Key(0), 1)]),
            configs: BTreeMap::new(),
        }
    }

    #[tokio::test]
    async fn local_expiry_before_publisher_midnight() {
        let calendar = Calendar::daily("Europe/Copenhagen").unwrap();
        let mut old = calendar.window_at(1_774_738_800).unwrap();
        old.ends_at -= 3600;
        old.tzdb_version = "other".into();
        let store = MemoryStore::default().with_calendar(42, calendar).unwrap();
        let at = old.ends_at;
        store.advance(Duration::from_secs(at - 1)).unwrap();
        store.publish_schedule(42, old).unwrap();
        let first = request(at - 1, 1);
        assert!(matches!(
            store.reserve(&first).await,
            Ok(Status::Open { .. })
        ));
        store.advance(Duration::from_secs(1)).unwrap();
        assert!(matches!(
            store.reserve(&first).await,
            Ok(Status::Open { .. })
        ));
        assert_eq!(store.schedule(42).unwrap().unwrap().ends_at, at);
        assert!(matches!(
            store.reserve(&request(at, 2)).await,
            Ok(Status::Open { .. })
        ));
        let new = store.schedule(42).unwrap().unwrap();
        assert_eq!(new.period_id, 20_260_330);
        assert_eq!(new.starts_at, at);
        assert_eq!(new.ends_at, at + 90_000);
    }

    #[cfg(feature = "redis")]
    #[tokio::test]
    #[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
    async fn redis_first_use_and_rollover() {
        use calcugator::redis::{RedisConfig, RedisStore};
        let url = std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap();
        let namespace = format!("autocal_{}", rand::random::<u64>());
        let calendar = Calendar::monthly("Europe/Copenhagen").unwrap();
        let (telemetry, events) = calcugator::Telemetry::channel(32.try_into().unwrap());
        let store = RedisStore::new(RedisConfig {
            url: &url,
            namespace: &namespace,
        })
        .unwrap()
        .with_calendar(42, calendar.clone())
        .with_telemetry(telemetry);
        let mut conn = redis::Client::open(url)
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        let mut clock = async |at: u64| {
            redis::cmd("SET")
                .arg(format!("calcugator:{{{namespace}}}:v1:clock"))
                .arg(at * 1000)
                .query_async::<()>(&mut conn)
                .await
                .unwrap();
        };
        let end = calendar
            .window_at(store.issue(0).await.unwrap().issued_ms / 1000 + 300)
            .unwrap()
            .ends_at;
        clock(end - 1).await;
        let old = request(end - 1, 1);
        assert!(matches!(store.reserve(&old).await, Ok(Status::Open { .. })));
        assert_eq!(store.schedule(42).await.unwrap().unwrap().ends_at, end);
        // An active window needs only the reservation script.
        events.try_iter().for_each(drop);
        let mut other = request(end - 1, 3);
        other.amounts = BTreeMap::from([(Key(1), 1)]);
        assert!(matches!(
            store.reserve(&other).await,
            Ok(Status::Open { .. })
        ));
        let attempts: Vec<_> = events
            .try_iter()
            .filter(|e| e.name == "attempt")
            .map(|e| e.operation)
            .collect();
        assert_eq!(attempts, ["reserve"]);
        clock(end).await;
        let next = request(end, 2);
        assert!(matches!(
            store.reserve(&next).await,
            Ok(Status::Open { .. })
        ));
        assert_eq!(
            store.schedule(42).await.unwrap().unwrap(),
            calendar.window_at(end).unwrap()
        );
        store
            .settle(&old, &BTreeMap::from([(Key(0), 0)]))
            .await
            .unwrap();
        assert_eq!(store.usage(&Key(0)).await.unwrap().available(), 0);
    }
}
