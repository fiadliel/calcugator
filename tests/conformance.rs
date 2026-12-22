//! Run the portable contract against the public stores. See docs/development/conformance.md.
use calcugator::Telemetry;
include!("../spec/conformance.rs");

#[tokio::test]
async fn memory_contract() {
    let suite = suite();
    for scenario in suite.scenarios {
        let (telemetry, events) = Telemetry::channel(128.try_into().unwrap());
        scenario
            .run(
                Arc::new(MemoryStore::default().with_telemetry(telemetry)),
                suite.epoch_ms,
                Some(events),
            )
            .await;
    }
}

#[cfg(feature = "redis")]
mod shared {
    use super::*;
    use calcugator::redis::{RedisConfig, RedisKey, RedisStore};

    impl RedisKey for Key {
        fn redis_key(&self) -> String {
            self.0.clone()
        }
    }

    struct Redis {
        store: Arc<RedisStore>,
        conn: redis::aio::MultiplexedConnection,
        clock: String,
        now: u64,
    }

    impl Fixture for Redis {
        type Store = RedisStore;
        async fn admin(&self, scenario: &Scenario, op: &Operation) -> Value {
            scenario.admin(self.store.as_ref(), op).await
        }
        fn store(&self) -> &Arc<RedisStore> {
            &self.store
        }
        async fn advance(&mut self, ms: u64) {
            self.now += ms;
            // Only the disposable namespace clock moves. Never change server time.
            redis::cmd("SET")
                .arg(&self.clock)
                .arg(self.now)
                .query_async::<()>(&mut self.conn)
                .await
                .unwrap();
            assert_eq!(self.store.issue(0).await.unwrap().issued_ms, self.now);
        }
        async fn usage(&self, key: &Key) -> Usage {
            self.store.usage(key).await.unwrap()
        }
    }

    #[tokio::test]
    #[ignore = "requires disposable CALCUGATOR_TEST_REDIS_URL"]
    async fn redis_contract() {
        let url = std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap();
        let conn = redis::Client::open(url.as_str())
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        let suite = suite();
        for scenario in suite.scenarios {
            let namespace = format!("contract_{}", rand::random::<u128>());
            let store = RedisStore::new(RedisConfig {
                url: &url,
                namespace: &namespace,
            })
            .unwrap();
            let (telemetry, events) = Telemetry::channel(128.try_into().unwrap());
            let fixture = Redis {
                store: Arc::new(store.with_telemetry(telemetry)),
                conn: conn.clone(),
                clock: format!("calcugator:{{{namespace}}}:v1:clock"),
                now: 0,
            };
            scenario.run(fixture, suite.epoch_ms, Some(events)).await;
        }
    }
}

#[cfg(feature = "postgres")]
#[path = "conformance/postgres.rs"]
mod postgres;
