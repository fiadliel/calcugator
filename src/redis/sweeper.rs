use super::RedisStore;
use crate::{Capabilities, Error};
use std::{num::NonZeroUsize, time::Duration};
use tokio::time::{sleep, timeout};

/// Settings for [`RedisStore::run_sweeper`].
#[derive(Clone, Copy, Debug)]
pub struct SweeperConfig {
    /// Maximum records per call. Redis caps this at 256.
    pub batch_size: NonZeroUsize,
    /// Delay after a partial or empty batch. Defaults to one second.
    pub interval: Duration,
    /// Maximum wait for a single call, including connection setup. Defaults to two seconds.
    pub timeout: Duration,
}

impl Default for SweeperConfig {
    fn default() -> Self {
        Self {
            batch_size: NonZeroUsize::new(Capabilities::REDIS.max_sweep).unwrap(),
            interval: Duration::from_secs(1),
            timeout: Duration::from_secs(2),
        }
    }
}

fn retry_delay(previous: Duration) -> Duration {
    (previous * 2).clamp(Duration::from_millis(100), Duration::from_secs(5))
}

impl RedisStore {
    /// Sweep immediately and keep processing full batches until caught up.
    /// Run this future independently of workers on a Tokio runtime with time enabled.
    /// Signal shutdown by completing `shutdown`. An active call finishes or times
    /// out before the driver exits. No task is spawned internally.
    ///
    /// Transport failures and timeouts delay the next attempt by 100 ms,
    /// doubling up to five seconds. Any successful batch resets the delay.
    ///
    /// # Errors
    /// Returns [`Error::InvalidDuration`] for an interval or timeout outside
    /// 1 through 4,294,967,295 whole milliseconds. Propagates nontransport errors.
    pub async fn run_sweeper(
        &self,
        config: SweeperConfig,
        shutdown: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        crate::leases::validate_ttl(config.interval)?;
        crate::leases::validate_ttl(config.timeout)?;
        let limit = config.batch_size.get().min(Capabilities::REDIS.max_sweep);
        let mut backoff = Duration::ZERO;
        let mut delay = Duration::ZERO;
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                biased;
                () = &mut shutdown => return Ok(()),
                () = async {
                    if delay.is_zero() {
                        tokio::task::yield_now().await;
                    } else {
                        sleep(delay).await;
                    }
                } => {}
            }
            let start = self.telemetry.start();
            let result = timeout(config.timeout, self.sweep(config.batch_size))
                .await
                .unwrap_or_else(|_| {
                    // The cancelled invoke future cannot emit its own attempt.
                    self.telemetry.attempt("sweep", start);
                    self.telemetry.failure("sweep", "unavailable");
                    Err(Error::Unavailable)
                });
            match result {
                Ok(count) => {
                    backoff = Duration::ZERO;
                    delay = if count == limit {
                        Duration::ZERO
                    } else {
                        config.interval
                    };
                }
                Err(Error::Unavailable) => {
                    backoff = retry_delay(backoff);
                    delay = backoff;
                }
                Err(error) => return Err(error),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::redis::RedisConfig;

    #[test]
    fn retries_are_bounded() {
        let mut delay = Duration::ZERO;
        for ms in [100, 200, 400, 800, 1600, 3200, 5000, 5000] {
            delay = retry_delay(delay);
            assert_eq!(delay, Duration::from_millis(ms));
        }
    }

    #[tokio::test]
    async fn validation_and_shutdown_precede_connection() {
        let store = RedisStore::new(RedisConfig {
            url: "redis://127.0.0.1:1/",
            namespace: "unused",
        })
        .unwrap();
        let config = SweeperConfig::default();
        for invalid in [
            SweeperConfig {
                interval: Duration::ZERO,
                ..config
            },
            SweeperConfig {
                timeout: Duration::from_nanos(1),
                ..config
            },
        ] {
            assert_eq!(
                store.run_sweeper(invalid, async {}).await,
                Err(Error::InvalidDuration)
            );
        }
        assert_eq!(store.run_sweeper(config, async {}).await, Ok(()));
    }
}
