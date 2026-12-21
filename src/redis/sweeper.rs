use super::RedisStore;
use crate::{Capabilities, Error};
use std::{num::NonZeroUsize, time::Duration};
use tokio::time::{sleep, timeout};

/// Work due at one Redis namespace clock instant. Reading this snapshot
/// doesn't process any entries or release capacity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct SweepBacklog {
    /// Namespace clock in Unix milliseconds.
    pub as_of_ms: u64,
    /// Lease deadlines reached but still awaiting a sweep.
    pub expired_leases: u64,
    /// Time since the earliest due deadline. Absent when none are due.
    pub oldest_lease_lag: Option<Duration>,
    /// Due receipt, idle bucket and grant cleanup entries.
    pub cleanup_due: u64,
    /// Time since the earliest due cleanup. Absent when none are due.
    pub oldest_cleanup_lag: Option<Duration>,
}

/// Settings for [`RedisStore::run_sweeper`].
#[derive(Clone, Copy, Debug)]
pub struct SweeperConfig {
    /// Maximum records per call. Redis caps this at 256.
    pub batch_size: NonZeroUsize,
    /// Nominal delay after a partial or empty batch. Defaults to one second.
    pub interval: Duration,
    /// Randomize idle and retry delays by up to 20%. Enabled by default.
    /// The first call and full-batch drains remain immediate.
    pub jitter: bool,
    /// Maximum wait for a single call, including connection setup. Defaults to two seconds.
    pub timeout: Duration,
}

impl Default for SweeperConfig {
    fn default() -> Self {
        Self {
            batch_size: NonZeroUsize::new(Capabilities::REDIS.max_sweep).unwrap(),
            interval: Duration::from_secs(1),
            jitter: true,
            timeout: Duration::from_secs(2),
        }
    }
}

fn retry_delay(previous: Duration) -> Duration {
    (previous * 2).clamp(Duration::from_millis(100), Duration::from_secs(5))
}

impl SweeperConfig {
    fn delay(self, base: Duration, max_percent: u32) -> Duration {
        if self.jitter {
            // Validated durations are whole milliseconds, so 1% is exact.
            (base / 100) * rand::random_range(80..=max_percent)
        } else {
            base
        }
    }
}

impl RedisStore {
    /// Count overdue leases and maintenance entries in one script call.
    /// Poll independently of the sweep loop, even if the driver has stopped.
    ///
    /// # Errors
    /// Returns a transport or backend error if the snapshot can't be read.
    pub async fn sweep_backlog(&self) -> Result<SweepBacklog, Error> {
        let (code, as_of_ms, (expired_leases, lease_ms, cleanup_due, cleanup_ms)): (
            String,
            u64,
            (u64, u64, u64, u64),
        ) = self.invoke(["backlog", "", "", "", "", ""]).await?;
        if code != "backlog" {
            return Err(Error::Backend);
        }
        Ok(SweepBacklog {
            as_of_ms,
            expired_leases,
            oldest_lease_lag: (expired_leases > 0).then_some(Duration::from_millis(lease_ms)),
            cleanup_due,
            oldest_cleanup_lag: (cleanup_due > 0).then_some(Duration::from_millis(cleanup_ms)),
        })
    }

    /// Sweep immediately and keep processing full batches until caught up.
    /// Run this future independently of workers on a Tokio runtime with time enabled.
    /// Signal shutdown by completing `shutdown`. An active call finishes or times
    /// out before the driver exits. No task is spawned internally.
    ///
    /// Transport failures and timeouts use exponential backoff starting at
    /// 100 ms. Retry waits are capped at five seconds after jitter. Any
    /// successful batch resets the backoff.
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
                        config.delay(config.interval, 120)
                    };
                }
                Err(Error::Unavailable | Error::Overloaded) => {
                    backoff = retry_delay(backoff);
                    // Draw from a narrower range at the cap to avoid
                    // synchronizing retries by rounding them all down to 5s.
                    let max_percent = if backoff == Duration::from_secs(5) {
                        100
                    } else {
                        120
                    };
                    delay = config.delay(backoff, max_percent);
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
    fn idle_jitter_is_bounded_and_optional() {
        let config = SweeperConfig::default();
        assert!(config.jitter);
        for ms in [1, 1000, u64::from(u32::MAX)] {
            let base = Duration::from_millis(ms);
            let fixed = SweeperConfig {
                jitter: false,
                ..config
            };
            assert_eq!(fixed.delay(base, 120), base);
            let range = Duration::from_micros(ms * 800)..=Duration::from_micros(ms * 1200);
            for _ in 0..128 {
                assert!(range.contains(&config.delay(base, 120)));
            }
        }
    }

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
