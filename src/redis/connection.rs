//! One shared connection attempt per generation, including failed attempts.
use crate::Error;
use redis::aio::MultiplexedConnection;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::OnceCell, time::Instant};

const INITIAL: Duration = Duration::from_millis(20);
const MAXIMUM: Duration = Duration::from_millis(200);

#[derive(Default)]
pub(super) struct Connections {
    current: Mutex<Arc<Generation>>,
}

#[derive(Default)]
pub(super) struct Generation {
    result: OnceCell<Result<MultiplexedConnection, Error>>,
    retry_at: Option<Instant>,
    delay: Duration,
    reconnect: bool,
}

impl Generation {
    fn retry(&self) -> Self {
        let delay = (self.delay * 2).clamp(INITIAL, MAXIMUM);
        Self {
            reconnect: true,
            retry_at: Some(Instant::now() + delay),
            delay,
            result: OnceCell::new(),
        }
    }
}

impl Connections {
    pub(super) async fn acquire(
        &self,
        events: &crate::Telemetry,
        connect: impl AsyncFnOnce() -> Result<MultiplexedConnection, Error>,
    ) -> Result<(Arc<Generation>, MultiplexedConnection), Error> {
        let generation = self.current.lock().map_err(|_| Error::Internal)?.clone();
        // Waiters share both the timer and the handshake. If the initializer
        // is cancelled, OnceCell lets another waiter finish the attempt.
        let result = generation
            .result
            .get_or_init(|| async {
                let start = events.start();
                if let Some(at) = generation.retry_at
                    && at > Instant::now()
                {
                    tokio::time::sleep_until(at).await;
                }
                let result = connect().await;
                events.connection(generation.reconnect, start, result.as_ref().err());
                result
            })
            .await
            .clone();
        match result {
            Ok(connection) => Ok((generation, connection)),
            Err(error) => {
                self.replace(&generation, Generation::retry);
                Err(error)
            }
        }
    }

    pub(super) fn invalidate(&self, failed: &Arc<Generation>) {
        // An established connection broke. Allow an immediate reconnect.
        self.replace(failed, |_| Generation {
            reconnect: true,
            ..Generation::default()
        });
    }

    fn replace(&self, failed: &Arc<Generation>, next: impl FnOnce(&Generation) -> Generation) {
        let mut current = self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if Arc::ptr_eq(&current, failed) {
            *current = Arc::new(next(failed));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{future::join_all, poll};
    use std::{cell::Cell, future::pending};

    #[test]
    fn backoff_doubles_and_stops_at_the_cap() {
        let mut generation = Generation::default();
        for ms in [20, 40, 80, 160, 200, 200] {
            generation = generation.retry();
            assert_eq!(generation.delay, Duration::from_millis(ms));
        }
    }

    #[tokio::test]
    async fn concurrent_callers_share_a_failed_attempt_and_its_backoff() {
        let cache = Connections::default();
        let calls = Cell::new(0);
        let (events, rx) = crate::Telemetry::channel(2.try_into().unwrap());
        let connect = async || {
            calls.set(calls.get() + 1);
            tokio::task::yield_now().await;
            Err(Error::Unavailable)
        };
        let start = Instant::now();
        for wave in 1..=2 {
            let results = join_all((0..32).map(|_| cache.acquire(&events, &connect))).await;
            assert!(results.iter().all(|r| matches!(r, Err(Error::Unavailable))));
            assert_eq!(calls.get(), wave);
        }
        assert!(start.elapsed() >= INITIAL);
        assert_eq!(rx.try_recv().unwrap().operation, "connect");
        let retry = rx.try_recv().unwrap();
        assert_eq!(retry.operation, "reconnect");
        assert_eq!(retry.reason, Some("unavailable"));
        assert!(retry.elapsed.is_some());
        assert_eq!(events.dropped(), 0);
    }

    #[tokio::test]
    async fn cancellation_releases_waiters_and_late_errors_leave_the_replacement_alone() {
        let cache = Connections::default();
        let events = crate::Telemetry::default();
        let old = cache.current.lock().unwrap().clone();
        let mut first = Box::pin(cache.acquire(&events, async || pending().await));
        assert!(poll!(&mut first).is_pending());
        let mut second = Box::pin(cache.acquire(&events, async || Err(Error::Unavailable)));
        assert!(poll!(&mut second).is_pending());
        drop(first);
        assert!(matches!(second.await, Err(Error::Unavailable)));
        let replacement = cache.current.lock().unwrap().clone();
        assert!(!Arc::ptr_eq(&old, &replacement));
        cache.invalidate(&old);
        assert!(Arc::ptr_eq(&replacement, &cache.current.lock().unwrap()));
        cache.invalidate(&replacement);
        assert!(cache.current.lock().unwrap().retry_at.is_none());
    }
}
