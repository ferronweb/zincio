//! A small `time` utility module for `zincio`.
//!
//! This module provides:
//! - `Sleep`: a Future that completes after a duration.
//! - `Interval`: a convenience type with a `tick().await` method to await periodic ticks.
//! - `timeout`: a function / `Timeout` future that races a future against a timeout.
//!
//! Implementation notes:
//! - The runtime's `Timer` driver (in `crate::timer`) is accessed through
//!   `crate::executor::current_timer()` which returns an `Rc<Timer>` when called
//!   from inside a runtime. Calling these time utilities outside a runtime will
//!   panic (matching the library's general behavior for runtime-only APIs).
//! - The `Timer` driver accepts a `Waker` and returns an optional `TimerHandle`.
//!   We store the `TimerHandle` and cancel it if the Sleep is dropped before firing.

mod interval;
mod sleep;
mod timeout;

// Re-export public types and functions
pub use interval::{Interval, MissedTickBehavior};
pub use sleep::{Sleep, ZeroBehavior};
pub use timeout::{timeout, Timeout, TimeoutError};

/// Convenience builder: returns a `Sleep` future.
#[inline]
#[must_use]
pub fn sleep(duration: std::time::Duration) -> Sleep {
    Sleep::new(duration)
}

/// Convenience builder allowing zero-behavior control for tiny durations.
#[inline]
#[must_use]
pub fn sleep_with_zero_behavior(duration: std::time::Duration, behavior: ZeroBehavior) -> Sleep {
    Sleep::new_with_zero_behavior(duration, behavior)
}

/// Convenience builder: returns an `Interval`.
#[inline]
#[must_use]
pub fn interval(period: std::time::Duration) -> Interval {
    Interval::new(period)
}

/// Convenience builder: returns a `Sleep` that completes at the provided absolute `Instant`.
#[inline]
#[must_use]
pub fn sleep_until(deadline: std::time::Instant) -> Sleep {
    Sleep::sleep_until(deadline)
}

/// Convenience async function that awaits `future` but returns an error if it
/// does not complete before the absolute `deadline` Instant.
///
/// # Errors
/// Returns an error if `future` does not complete before `deadline`.
#[inline]
pub async fn timeout_at<T>(
    deadline: std::time::Instant,
    future: impl std::future::Future<Output = T>,
) -> Result<T, TimeoutError> {
    let dur = deadline.saturating_duration_since(std::time::Instant::now());
    timeout(dur, future).await
}

/// Convenience builder: returns an `Interval` with the first tick scheduled to
/// complete at `first_tick_instant` and subsequent ticks every `period`.
#[inline]
#[must_use]
pub fn interval_at(
    first_tick_instant: std::time::Instant,
    period: std::time::Duration,
) -> Interval {
    let mut iv = Interval::new(period);
    iv.next_deadline = Some(first_tick_instant);
    iv
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::driver::AnyDriver;
    use std::time::{Duration, Instant};

    #[test]
    fn timeout_expires() {
        let rt = crate::executor::Runtime::new(AnyDriver::new_mock());
        let res = rt.block_on(async {
            let never = async {
                futures_util::future::pending::<()>().await;
            };
            timeout(Duration::from_millis(1), never).await
        });
        assert!(res.is_err());
    }

    #[test]
    fn timeout_expires_around_work_that_keeps_waking_its_task() {
        let rt = crate::executor::Runtime::new(AnyDriver::new_mock());
        let start = Instant::now();
        let res = rt.block_on(async move {
            let busy = std::future::poll_fn(move |cx| {
                assert!(start.elapsed() < Duration::from_secs(1));
                cx.waker().wake_by_ref();
                std::task::Poll::<()>::Pending
            });
            timeout(Duration::from_millis(20), busy).await
        });
        assert!(res.is_err());
    }

    #[test]
    fn a_sleep_polled_again_wakes_its_new_task() {
        use std::{future::Future, pin::pin, task::Poll};

        let rt = crate::executor::Runtime::new(AnyDriver::new_mock());
        rt.block_on(async {
            let mut sleep = pin!(sleep(Duration::from_millis(5)));
            let mut other = std::task::Context::from_waker(std::task::Waker::noop());
            assert_eq!(sleep.as_mut().poll(&mut other), Poll::Pending);
            sleep.await;
        });
    }

    #[test]
    fn timeout_succeeds_if_future_completes() {
        let rt = crate::executor::Runtime::new(AnyDriver::new_mock());
        let res = rt.block_on(async { timeout(Duration::from_secs(1), async { 123usize }).await });
        assert_eq!(res, Ok(123usize));
    }

    #[test]
    fn interval_catchup_returns_multiple() {
        let rt = crate::executor::Runtime::new(AnyDriver::new_mock());
        rt.block_on(async {
            let mut interval = Interval::new(Duration::from_millis(1));
            interval.set_missed_tick_behavior(MissedTickBehavior::CatchUp);
            // Initialise baseline
            let _ = interval.tick().await;
            // Artificially push next_deadline into the past to simulate missed ticks
            interval.next_deadline = Some(
                Instant::now()
                    .checked_sub(Duration::from_millis(10))
                    .unwrap(),
            );
            let missed = interval.tick().await;
            assert!(missed >= 10); // - at least 10 ticks per 1 ms
        });
    }
}
