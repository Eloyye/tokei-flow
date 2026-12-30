//! Monotonic clock abstraction supporting real-time and deterministic virtual-time testing.
//!
//! Avoids flaky wall-clock sleeps in concurrency and debounce tests by allowing callers
//! to supply a [`ManualClock`] alongside the default [`SystemClock`].

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Monotonic clock returning elapsed [`Duration`] since an arbitrary origin.
pub trait Clock: fmt::Debug + Send + Sync + 'static {
    /// Current monotonic timestamp.
    fn now(&self) -> Duration;

    /// Returns `true` when time only advances explicitly via caller control
    /// (such as [`ManualClock::advance`]).
    fn is_manual(&self) -> bool {
        false
    }
}

/// Real-time monotonic clock backed by [`std::time::Instant`].
#[derive(Debug)]
pub struct SystemClock {
    origin: Instant,
}

impl SystemClock {
    /// Construct a new [`SystemClock`] starting at the current instant.
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for SystemClock {
    fn now(&self) -> Duration {
        self.origin.elapsed()
    }
}

/// Clock for approval expiry, expressed as time since the Unix epoch.
///
/// It takes the later of monotonic and wall-clock progress. Time spent suspended counts, and
/// setting the system clock back never extends an approval.
#[derive(Debug)]
pub struct ExpiryClock {
    last: Mutex<(Instant, Duration)>,
}

impl ExpiryClock {
    /// Start from the current wall-clock time.
    pub fn new() -> Self {
        Self {
            last: Mutex::new((Instant::now(), wall_time())),
        }
    }

    fn advance(&self, instant: Instant, wall: Duration) -> Duration {
        let mut last = self
            .last
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let monotonic = last
            .1
            .saturating_add(instant.saturating_duration_since(last.0));
        let now = monotonic.max(wall);
        *last = (instant.max(last.0), now);
        now
    }
}

fn wall_time() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

impl Default for ExpiryClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for ExpiryClock {
    fn now(&self) -> Duration {
        self.advance(Instant::now(), wall_time())
    }
}

/// Deterministic, manually controlled virtual clock for reproducible tests.
#[derive(Clone, Debug)]
pub struct ManualClock {
    current: Arc<Mutex<Duration>>,
}

impl ManualClock {
    /// Construct a [`ManualClock`] initialized to `Duration::ZERO`.
    pub fn new() -> Self {
        Self {
            current: Arc::new(Mutex::new(Duration::ZERO)),
        }
    }

    /// Advance the virtual clock by `delta` (saturating on overflow) and return the new time.
    pub fn advance(&self, delta: Duration) -> Duration {
        let mut guard = self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = guard.saturating_add(delta);
        *guard
    }

    /// Set the virtual clock to at least `time` (monotonic; never moves backwards).
    pub fn set(&self, time: Duration) -> Duration {
        let mut guard = self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if time > *guard {
            *guard = time;
        }
        *guard
    }
}

impl Default for ManualClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Duration {
        *self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn is_manual(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_clock_counts_suspension_and_ignores_backward_changes() {
        let clock = ExpiryClock::new();
        let (start, wall) = *clock
            .last
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let second = Duration::from_secs(1);
        assert_eq!(clock.advance(start + second, wall), wall + second);
        // Suspended for an hour: only the wall clock moved.
        let resumed = wall + second * 3600;
        assert_eq!(clock.advance(start + second, resumed), resumed);
        // Clock set back: monotonic time still advances.
        assert_eq!(
            clock.advance(start + second * 2, Duration::ZERO),
            resumed + second
        );
        // Out-of-order readings from other threads never go backwards.
        assert_eq!(clock.advance(start, Duration::ZERO), resumed + second);
    }
}
