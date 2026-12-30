//! Monotonic clock abstraction supporting real-time and deterministic virtual-time testing.
//!
//! Avoids flaky wall-clock sleeps in concurrency and debounce tests by allowing callers
//! to supply a [`ManualClock`] alongside the default [`SystemClock`].

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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
