//! The wall clock a lease stamps its records with and judges another
//! holder's expiry by (#835).
//!
//! Production reads the system clock directly, at full precision. Tests may
//! inject a clock to take a lease over without waiting out its TTL: advancing
//! the clock a new process reads makes the old holder's record stale to it,
//! and it acquires the next epoch through the normal path. The old holder's
//! local validity is monotonic and does not follow the injected clock, but a
//! provider lease judges its own document's expiry by this clock when it
//! renews or publishes.

use cntryl_midge_core::common::time::Clock;
use std::sync::Arc;
use time::UtcDateTime;

#[derive(Clone, Default)]
pub struct LeaseClock(Option<Arc<dyn Clock>>);

impl std::fmt::Debug for LeaseClock {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(if self.0.is_some() {
            "LeaseClock(injected)"
        } else {
            "LeaseClock(system)"
        })
    }
}

impl LeaseClock {
    /// Use the lease's configured time source for a selected cloud writer.
    #[must_use]
    pub fn into_clock(self) -> Arc<dyn Clock> {
        self.0
            .unwrap_or_else(|| Arc::new(cntryl_midge_core::common::time::SystemClock))
    }

    /// A lease clock that reads `clock`, in milliseconds.
    #[cfg(any(feature = "internal-testing", feature = "failpoints"))]
    pub fn injected(clock: Arc<dyn Clock>) -> Self {
        Self(Some(clock))
    }

    /// Read the lease wall clock at its full available precision.
    #[must_use]
    pub fn now(&self) -> UtcDateTime {
        match &self.0 {
            None => UtcDateTime::now(),
            Some(clock) => {
                UtcDateTime::from_unix_timestamp_nanos(i128::from(clock.now_millis()) * 1_000_000)
                    .expect("an injected lease clock reads a representable time")
            }
        }
    }

    /// Millisecond precision for the handoff record, using the same lease clock.
    #[must_use]
    pub fn now_millis(&self) -> i64 {
        i64::try_from(self.now().unix_timestamp_nanos().div_euclid(1_000_000))
            .expect("calendar timestamps fit in signed milliseconds")
    }
}
