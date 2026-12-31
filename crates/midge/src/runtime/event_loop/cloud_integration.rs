//! Seal and acknowledge cloud WAL segments.

use super::EventLoop;
use std::convert::TryFrom;

mod ack;
pub(super) mod sealing;

impl EventLoop {
    pub(super) fn elapsed_micros_to_u64(duration: std::time::Duration) -> u64 {
        u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
    }
}
