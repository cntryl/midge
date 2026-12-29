//! Sequence reservations (#843).
//!
//! Every sequence the engine hands out lies at or below the reservation the
//! selected root made durable. A process that crashes
//! after handing out sequences it never wrote, or whose unsynced records a
//! power loss drops, leaves the reservation behind, and the next process
//! starts above it, so no sequence is ever handed out twice.
//!
//! This module is pure: callers persist reservations in the root.

use std::ops::RangeInclusive;

/// How far past the latest allocation one reservation reaches.
pub const RESERVATION_BLOCK: u64 = 1 << 20;

/// What allocating `count` sequences after `last` needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Allocation {
    /// The reservation covers these sequences; they may be handed out.
    Ready(RangeInclusive<u64>),
    /// The reservation must first reach `through`.
    NeedsReservation { through: u64 },
}

/// Allocate `count` (at least one) sequences after `last` under the
/// reservation `reserved_through`. `None` when the sequence space is
/// exhausted. `u64::MAX` is the persisted dropped-family sentinel, so
/// `u64::MAX - 1` is the last sequence a live family may use.
#[must_use]
pub fn allocate(last: u64, reserved_through: u64, count: u64) -> Option<Allocation> {
    let first = last.checked_add(1)?;
    let end = last.checked_add(count.max(1))?;
    if end == u64::MAX {
        return None;
    }
    Some(if end <= reserved_through {
        Allocation::Ready(first..=end)
    } else {
        Allocation::NeedsReservation { through: end }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_require_reservation_when_allocation_passes_reserved_through() {
        // Arrange
        let (last, reserved) = (10, 12);

        // Act
        let within = allocate(last, reserved, 2);
        let past = allocate(last, reserved, 3);

        // Assert
        assert_eq!(within, Some(Allocation::Ready(11..=12)));
        assert_eq!(past, Some(Allocation::NeedsReservation { through: 13 }));
    }

    #[test]
    fn should_report_exhaustion_when_sequence_space_runs_out() {
        // Arrange
        let last = u64::MAX - 1;

        // Act
        let allocation = allocate(last, u64::MAX, 2);

        // Assert
        assert_eq!(allocation, None);
    }

    #[test]
    fn should_refuse_allocation_when_it_would_use_the_dropped_family_sentinel() {
        // Arrange
        let last = u64::MAX - 1;

        // Act
        let allocation = allocate(last, u64::MAX, 1);

        // Assert
        assert_eq!(allocation, None);
    }

    #[test]
    fn should_allocate_the_last_live_sequence_when_it_precedes_the_dropped_sentinel() {
        // Arrange
        let last = u64::MAX - 2;

        // Act
        let allocation = allocate(last, u64::MAX, 1);

        // Assert
        assert_eq!(
            allocation,
            Some(Allocation::Ready((u64::MAX - 1)..=(u64::MAX - 1)))
        );
    }
}
