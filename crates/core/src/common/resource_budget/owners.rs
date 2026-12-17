//! Opt-in diagnostics for a shared pool. Bind categories before handing out
//! child budgets. The counters are observational and never govern admission.

use super::{Arc, AtomicU64, AtomicUsize, OnceLock, Ordering, ResourceBudget};
use std::time::Instant;

const OVERFLOW: u8 = 8;

#[derive(Debug, Default)]
struct Slot {
    name: OnceLock<&'static str>,
    bytes: AtomicUsize,
    since_ms: AtomicU64,
}

#[derive(Debug)]
pub(super) struct Owners {
    start: Instant,
    slots: [Slot; OVERFLOW as usize + 1],
}

impl Owners {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            slots: std::array::from_fn(|_| Slot::default()),
        }
    }

    fn register(&self, name: &'static str) -> u8 {
        if name.len() <= 64 {
            for index in 0..OVERFLOW {
                if *self.slots[usize::from(index)].name.get_or_init(|| name) == name {
                    return index;
                }
            }
        }
        OVERFLOW
    }

    fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

/// Live bytes and the length of this category's current nonempty interval.
#[doc(hidden)]
#[derive(Debug)]
pub struct ReservationOwner {
    pub name: &'static str,
    pub bytes: usize,
    pub busy_ms: u64,
}

impl ResourceBudget {
    /// Tag this handle and its future children. All tagged handles for this
    /// pool share a fixed table, even when provider callbacks outlive callers.
    #[doc(hidden)]
    #[must_use]
    pub fn with_owner(mut self, name: &'static str) -> Self {
        let owners = self.inner.owners.get_or_init(|| Arc::new(Owners::new()));
        self.owner = Some(owners.register(name));
        self
    }

    /// A bounded, best-effort snapshot. Concurrent reservations may change
    /// between sampling the pool total and the individual categories.
    #[doc(hidden)]
    #[must_use]
    pub fn reservation_owners(&self) -> Vec<ReservationOwner> {
        let Some(owners) = self.inner.owners.get() else {
            return Vec::new();
        };
        let now = owners.elapsed_ms();
        owners
            .slots
            .iter()
            .filter_map(|slot| {
                let bytes = slot.bytes.load(Ordering::Relaxed);
                (bytes != 0).then(|| ReservationOwner {
                    name: slot.name.get().copied().unwrap_or("other"),
                    bytes,
                    busy_ms: now.saturating_sub(slot.since_ms.load(Ordering::Relaxed)),
                })
            })
            .collect()
    }

    pub(super) fn attribute(&self, bytes: usize) {
        if let Some((index, owners)) = self.tracked_owner() {
            let slot = &owners.slots[usize::from(index)];
            if bytes != 0 && slot.bytes.fetch_add(bytes, Ordering::Relaxed) == 0 {
                slot.since_ms.store(owners.elapsed_ms(), Ordering::Relaxed);
            }
        }
    }

    pub(super) fn unattribute(&self, bytes: usize) {
        if let Some((index, owners)) = self.tracked_owner() {
            owners.slots[usize::from(index)]
                .bytes
                .fetch_sub(bytes, Ordering::Relaxed);
        }
    }

    fn tracked_owner(&self) -> Option<(u8, &Owners)> {
        let index = self.owner?;
        Some((index, self.inner.owners.get()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_preserve_owner_totals_when_transferring_and_lending_charges() {
        // Arrange
        let root = ResourceBudget::new(100);
        let pool = root.child(90).with_owner("catalog");
        let upload = pool.clone().with_owner("upload");
        let mut source = pool.reserve(40, "source").unwrap();
        let mut target = upload.reserve(10, "target").unwrap();

        // Act
        target.merge(source.split(15).unwrap()).unwrap();
        target.resize(20, "shrink").unwrap();
        let credit = Arc::new(source);
        let callback = Arc::new(
            upload
                .reserve_with_shared_credit(60, &credit, "callback")
                .unwrap(),
        );
        let mut proof = callback.reserve_related(5, "proof").unwrap();
        assert!(proof.resize(20, "refused growth").is_err());
        drop(credit);

        // Assert
        let owners = pool.reservation_owners();
        assert_eq!(owners.len(), 2);
        assert_eq!((owners[0].name, owners[0].bytes), ("catalog", 25));
        assert_eq!((owners[1].name, owners[1].bytes), ("upload", 60));
        assert_eq!(root.used(), 85);
        assert_eq!(pool.used(), 85);
        drop(callback);
        assert_eq!(pool.reservation_owners().len(), 1);
        assert_eq!(pool.reservation_owners()[0].bytes, 25);
        drop((proof, target));
        assert!(pool.reservation_owners().is_empty());
        assert_eq!(root.used(), 0);
    }

    #[test]
    fn should_bound_owner_categories_when_new_labels_exceed_available_slots() {
        // Arrange
        let pool = ResourceBudget::new(100);
        let names = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"];

        // Act
        let held = names.map(|name| pool.clone().with_owner(name).reserve(2, name).unwrap());
        let owners = pool.reservation_owners();

        // Assert
        assert_eq!(owners.len(), 9);
        assert_eq!(
            owners.iter().map(|owner| owner.bytes).sum::<usize>(),
            pool.used()
        );
        assert_eq!((owners[8].name, owners[8].bytes), ("other", 4));
        drop(held);
        assert!(pool.reservation_owners().is_empty());
    }

    #[test]
    fn should_distinguish_idle_capacity_when_an_occupied_child_hides_parent_headroom() {
        // Arrange
        let root = ResourceBudget::new(100);
        let pool = root
            .child_with_parent_headroom(95, 30)
            .with_owner("maintenance");
        let worker = pool.child(90);
        let held = worker.reserve(25, "retained").unwrap();

        // Act
        let oversized = worker
            .reserve_with_capacity_check(71, "upload")
            .unwrap_err();
        let temporary = worker
            .reserve_with_capacity_check(70, "upload")
            .unwrap_err();

        // Assert
        assert!(ResourceBudget::is_capacity_refusal(&oversized));
        assert!(!ResourceBudget::is_capacity_refusal(&temporary));
        assert_eq!([root.used(), pool.used(), worker.used()], [25; 3]);
        assert_eq!(pool.reservation_owners()[0].bytes, 25);
        drop(held);
        assert!(worker.reserve_with_capacity_check(70, "upload").is_ok());
        assert!(ResourceBudget::is_capacity_refusal(
            &worker
                .reserve_with_capacity_check(71, "upload")
                .unwrap_err()
        ));
        assert_eq!([root.used(), pool.used(), worker.used()], [0; 3]);
        assert!(pool.reservation_owners().is_empty());
    }
}
