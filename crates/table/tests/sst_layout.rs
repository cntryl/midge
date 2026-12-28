#[path = "fixtures/layout.rs"]
mod layout;

use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::types::KeyState;
use layout::{key, Fixture, KEYS};

#[test]
fn should_preserve_probe_results_after_eviction_and_reopen_with_the_layout_fixture() {
    for page in [8, 16, 32, 64] {
        check_eviction(page * 1024);
    }
}

fn check_eviction(page: usize) {
    // Arrange
    let fixture = Fixture::new(page);
    let budget = ResourceBudget::new(384 * 1024 + page * 4);
    let control = fixture.open(false);
    assert!(fixture.size(true) > budget.limit() as u64);
    assert!(control.metadata_bytes() > 0);

    // Act
    for _ in 0..2 {
        let reader = fixture.with_budget(budget.clone());
        let first = reader.get(&fixture.probes[0], u64::MAX, 0).unwrap();
        for probe in &fixture.probes {
            let state = reader.get(probe, u64::MAX, 0).unwrap();
            assert_eq!(state, control.get(probe, u64::MAX).0);
        }
        let (_, before, decoded) = reader.read_counts();
        let again = reader.get(&fixture.probes[0], u64::MAX, 0).unwrap();

        // Assert
        assert_eq!(first, again);
        assert!(
            reader.read_counts().1 > before,
            "dispersed reads must evict"
        );
        assert!(decoded > budget.limit() as u64);
        assert!(matches!(
            reader.get(&fixture.history, 1, 0).unwrap(),
            KeyState::Value(_, 1, ..)
        ));
        assert_eq!(
            reader.get(&key(KEYS * 2 + 1), 9, 20).unwrap(),
            KeyState::Tombstone(9)
        );
        assert_eq!(
            reader.get(&key(KEYS * 2 + 2), 9, 20).unwrap(),
            KeyState::Tombstone(8)
        );
        drop((reader, first, again));
        assert_eq!(budget.used(), 0);
    }
}
