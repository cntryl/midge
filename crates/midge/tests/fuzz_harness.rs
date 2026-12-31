//! Recovery fuzz helpers must finish lease-owned teardown between attempts.
#[path = "support/fuzz_recovery.rs"]
mod harness;

use cntryl_midge::{Engine, OpenOptions};
use std::time::Duration;

#[test]
fn should_release_seed_lease_before_returning_to_fuzz_input_mutation() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();

    // Act
    harness::seed_db(directory.path());
    let mut successor = Engine::open(OpenOptions::local(directory.path()).build().unwrap())
        .expect("seed helper must complete teardown before returning");

    // Assert
    successor.shutdown(Duration::from_secs(10)).unwrap();
}

#[test]
fn should_finish_recovery_attempts_before_returning_to_the_next_fuzz_iteration() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let mut engine = Engine::open(OpenOptions::local(directory.path()).build().unwrap()).unwrap();
    engine.shutdown(Duration::from_secs(10)).unwrap();
    drop(engine);
    harness::write_relative(directory.path(), "probe", b"bounded fixture");

    // Act
    harness::exercise_open_and_verify(directory.path());
    let mut successor = Engine::open(OpenOptions::local(directory.path()).build().unwrap())
        .expect("recovery helpers must complete teardown before returning");

    // Assert
    successor.shutdown(Duration::from_secs(10)).unwrap();
}

#[test]
fn should_complete_recovery_when_replaying_the_preserved_intent_timeout_input() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    harness::seed_db(directory.path());
    let name = harness::seed_intents(directory.path());
    let path = directory.path().join(&name);
    let valid = std::fs::read(&path).unwrap();
    let input = include_bytes!("fixtures/fuzz/intent_timeout_18.bin");
    harness::write_relative(directory.path(), &name, input);

    // Act
    let strict = Engine::open(OpenOptions::local(directory.path()).build().unwrap());
    harness::exercise_open_and_verify(directory.path());

    // Assert
    assert!(matches!(
        strict,
        Err(cntryl_midge::MidgeError::Corruption(_))
    ));
    assert_eq!(std::fs::read(&path).unwrap(), input);
    std::fs::write(path, valid).unwrap();
    Engine::open(OpenOptions::local(directory.path()).build().unwrap())
        .expect("restoring the selected intent stream permits a strict open")
        .shutdown(Duration::from_secs(10))
        .unwrap();
}

#[test]
fn should_release_startup_workers_when_replaying_repeated_one_byte_intent_failures() {
    // Arrange
    let input = include_bytes!("fixtures/fuzz/intent_timeout_1.bin");

    // Act
    for _ in 0..64 {
        let directory = tempfile::tempdir().unwrap();
        harness::seed_db(directory.path());
        let name = harness::seed_intents(directory.path());
        let path = directory.path().join(&name);
        let valid = std::fs::read(&path).unwrap();
        harness::write_relative(directory.path(), &name, input);
        let result = Engine::open(OpenOptions::local(directory.path()).build().unwrap());

        // Assert: strict recovery still rejects malformed intent. The harness
        // then exercises both strict failure and the existing salvage policy.
        assert!(matches!(
            result,
            Err(cntryl_midge::MidgeError::Corruption(_))
        ));
        harness::exercise_open_and_verify(directory.path());
        assert_eq!(std::fs::read(&path).unwrap(), input);
        std::fs::write(path, valid).unwrap();
        let mut successor = Engine::open(OpenOptions::local(directory.path()).build().unwrap())
            .expect("failed recovery must release its startup lease and workers");
        successor.shutdown(Duration::from_secs(5)).unwrap();
    }
}

#[test]
fn should_refuse_recovery_when_fuzz_input_replaces_selected_wal_records() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let (name, header) = harness::seed_wal(directory.path());
    let path = directory.path().join(&name);
    let valid = std::fs::read(&path).unwrap();
    let open = || Engine::open(OpenOptions::local(directory.path()).build().unwrap());

    // Act
    harness::overlay_wal_records(directory.path(), &name, header, &[0xff; 24]);
    let refused = open();
    std::fs::write(&path, &valid).unwrap();
    let mut restored = open().expect("the original records permit an open");

    // Assert
    assert!(matches!(
        refused,
        Err(cntryl_midge::MidgeError::Corruption(_))
    ));
    let family = restored.get_column_family("default").unwrap();
    let row = restored
        .begin_tx(family.id(), cntryl_midge::TransactionMode::ReadOnly)
        .and_then(|transaction| transaction.get(&[7]))
        .unwrap();
    assert_eq!(row.as_deref(), Some([7; 64].as_slice()));
    restored.shutdown(Duration::from_secs(10)).unwrap();
}

#[test]
fn should_refuse_recovery_when_fuzz_input_replaces_a_selected_metadata_file() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    harness::seed_db(directory.path());
    let open = || Engine::open(OpenOptions::local(directory.path()).build().unwrap());

    for name in [harness::seed_manifest(directory.path()), "ROOT".into()] {
        let valid = std::fs::read(directory.path().join(&name)).unwrap();

        // Act
        harness::write_relative(directory.path(), &name, b"fuzz");
        let refused = open();
        std::fs::write(directory.path().join(&name), &valid).unwrap();
        let mut restored = open().expect("the original file permits an open");

        // Assert
        assert!(refused.is_err(), "accepted a damaged {name}");
        restored.shutdown(Duration::from_secs(10)).unwrap();
    }
}
