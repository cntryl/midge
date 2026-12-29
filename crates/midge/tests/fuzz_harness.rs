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
