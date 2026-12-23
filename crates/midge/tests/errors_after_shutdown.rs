//! What a stopped engine answers.

use cntryl_midge::{
    ColumnFamilyHandle, Engine, EngineMetrics, MidgeError, MidgeResult, OpenOptions,
    OrderedScratchLimits, Severity, StorageVerifier, TransactionMode,
};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(10);

#[test]
fn should_not_advise_a_retry_when_the_engine_has_shut_down() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(OpenOptions::local(directory.path()).build()?)?;
    let metrics = engine.metrics();
    engine.shutdown(TIMEOUT)?;

    // Act
    let from_handle = metrics.get_runtime_metrics().map(|_| ()).unwrap_err();
    let from_engine = engine
        .begin_tx(0, TransactionMode::ReadOnly)
        .map(|_| ())
        .unwrap_err();

    // Assert: nothing is released later, so a retry can never succeed.
    for error in [from_handle, from_engine] {
        assert!(
            !matches!(
                error.severity(),
                Severity::Backpressure | Severity::Transient
            ),
            "a stopped engine answers {error:?} with severity {:?}",
            error.severity()
        );
    }
    Ok(())
}

type Answer = (&'static str, MidgeResult<()>);

fn engine_answers(
    engine: &Engine,
    family: &ColumnFamilyHandle,
    backup: std::path::PathBuf,
) -> Vec<Answer> {
    let id = family.id();
    let limits = OrderedScratchLimits {
        memory_bytes: 1 << 20,
        disk_bytes: 0,
    };
    let begin = |mode| engine.begin_tx(0, mode).map(drop);
    vec![
        ("begin_tx read only", begin(TransactionMode::ReadOnly)),
        ("begin_tx read write", begin(TransactionMode::ReadWrite)),
        ("flush_cf", engine.flush_cf(family)),
        ("compact_all", engine.compact_all()),
        ("create", engine.create_column_family("other").map(drop)),
        ("drop", engine.drop_column_family(id)),
        (
            "drop discarding",
            engine.drop_column_family_discarding_unflushed(id),
        ),
        ("list", engine.list_column_families().map(drop)),
        (
            "wait_for_write_stall_clear",
            engine.wait_for_write_stall_clear(0, TIMEOUT).map(drop),
        ),
        (
            "cloud_durable_sequence",
            engine.cloud_durable_sequence().map(drop),
        ),
        (
            "wait_cloud_durable",
            engine.wait_cloud_durable(1, TIMEOUT).map(drop),
        ),
        ("scratch", engine.open_ordered_scratch(limits).map(drop)),
        ("backup_to", engine.backup_to(backup, TIMEOUT).map(drop)),
    ]
}

fn handle_answers(metrics: &EngineMetrics, verifier: &StorageVerifier) -> Vec<Answer> {
    let runtime = |timeout| metrics.get_runtime_metrics_with_timeout(timeout).map(drop);
    vec![
        ("verify_storage", verifier.verify_storage(TIMEOUT).map(drop)),
        ("read amp", metrics.get_read_amp_metrics().map(drop)),
        ("recovery", metrics.get_recovery_metrics().map(drop)),
        ("layout", metrics.get_storage_layout().map(drop)),
        ("runtime metrics", runtime(TIMEOUT)),
        ("runtime metrics without time", runtime(Duration::ZERO)),
    ]
}

#[test]
fn should_answer_every_call_with_closed_when_the_engine_has_shut_down() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    let mut engine =
        Engine::open(OpenOptions::cloud_simulated(directory.path(), "bucket", "db").build()?)?;
    let family = engine.create_column_family("family")?;
    let metrics = engine.metrics();
    let verifier = engine.storage_verifier();
    engine.shutdown(TIMEOUT)?;

    // Act
    let mut answers = engine_answers(&engine, &family, target.path().join("backup"));
    answers.extend(handle_answers(&metrics, &verifier));
    let again = engine.shutdown(TIMEOUT);

    // Assert
    answers.retain(|(_, answer)| !matches!(answer, Err(MidgeError::Closed(_))));
    assert!(answers.is_empty(), "{answers:#?}");
    assert!(again.is_ok(), "a repeated shutdown succeeds: {again:?}");
    Ok(())
}

#[test]
fn should_answer_busy_when_the_shutdown_still_waits_for_a_transaction() -> MidgeResult<()> {
    // Arrange
    let mut engine = Engine::open(OpenOptions::in_memory().build()?)?;
    let transaction = engine.begin_tx(0, TransactionMode::ReadOnly)?;

    // Act
    let refused = engine.shutdown(TIMEOUT);
    let call = engine.begin_tx(0, TransactionMode::ReadOnly).map(drop);
    drop(transaction);
    engine.shutdown(TIMEOUT)?;

    // Assert
    assert!(matches!(refused, Err(MidgeError::Busy(_))), "{refused:?}");
    assert!(matches!(call, Err(MidgeError::Busy(_))), "{call:?}");
    Ok(())
}
