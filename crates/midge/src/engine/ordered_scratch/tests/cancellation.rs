use super::*;
use cntryl_midge_core::failpoints::{test_failpoint_guard, worker_gate};
use crossbeam::channel::{self, Receiver, Sender};

const WAIT: Duration = Duration::from_secs(10);
const WRITE: &str = "midge::ordered_scratch::run_write";
const CURSOR: &str = "midge::ordered_scratch::cursor_setup";
const MERGE: &str = "midge::ordered_scratch::merge";
const ITERATE: &str = "midge::ordered_scratch::iteration";
const CANCELLED: &str = "midge::ordered_scratch::cancel_requested";

fn pause(stage: &str) -> (Receiver<()>, Sender<()>) {
    let (arrived_tx, arrived) = channel::bounded(1);
    let (resume, parked) = channel::bounded(1);
    fail::cfg_callback(stage, move || {
        arrived_tx
            .send(())
            .expect("test must observe scratch stage");
        parked
            .recv_timeout(WAIT)
            .expect("test must release scratch stage");
    })
    .expect("configure scratch stage pause");
    (arrived, resume)
}

fn cancel_paused_operation(
    stage: &str,
    cancellation: OrderedScratchCancellation,
    operation: impl FnOnce() -> MidgeResult<()> + Send + 'static,
) {
    let (arrived, resume) = pause(stage);
    let (requested_tx, requested) = channel::bounded(1);
    fail::cfg_callback(CANCELLED, move || {
        requested_tx
            .send(())
            .expect("test must observe cancellation");
    })
    .unwrap();
    let gate = worker_gate();
    let worker = std::thread::spawn(move || gate.run(operation));
    arrived
        .recv_timeout(WAIT)
        .expect("scratch should reach selected stage");
    let cancel = std::thread::spawn(move || gate.run(|| cancellation.cancel()));
    requested
        .recv_timeout(WAIT)
        .expect("cancellation should precede resumed I/O");
    resume.send(()).unwrap();
    let result = worker.join().expect("scratch worker");
    cancel.join().expect("cancel worker");
    fail::remove(stage);
    fail::remove(CANCELLED);
    assert!(matches!(result, Err(MidgeError::Aborted(_))), "{result:?}");
}

#[test]
fn should_clean_private_runs_when_cancelled_during_spill_write() -> MidgeResult<()> {
    // Arrange
    let _guard = test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let (_directory, engine) = open_local()?;
    let mut writer = engine.open_ordered_scratch(LIMITS)?;

    // Act
    cancel_paused_operation(WRITE, writer.cancellation_handle(), move || {
        push_rows(&mut writer, 512)
    });

    // Assert
    assert_eq!(scratch_owners(&engine)?, 0);
    Ok(())
}

#[test]
fn should_clean_private_runs_when_cancelled_during_cursor_setup() -> MidgeResult<()> {
    // Arrange
    let _guard = test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let (_directory, engine) = open_local()?;
    let mut writer = engine.open_ordered_scratch(LIMITS)?;
    push_rows(&mut writer, 256)?;

    // Act
    cancel_paused_operation(CURSOR, writer.cancellation_handle(), move || {
        writer.finish().map(drop)
    });

    // Assert
    assert_eq!(scratch_owners(&engine)?, 0);
    Ok(())
}

#[test]
fn should_clean_overlapping_runs_when_cancelled_during_merge() -> MidgeResult<()> {
    // Arrange
    let _guard = test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let (_directory, engine) = open_local()?;
    let mut writer = engine.open_ordered_scratch(LIMITS)?;

    // Act
    cancel_paused_operation(MERGE, writer.cancellation_handle(), move || {
        push_rows(&mut writer, 512)
    });

    // Assert
    assert_eq!(scratch_owners(&engine)?, 0);
    Ok(())
}

#[test]
fn should_clean_private_runs_when_cancelled_during_iteration() -> MidgeResult<()> {
    // Arrange
    let _guard = test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let (_directory, engine) = open_local()?;
    let mut writer = engine.open_ordered_scratch(LIMITS)?;
    push_rows(&mut writer, 256)?;
    let cancel = writer.cancellation_handle();
    let mut reader = writer.finish()?;
    let first = reader.next_record()?.expect("initial scratch row");
    drop(first);

    // Act
    cancel_paused_operation(ITERATE, cancel, move || reader.next_record().map(drop));

    // Assert
    assert_eq!(scratch_owners(&engine)?, 0);
    Ok(())
}

#[test]
fn should_keep_the_writer_lease_while_shutdown_waits_for_scratch_io() -> MidgeResult<()> {
    // Arrange
    let _guard = test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let (directory, mut engine) = open_local()?;
    let options = OpenOptions::local(directory.path()).build()?;
    let mut writer = engine.open_ordered_scratch(LIMITS)?;
    let (arrived, resume) = pause(WRITE);
    let gate = worker_gate();
    let worker = std::thread::spawn(move || gate.run(|| push_rows(&mut writer, 512)));
    arrived
        .recv_timeout(WAIT)
        .expect("spill must park while the owner has an open run");

    // Act
    let stopped = engine.shutdown(Duration::from_millis(100));
    let competing = Engine::open(options.clone());
    assert_eq!(scratch_owners(&engine)?, 1);
    resume.send(()).unwrap();
    let scratch = worker.join().expect("scratch worker must drain");
    fail::remove(WRITE);

    // Assert
    assert!(
        matches!(stopped, Err(MidgeError::Timeout(_))),
        "{stopped:?}"
    );
    assert!(matches!(competing, Err(MidgeError::LeaseHeld(_))));
    assert!(
        matches!(scratch, Err(MidgeError::Aborted(_))),
        "{scratch:?}"
    );
    engine.shutdown(WAIT)?;
    let successor = Engine::open(options)?;
    assert_eq!(scratch_owners(&successor)?, 0);
    Ok(())
}
