//! Multiprocess handoff and crash recovery. The coordinating process needs a live
//! lease heartbeat while subprocesses stop, so it runs apart from tests that
//! deliberately park engine workers through process-global failpoints.

#[cfg(feature = "failpoints")]
mod common;

use cntryl_midge::{
    Engine, MidgeError, OpenOptions, TransactionMode, WriteOptions, WriterHandoffConfig,
    WriterState,
};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(10);

#[test]
fn should_admit_exactly_one_writer_when_replacement_processes_race() {
    use std::io::{BufRead, Write};
    const ROOT: &str = "MIDGE_RACING_REPLACEMENTS_ROOT";
    fn options(path: &std::path::Path, generation: u64) -> OpenOptions {
        OpenOptions::local(path)
            .writer_handoff(WriterHandoffConfig::new(generation))
            .build()
            .unwrap()
    }
    if let Some(root) = std::env::var_os(ROOT) {
        let mut commands = std::io::stdin().lock().lines();
        assert_eq!(commands.next().unwrap().unwrap(), "start");
        match Engine::prepare_replacement(options(root.as_ref(), 2), TIMEOUT) {
            Ok(candidate) => {
                println!("claimed");
                assert_eq!(commands.next().unwrap().unwrap(), "promote");
                let mut engine = candidate.promote(TIMEOUT).unwrap();
                let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
                tx.put(b"winner".to_vec(), vec![42], None).unwrap();
                tx.commit(WriteOptions::strict()).unwrap();
                engine.shutdown(TIMEOUT).unwrap();
            }
            Err(MidgeError::LeaseHeld(_)) => println!("contended"),
            _ => panic!("unexpected competing preparation outcome"),
        }
        return;
    }

    // Arrange
    let root = tempfile::tempdir().unwrap();
    let incumbent = Engine::open(options(root.path(), 1)).unwrap();
    let mut children = (0..2)
        .map(|_| {
            std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "should_admit_exactly_one_writer_when_replacement_processes_race",
                    "--nocapture",
                ])
                .env(ROOT, root.path())
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect::<Vec<_>>();

    // Act
    for child in &mut children {
        writeln!(child.stdin.as_mut().unwrap(), "start").unwrap();
    }
    let mut outputs = Vec::new();
    let mut winners = Vec::new();
    for (index, child) in children.iter_mut().enumerate() {
        let mut output = std::io::BufReader::new(child.stdout.take().unwrap()).lines();
        let result = output
            .by_ref()
            .map(Result::unwrap)
            .find(|line| line == "claimed" || line == "contended")
            .unwrap();
        if result == "claimed" {
            winners.push(index);
        }
        outputs.push(output);
    }
    assert_eq!(winners.len(), 1);
    writeln!(children[winners[0]].stdin.take().unwrap(), "promote").unwrap();
    for mut child in children {
        assert!(child.wait().unwrap().success());
    }

    // Assert
    assert_eq!(incumbent.writer_state(), WriterState::Retired);
    let reopened = Engine::open(options(root.path(), 2)).unwrap();
    let tx = reopened.begin_tx(0, TransactionMode::ReadOnly).unwrap();
    assert_eq!(tx.get(b"winner").unwrap().as_deref(), Some([42].as_slice()));
}

#[test]
fn should_recover_when_replacement_process_dies_before_or_after_assignment() {
    use cntryl_midge::__internal::simulation::SimulatedClock;
    use std::io::{BufRead, Write};
    const ROLE: &str = "MIDGE_TEST_HANDOFF_PROCESS";
    const STEP: &str = "MIDGE_TEST_HANDOFF_CLOCK_STEP_MS";
    const LEASE_TTL: Duration = Duration::from_secs(30);
    // Every lease and attempt expiry is judged by an injected clock that only
    // moves when this test moves it, so CPU load cannot expire anything.
    fn options(path: &std::path::Path, generation: u64, clock: &SimulatedClock) -> OpenOptions {
        OpenOptions::local(path)
            .lease_ttl(LEASE_TTL)
            .lease_clock_for_testing(std::sync::Arc::new(clock.clone()))
            .lease_clock_skew_tolerance_for_testing(Duration::ZERO)
            .writer_handoff(WriterHandoffConfig::new(generation))
            .build()
            .unwrap()
    }
    if let Some(root) = std::env::var_os(ROLE) {
        let clock = SimulatedClock::new();
        let step = std::env::var(STEP).unwrap().parse().unwrap();
        clock.advance(Duration::from_millis(step));
        let prepared =
            Engine::prepare_replacement(options(root.as_ref(), 2, &clock), TIMEOUT).unwrap();
        println!("candidate prepared");
        std::io::stdout().flush().unwrap();
        let command = std::io::stdin().lock().lines().next().unwrap().unwrap();
        assert_eq!(command, "promote");
        let owner = prepared.promote(TIMEOUT).unwrap();
        let mut tx = owner.begin_tx(0, TransactionMode::ReadWrite).unwrap();
        tx.put(b"after".to_vec(), b"second".to_vec(), None).unwrap();
        tx.commit(WriteOptions::strict()).unwrap();
        // End the process without running Engine or lease destructors.
        std::process::exit(0);
    }

    // Arrange
    let root = tempfile::tempdir().unwrap();
    let clock = SimulatedClock::new();
    let incumbent = Engine::open(options(root.path(), 1, &clock)).unwrap();
    let mut tx = incumbent.begin_tx(0, TransactionMode::ReadWrite).unwrap();
    tx.put(b"before".to_vec(), b"first".to_vec(), None).unwrap();
    tx.commit(WriteOptions::buffered()).unwrap();
    let past_expiry = LEASE_TTL + Duration::from_secs(1);
    let launch = |step: Duration| {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "should_recover_when_replacement_process_dies_before_or_after_assignment",
                "--nocapture",
            ])
            .env(ROLE, root.path())
            .env(STEP, step.as_millis().to_string())
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut output = std::io::BufReader::new(child.stdout.take().unwrap()).lines();
        assert!(output.any(|line| line.unwrap().contains("candidate prepared")));
        child
    };

    // Act
    let mut abandoned = launch(Duration::ZERO);
    assert!(matches!(
        Engine::prepare_replacement(options(root.path(), 3, &clock), TIMEOUT),
        Err(MidgeError::LeaseHeld(_))
    ));
    abandoned.kill().unwrap();
    abandoned.wait().unwrap();
    assert!(incumbent.begin_tx(0, TransactionMode::ReadWrite).is_ok());
    // Time passes everywhere: the abandoned attempt expires, and the
    // replacement and the incumbent both read the later time.
    clock.advance(past_expiry);
    let mut assigned = launch(past_expiry);
    writeln!(assigned.stdin.take().unwrap(), "promote").unwrap();
    assert!(assigned.wait().unwrap().success());
    assert_eq!(incumbent.writer_state(), WriterState::Retired);
    drop(incumbent);
    // The exited writer never released its lease; a new process takes it over
    // once its TTL has passed.
    clock.advance(past_expiry * 2);
    let recovered = Engine::open(options(root.path(), 2, &clock)).unwrap();

    // Assert
    let tx = recovered.begin_tx(0, TransactionMode::ReadOnly).unwrap();
    assert_eq!(tx.get(b"before").unwrap().unwrap().as_ref(), b"first");
    assert_eq!(tx.get(b"after").unwrap().unwrap().as_ref(), b"second");
    assert!(matches!(
        Engine::open(options(root.path(), 4, &clock)),
        Err(MidgeError::LeaseHeld(_))
    ));
}

#[cfg(feature = "failpoints")]
#[test]
fn should_recover_on_both_sides_of_the_locked_filesystem_assignment_after_incumbent_process_crash()
{
    use crate::common::crash;
    use cntryl_midge::__internal::simulation::SimulatedClock;
    const LEASE_TTL: Duration = Duration::from_secs(30);
    const SCENARIO: &str = "locked-writer-transfer";
    const TRIGGER: &str = "MIDGE_TEST_INCUMBENT_CRASH_TRIGGER";
    const ROOT: &str = "MIDGE_TEST_INCUMBENT_CRASH_ROOT";
    fn options(path: &std::path::Path, generation: u64, clock: &SimulatedClock) -> OpenOptions {
        OpenOptions::local(path)
            .lease_ttl(LEASE_TTL)
            .lease_clock_for_testing(std::sync::Arc::new(clock.clone()))
            .lease_clock_skew_tolerance_for_testing(Duration::ZERO)
            .writer_handoff(WriterHandoffConfig::new(generation))
            .build()
            .unwrap()
    }
    if let Ok(trigger) = std::env::var(TRIGGER) {
        let directory = std::path::PathBuf::from(std::env::var_os(ROOT).unwrap());
        crash::configure_abort_failpoint(&trigger, SCENARIO);
        let engine = Engine::open(options(&directory, 1, &SimulatedClock::new())).unwrap();
        let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
        tx.put(b"preserved".to_vec(), vec![42], None).unwrap();
        tx.commit(WriteOptions::best_effort()).unwrap();
        std::fs::write(directory.join("ready"), []).unwrap();
        std::thread::park_timeout(TIMEOUT * 2);
        panic!("incumbent did not reach the requested assignment boundary");
    }
    for (trigger, assigned) in [
        ("midge::handoff::before_filesystem_assignment", false),
        ("midge::handoff::after_filesystem_assignment", true),
    ] {
        // Arrange
        let root = tempfile::tempdir().unwrap();
        let sentinel = root.path().join("crash-receipt");
        let child = std::process::Command::new(std::env::current_exe().unwrap()).args(["--exact","should_recover_on_both_sides_of_the_locked_filesystem_assignment_after_incumbent_process_crash","--nocapture"])
            .env(TRIGGER, trigger).env(ROOT, root.path()).env("MIDGE_CRASH_TRIGGER_SENTINEL",&sentinel)
            .stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped()).spawn().unwrap();
        let until = std::time::Instant::now() + TIMEOUT;
        while !root.path().join("ready").exists() {
            assert!(std::time::Instant::now() < until);
            std::thread::sleep(Duration::from_millis(10));
        }

        // Act
        let clock = SimulatedClock::new();
        let result = Engine::prepare_replacement(options(root.path(), 2, &clock), TIMEOUT)
            .unwrap()
            .promote(if assigned {
                TIMEOUT
            } else {
                Duration::from_secs(3)
            });
        crash::validate_child_crash(
            &child.wait_with_output().unwrap(),
            &sentinel,
            SCENARIO,
            trigger,
        )
        .unwrap();
        let mut owner = if assigned {
            result.unwrap()
        } else {
            assert!(matches!(result, Err(MidgeError::LeaseIndeterminate(_))));
            // Only cold takeover needs an expired predecessor. The reservation
            // remains live during the independent post-assignment crash case.
            clock.advance(LEASE_TTL + Duration::from_secs(1));
            Engine::open(options(root.path(), 2, &clock)).unwrap()
        };

        // Assert
        assert_eq!(
            owner
                .begin_tx(0, TransactionMode::ReadOnly)
                .unwrap()
                .get(b"preserved")
                .unwrap()
                .unwrap()
                .as_ref(),
            &[42]
        );
        assert!(matches!(
            Engine::open(options(root.path(), 3, &clock)),
            Err(MidgeError::LeaseHeld(_))
        ));
        let mut write = owner.begin_tx(0, TransactionMode::ReadWrite).unwrap();
        write.put(b"after-crash".to_vec(), vec![7], None).unwrap();
        write.commit(WriteOptions::strict()).unwrap();
        owner.shutdown(TIMEOUT).unwrap();
    }
}
