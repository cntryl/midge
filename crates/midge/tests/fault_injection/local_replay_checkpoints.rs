use crate::common::crash;
use cntryl_midge::{Engine, MemoryBudget, OpenOptions, TransactionMode, WriteOptions};
use std::{path::Path, process::Command, time::Duration};

const CHILD: &str = "local_replay_checkpoints::should_abort_at_local_replay_boundary_in_child";
const DIRECTORY: &str = "MIDGE_LOCAL_REPLAY_CHECKPOINT_DIRECTORY";
const SCENARIO: &str = "MIDGE_LOCAL_REPLAY_CHECKPOINT_SCENARIO";
const BEFORE_PUBLICATION: &str = "midge::flush_worker::before_manifest_persist";
const AFTER_ACKNOWLEDGEMENT: &str = "local-replay::after-acknowledgement";
const MIB: usize = 1024 * 1024;
const ROWS: u8 = 48;

#[test]
fn should_checkpoint_local_acknowledged_backlog_when_reopening_with_less_memory() {
    // Arrange: crash the large writer with twelve MiB of acknowledged values.
    let directory = tempfile::tempdir().unwrap();
    run_child(directory.path(), "seed", AFTER_ACKNOWLEDGEMENT);
    run_child(directory.path(), "recovery", BEFORE_PUBLICATION);

    // Act
    for _ in 0..2 {
        let mut engine = Engine::open(options(directory.path(), false, 120)).unwrap();

        // Assert: the recovered checkpoint is visible before shutdown.
        let layout = engine.metrics().get_storage_layout().unwrap();
        assert!(
            layout
                .levels
                .iter()
                .map(|level| level.file_count)
                .sum::<usize>()
                > 1
        );
        let tx = engine.begin_tx(0, TransactionMode::ReadOnly).unwrap();
        for row in 0..ROWS {
            assert_eq!(
                tx.get(&[row]).unwrap().as_deref(),
                Some(vec![row; MIB / 4].as_slice()),
            );
        }
        drop(tx);
        engine.shutdown(Duration::from_secs(15)).unwrap();
    }
}

#[test]
fn should_abort_at_local_replay_boundary_in_child() {
    // Arrange
    let Some(directory) = std::env::var_os(DIRECTORY) else {
        return;
    };
    let directory = std::path::PathBuf::from(directory);
    let scenario = std::env::var(SCENARIO).unwrap();

    // Act at the requested production boundary.
    if scenario == "seed" {
        let engine = Engine::open(options(&directory, true, 0)).unwrap();
        for row in 0..ROWS {
            let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
            tx.put(vec![row], vec![row; MIB / 4], None).unwrap();
            tx.commit(WriteOptions::strict()).unwrap();
        }
        crash::abort_at_trigger("seed", AFTER_ACKNOWLEDGEMENT);
    }
    let _guard = fail::FailScenario::setup();
    fail::cfg_callback(BEFORE_PUBLICATION, || {
        crash::abort_at_trigger("recovery", BEFORE_PUBLICATION);
    })
    .unwrap();
    let _engine = Engine::open(options(&directory, false, 60)).unwrap();

    // Assert
    panic!("recovery did not checkpoint the acknowledged backlog");
}

fn options(path: &Path, writer: bool, clock_offset_seconds: u64) -> OpenOptions {
    let clock = cntryl_midge::__internal::simulation::SimulatedClock::new();
    clock.advance(Duration::from_secs(clock_offset_seconds));
    let opts = OpenOptions::local(path)
        .background_compaction_for_testing(false)
        .lease_ttl(Duration::from_secs(30))
        .lease_clock_for_testing(std::sync::Arc::new(clock));
    if writer {
        opts.memory_budget(MemoryBudget::Bytes(2 * 1024 * MIB))
            .with_memtable_size_limit(128 * MIB)
            .memtable_flush_threshold_for_testing(96 * MIB)
            .build()
    } else {
        opts.memory_budget(MemoryBudget::Bytes(32 * MIB)).build()
    }
    .unwrap()
}

fn run_child(directory: &Path, scenario: &str, trigger: &str) {
    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .args(["--exact", CHILD, "--nocapture"])
        .env(DIRECTORY, directory)
        .env(SCENARIO, scenario);
    crash::run_child_expect_abort(&mut child, scenario, trigger, directory);
}
