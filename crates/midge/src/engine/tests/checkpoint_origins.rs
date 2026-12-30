//! Forced origins from real Engine publication and same-path exact recovery.

use super::*;
use cntryl_midge_durability::metadata::accounting::{
    self as checkpoint_accounting, AccountingVersion, Medium, Origin,
};

#[path = "../../../benches/bench_support/checkpoint_gate.rs"]
mod checkpoint_gate;

fn write_rows(engine: &Engine, start: u8, end: u8) {
    let cf = engine.get_column_family("default").expect("default family");
    let mut transaction = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    for index in start..end {
        transaction
            .put(vec![index], vec![index; 128], None)
            .unwrap();
    }
    let write_options = if engine.cloud_mode {
        WriteOptions::cloud_strict()
    } else {
        WriteOptions::sync()
    };
    transaction
        .commit(write_options)
        .expect("actual acknowledgement");
}

fn verify_rows(engine: &Engine) {
    let cf = engine.get_column_family("default").expect("default family");
    let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
    for index in 0..32_u8 {
        assert_eq!(
            tx.get(&[index]).unwrap().as_deref(),
            Some(vec![index; 128].as_slice())
        );
    }
    let rows = tx
        .scan(&Query::new())
        .unwrap()
        .collect::<MidgeResult<Vec<_>>>()
        .unwrap();
    assert_eq!(rows.len(), 32);
    for (index, (key, value)) in rows.iter().enumerate() {
        let index = u8::try_from(index).unwrap();
        assert_eq!(key.as_ref(), [index]);
        assert_eq!(value.as_ref(), vec![index; 128].as_slice());
    }
}

#[test]
fn should_attribute_cloud_shutdown_flush_when_acknowledged_rows_remain_active() {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange: actual strict-ack cloud rows stay below the normal threshold.
        let directory = tempfile::tempdir().unwrap();
        let options = OpenOptions::cloud_simulated(directory.path(), "accounting", "shutdown")
            .background_compaction(false)
            .with_memtable_size_limit(8 * 1024 * 1024)
            .build()
            .unwrap();
        let mut engine = Engine::open(options.clone()).unwrap();
        let retained = engine.checkpoint_metrics();
        let before = retained.snapshot();
        write_rows(&engine, 0, 32);
        verify_rows(&engine);
        assert_eq!(
            retained
                .snapshot()
                .bucket(Origin::CloudFlush, Medium::Persistent)
                .counters
                .flush_committed_count,
            0
        );

        // Act: actual shutdown seals WAL and checkpoints the active generation.
        engine.shutdown(Duration::from_secs(30)).unwrap();
        drop(engine);
        let after = retained.snapshot();
        let mut reopened = Engine::open(options).unwrap();
        verify_rows(&reopened);
        reopened.shutdown(Duration::from_secs(30)).unwrap();
        drop(reopened);

        // Assert: exact data survives; forced flush never enters ordinary denominators.
        let delta = after.delta(&before).unwrap();
        let shutdown = &delta.bucket(Origin::Shutdown, Medium::Persistent).counters;
        assert_eq!(shutdown.flush_committed_count, 1);
        assert_eq!(shutdown.publication_attempts, 1);
        assert_eq!(shutdown.publication_failures, 0);
        assert!(shutdown.flush_committed_sst_bytes > 0);
        assert_eq!(shutdown.checkpoint_complete_count, 1);
        assert_eq!(
            delta
                .bucket(Origin::CloudFlush, Medium::Persistent)
                .counters
                .flush_committed_count,
            0
        );
        assert_eq!(
            delta
                .bucket(Origin::OrdinaryLocalFlush, Medium::Persistent)
                .counters
                .flush_committed_count,
            0
        );
        assert_eq!(
            serde_json::to_value(retained.snapshot()).unwrap(),
            serde_json::to_value(after).unwrap()
        );
    });
}

#[test]
fn should_attribute_compaction_publication_when_overlapping_local_inputs_are_rewritten() {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange: overlapping strict-ack flushes require physical replacement,
        // rather than a metadata-only promotion of disjoint immutable inputs.
        let directory = tempfile::tempdir().unwrap();
        let options = OpenOptions::local(directory.path())
            .background_compaction(false)
            .with_memtable_size_limit(8 * 1024 * 1024)
            .build()
            .unwrap();
        let mut engine = Engine::open(options.clone()).unwrap();
        let retained = engine.checkpoint_metrics();
        let before = retained.snapshot();
        let family = engine.get_column_family("default").unwrap();
        write_rows(&engine, 0, 32);
        engine.flush_cf(&family).unwrap();
        write_rows(&engine, 16, 32);
        engine.flush_cf(&family).unwrap();
        let compactions_before = engine
            .metrics()
            .get_runtime_metrics()
            .unwrap()
            .compactions_run;

        // Act: use the public caller through real compute and publication.
        engine.compact_all().unwrap();
        let compactions_after = engine
            .metrics()
            .get_runtime_metrics()
            .unwrap()
            .compactions_run;
        verify_rows(&engine);
        let measured = retained.snapshot().delta(&before).unwrap();
        engine.shutdown(Duration::from_secs(30)).unwrap();
        drop(engine);
        let mut reopened = Engine::open(options).unwrap();
        verify_rows(&reopened);
        reopened.shutdown(Duration::from_secs(30)).unwrap();

        // Assert: each rewrite persists a prepare and commit snapshot, with
        // one installed checkpoint and separate credit for rewritten SSTs.
        assert_eq!(
            measured.accounting_version,
            AccountingVersion::SelectedRootV1
        );
        let mut verdict = checkpoint_gate::evaluate(&measured, 2);
        assert!(verdict.valid, "{:?}", verdict.invalid_reasons);
        checkpoint_gate::seal_after_shutdown(&mut verdict, before.owner_id, &retained.snapshot());
        assert!(verdict.valid, "{:?}", verdict.invalid_reasons);
        assert!(compactions_after > compactions_before);
        let forced = &measured
            .bucket(Origin::CompactionBeforeGc, Medium::Persistent)
            .counters;
        assert_eq!(
            forced.compaction_committed_count,
            compactions_after - compactions_before
        );
        assert!(forced.compaction_committed_sst_bytes > 0);
        assert_eq!(
            forced.snapshot_durable_count,
            2 * forced.compaction_committed_count
        );
        assert!(forced.snapshot_durable_bytes > 0);
        assert!(forced.issued_bytes[2] > 0);
        assert_eq!(forced.journal_append_attempts, 0);
        assert_eq!(forced.journal_durable_bytes, 0);
        assert_eq!(
            forced.checkpoint_complete_count,
            forced.compaction_committed_count
        );
        assert_eq!(forced.flush_committed_count, 0);
        assert_eq!(
            measured
                .bucket(Origin::OrdinaryLocalFlush, Medium::Persistent)
                .counters
                .flush_committed_count,
            2
        );
        assert_eq!(
            measured
                .bucket(Origin::Recovery, Medium::Persistent)
                .counters
                .flush_committed_count,
            0
        );
        assert_eq!(
            measured
                .bucket(Origin::Shutdown, Medium::Persistent)
                .counters
                .flush_committed_count,
            0
        );
        assert_eq!(measured.incomplete_observations, 0);
    });
}

#[test]
fn should_reject_the_accounting_window_when_a_durably_staged_flush_cannot_select_its_root() {
    use cntryl_midge_core::simulation::{
        clock::SimulatedClock,
        crash_fs::{CrashDevice, Fault, FaultEffect, FaultError, FaultOp},
    };

    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange
        let directory = tempfile::tempdir().unwrap();
        let device = CrashDevice::new();
        let clock = SimulatedClock::new();
        let options = |device: &CrashDevice| {
            OpenOptions::local(directory.path())
                .background_compaction(false)
                .filesystem_for_testing(Arc::new(device.fs()))
                .lease_clock_for_testing(Arc::new(clock.clone()))
                .build()
                .unwrap()
        };
        let engine = Engine::open(options(&device)).unwrap();
        let family = engine.get_column_family("default").unwrap();
        write_rows(&engine, 0, 32);
        let handle = engine.checkpoint_metrics();
        let before = handle.snapshot();
        // The local WAL barrier and the flush prepare precede the commit rename.
        let fault = device.inject(Fault {
            op: FaultOp::Rename,
            path: "ROOT.tmp".into(),
            nth: 3,
            effect: FaultEffect::Before,
            error: FaultError::Io,
        });

        // Act
        let result = engine.flush_cf(&family);
        let measured = handle.snapshot().delta(&before).unwrap();
        let verdict = checkpoint_gate::evaluate(&measured, 1);
        let crashed = device.fork();
        drop(engine);
        crashed.power_loss(1);
        clock.advance(Duration::from_hours(1));
        let mut reopened = Engine::open(options(&crashed)).unwrap();

        // Assert
        assert!(device.fired(fault));
        assert!(matches!(result, Err(MidgeError::OutcomeUnknown(_))));
        let counters = &measured
            .bucket(Origin::OrdinaryLocalFlush, Medium::Persistent)
            .counters;
        assert_eq!(counters.snapshot_durable_count, 2);
        assert_eq!(counters.operation_failures, 1);
        assert_eq!(counters.checkpoint_complete_count, 0);
        assert_eq!(counters.flush_committed_count, 0);
        assert!(verdict
            .invalid_reasons
            .iter()
            .any(|reason| reason.contains("requires two durable stages")));
        assert!(verdict
            .invalid_reasons
            .iter()
            .any(|reason| reason.contains("metadata persistence failed")));
        assert!(!verdict.valid);
        verify_rows(&reopened);
        reopened.shutdown(Duration::from_secs(30)).unwrap();
    });
}
