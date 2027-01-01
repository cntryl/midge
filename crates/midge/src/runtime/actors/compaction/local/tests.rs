use super::*;
use crate::compaction::{execute_compaction, CompactionPlan};
use cntryl_midge_core::{
    common::DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT,
    simulation::crash_fs::{CrashDevice, Fault, FaultEffect, FaultError, FaultOp},
    types::{EntryType, KeyState},
};
use cntryl_midge_durability::{
    selection::{local, wal::Transaction},
    wal::{encoding::TxnBatchRecord, WalOpKind, WalWriter},
};
use cntryl_midge_table::{memtable::SkipListMemtable, sst::traits::SstFactory};
use std::path::Path;

fn flushed(
    device: &CrashDevice,
    budget: &ResourceBudget,
) -> MidgeResult<(Box<dyn WalWriter>, CatalogHandle)> {
    let (mut journal, _) = local::open(Arc::new(device.fs()), [1; 16], budget, TIMEOUT)?;
    journal.append(
        Transaction {
            id: 1,
            family: 0,
            begin: 1,
            commit: 3,
        },
        [Ok([TxnBatchRecord {
            cf_id: 0,
            op: WalOpKind::Put,
            key: b"key".as_slice().into(),
            value: Some(b"live".as_slice().into()),
            seq: 2,
            expiration: None,
            range_end: None,
        }])],
    )?;
    journal.sync_group([2; 16])?;
    let source = SkipListMemtable::new();
    source.put_with_seq(b"key".to_vec(), b"live".to_vec(), 2, None)?;
    let factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None)?;
    let output = factory.flush(&source, 3, budget)?;
    journal.prepare_flush([3; 16], output)?;
    journal.commit_intent([3; 16], [4; 16])?;
    journal.rotate([5; 16])?;
    journal.into_writer_with_catalog(budget.clone())
}

fn candidate(catalog: &CatalogHandle, budget: &ResourceBudget) -> MidgeResult<LocalPublication> {
    let installed = Arc::new(catalog.selected(TIMEOUT)?);
    let factory = TableFactory::from_selection(&installed, 0, 4096, CompressionPolicy::None)?;
    let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(5);
    plan.add_test_source(installed.catalog().tables().next().unwrap().1.id().name());
    let names = execute_compaction(&plan, &factory, Path::new(""), None)?;
    let output = verify(&factory, &names[0], 1, budget)?;
    Ok(LocalPublication {
        token: CompactionPublicationToken {
            request_id: crate::runtime::next_request_id()?,
            attempt: 1,
            writer_epoch: installed.root().epoch,
            cf_id: 0,
            target_level: 1,
            output_generation: plan.output_seq,
            input_ssts: plan.input_files,
            output_ssts: names,
            started_at: None,
        },
        installed,
        catalog: catalog.clone(),
        outputs: vec![output.local.unwrap()],
        deadline: OperationDeadline::from_budget(TIMEOUT),
    })
}

#[test]
fn should_reuse_verified_output_properties_when_preparing_compaction_publication() -> MidgeResult<()>
{
    // Arrange
    let device = CrashDevice::new();
    let budget = ResourceBudget::new(8 * 1024 * 1024);
    let (_writer, catalog) = flushed(&device, &budget)?;
    let installed = catalog.selected(TIMEOUT)?;
    let factory = TableFactory::from_selection(&installed, 0, 4096, CompressionPolicy::None)?;
    let mut writer = factory.create_for_compaction(budget.clone())?;
    let name = writer.output_name().expect("reserved compaction output");
    let value = vec![7; 64 * 1024];
    writer.add_sorted_with_meta(b"a", Some(&value), 2, EntryType::Put, None)?;
    writer.add_sorted_with_meta(b"z", Some(&value), 3, EntryType::Put, None)?;
    writer.finish_to_path(Path::new(&name))?;
    let reopen = device.inject(Fault {
        op: FaultOp::Open,
        path: name.clone(),
        nth: 2,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let output = verify(&factory, &name, 1, &budget)?;

    // Assert
    assert!(!device.fired(reopen), "verification reopened the candidate");
    assert!(output.metadata.size_bytes > 2 * 64 * 1024);
    assert_eq!(
        output.metadata.smallest_key.as_deref(),
        Some(b"a".as_slice())
    );
    assert_eq!(
        output.metadata.largest_key.as_deref(),
        Some(b"z".as_slice())
    );
    assert_eq!(output.metadata.smallest_seq, Some(2));
    assert_eq!(output.metadata.largest_seq, Some(3));
    Ok(())
}

#[test]
fn should_refuse_a_stale_replacement_when_another_compaction_retires_the_inputs() -> MidgeResult<()>
{
    // Arrange
    let device = CrashDevice::new();
    let budget = ResourceBudget::new(8 * 1024 * 1024);
    let (_writer, catalog) = flushed(&device, &budget)?;
    let stale = candidate(&catalog, &budget)?;
    let first = candidate(&catalog, &budget)?;
    let winner = first.outputs[0].clone();
    let Some(SelectedReceipt::Local(selected, _)) = first.run().selected else {
        panic!("missing local compaction receipt");
    };
    assert_eq!(selected.root().epoch, stale.installed.root().epoch);

    // Act
    let result = stale.run();

    // Assert
    assert!(matches!(result.result, Err(MidgeError::WriteConflict(_))));
    assert!(result.selected.is_none());
    let after = catalog.selected(TIMEOUT)?;
    assert_eq!(after.root(), selected.root());
    assert!(after.catalog().tables().eq([(1, &winner)]));
    Ok(())
}

#[test]
fn should_keep_all_referenced_objects_when_discarding_rejected_work() -> MidgeResult<()> {
    // Arrange
    let device = CrashDevice::new();
    let budget = ResourceBudget::new(8 * 1024 * 1024);
    let (_writer, catalog) = flushed(&device, &budget)?;
    let task = candidate(&catalog, &budget)?;
    let selected = task.installed.catalog().tables().next().unwrap().1;
    let output = &task.outputs[0];
    let live = catalog.discard_candidate(selected, TIMEOUT);

    // Act
    catalog.publish(
        task.installed.root(),
        [10; 16],
        CatalogEdit::Compact {
            inputs: vec![selected.id().table],
            level: 1,
            outputs: vec![output.clone()],
        },
        TIMEOUT,
    )?;
    let installed = catalog.discard_candidate(output, TIMEOUT);
    let retired = catalog.discard_candidate(selected, TIMEOUT);

    // Assert
    assert!(live.is_err() && installed.is_err() && retired.is_err());
    let after = catalog.selected(TIMEOUT)?;
    assert!(after.catalog().retired(selected.id().table));
    assert!(after.catalog().tables().eq([(1, output)]));
    for table in [selected, output] {
        let fs = device.fs();
        let reader = table.open_local(&fs, budget.clone().into())?;
        assert!(matches!(
            reader.get(b"key", 3, 0)?,
            KeyState::Value(value, 2, None, _) if value.as_ref() == b"live"
        ));
    }
    Ok(())
}

#[test]
fn should_refuse_publication_when_the_verified_table_is_missing_or_belongs_to_another_job(
) -> MidgeResult<()> {
    // Arrange
    let device = CrashDevice::new();
    let budget = ResourceBudget::new(8 * 1024 * 1024);
    let (_writer, catalog) = flushed(&device, &budget)?;
    let mut missing = candidate(&catalog, &budget)?;
    let mut mismatched = candidate(&catalog, &budget)?;
    let before = missing.installed.root().clone();
    mismatched.outputs = std::mem::take(&mut missing.outputs);

    // Act
    let completions = [missing.run(), mismatched.run()];

    // Assert
    for completion in completions {
        assert!(matches!(completion.result, Err(MidgeError::Fenced(_))));
        assert!(completion.selected.is_none());
    }
    assert_eq!(catalog.selected(TIMEOUT)?.root(), &before);
    Ok(())
}

#[test]
fn should_keep_wal_progress_when_the_catalog_is_unchanged_during_compaction() -> MidgeResult<()> {
    // Arrange
    let device = CrashDevice::new();
    let budget = ResourceBudget::new(8 * 1024 * 1024);
    let (writer, catalog) = flushed(&device, &budget)?;
    let task = candidate(&catalog, &budget)?;
    let proof = task.outputs[0].clone();
    let before = writer.selected_prefix().unwrap();
    let rotated = writer
        .submit_overlapped_seal(before, TIMEOUT)?
        .recv_timeout(TIMEOUT)
        .expect("seal receipt")?;
    writer.claim_overlapped_sync();
    assert!(rotated.segment_id > before.segment_id);

    // Act
    let completion = task.run();

    // Assert
    completion.result?;
    assert_eq!(writer.selected_prefix(), Some(rotated));
    let Some(SelectedReceipt::Local(selected, _)) = completion.selected else {
        panic!("missing local compaction receipt");
    };
    assert_eq!(selected.catalog().family_frontier(0)?, 3);
    assert!(selected.catalog().tables().eq([(1, &proof)]));
    Ok(())
}

#[test]
fn should_replace_root_once_when_a_local_compaction_is_published() -> MidgeResult<()> {
    // Arrange
    let device = CrashDevice::new();
    let budget = ResourceBudget::new(8 * 1024 * 1024);
    let (_writer, catalog) = flushed(&device, &budget)?;
    let task = candidate(&catalog, &budget)?;
    let before = task.installed.root().generation;

    // Act
    let completion = task.run();

    // Assert
    completion.result?;
    let Some(SelectedReceipt::Local(selected, _)) = completion.selected else {
        panic!("missing local compaction receipt");
    };
    assert_eq!(selected.root().generation, before + 1);
    Ok(())
}

#[test]
fn should_keep_the_inputs_on_reopen_when_the_root_rename_of_a_compaction_fails() -> MidgeResult<()>
{
    // Arrange
    let device = CrashDevice::new();
    let budget = ResourceBudget::new(8 * 1024 * 1024);
    let (writer, catalog) = flushed(&device, &budget)?;
    let task = candidate(&catalog, &budget)?;
    let output = task.outputs[0].id().table;
    let input = task.installed.catalog().tables().next().unwrap().1.clone();
    let fault = device.inject(Fault {
        op: FaultOp::Rename,
        path: "ROOT.tmp".into(),
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let completion = task.run();
    drop((writer, catalog));
    device.power_loss_with(|_| 0);
    let (journal, recovered) = local::open(Arc::new(device.fs()), [8; 16], &budget, TIMEOUT)?;
    let (_writer, catalog) = journal.into_writer_with_catalog(budget.clone())?;
    let selected = catalog.selected(TIMEOUT)?;

    // Assert
    assert!(device.fired(fault));
    assert!(matches!(
        completion.result,
        Err(MidgeError::OutcomeUnknown(_))
    ));
    assert!(completion.selected.is_none());
    assert!(selected.catalog().tables().eq([(0, &input)]));
    assert!(!selected.catalog().retired(output));
    assert_eq!(selected.catalog().pending_count(), 0);
    assert_eq!(recovered.memtables.len(), 0);
    let fs = device.fs();
    let reader = input.open_local(&fs, budget.into())?;
    assert!(
        matches!(reader.get(b"key", 3, 0)?, KeyState::Value(value, 2, None, _) if value.as_ref() == b"live")
    );
    Ok(())
}
