use super::*;
use crate::OpenOptions;
use cntryl_midge_core::io::{FsError, FsPath};

#[cfg(feature = "failpoints")]
mod cancellation;

const LIMITS: OrderedScratchLimits = OrderedScratchLimits {
    memory_bytes: 14 * 1024,
    disk_bytes: 2 * 1024 * 1024,
};

fn open_local() -> MidgeResult<(tempfile::TempDir, Engine)> {
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(OpenOptions::local(directory.path()).build()?)?;
    Ok((directory, engine))
}

fn scratch_owners(engine: &Engine) -> MidgeResult<usize> {
    match engine.root.list_dir(&FsPath::new("txn/ordered-scratch")) {
        Ok(entries) => Ok(entries.len()),
        Err(FsError::NotFound(_)) => Ok(0),
        Err(error) => Err(error.into_midge()),
    }
}

fn push_rows(writer: &mut OrderedScratchWriter, count: u32) -> MidgeResult<()> {
    for ordinal in 0..count {
        writer.push(&((count - ordinal) % 37).to_be_bytes(), &[42; 128])?;
    }
    Ok(())
}

fn compare_sort(engine: &Engine, count: u32) -> MidgeResult<(usize, u64, usize, usize)> {
    let mut writer = engine.open_ordered_scratch(LIMITS)?;
    let mut expected = Vec::new();
    for ordinal in 0..count {
        let key = [
            0,
            u8::try_from(ordinal % 17).unwrap(),
            u8::try_from((count - ordinal) % 7).unwrap(),
        ];
        let mut value = [0x9d; 128];
        value[..4].copy_from_slice(&ordinal.to_be_bytes());
        writer.push(&key, &value)?;
        expected.push((key, value));
    }
    expected.sort_by_key(|(key, _)| *key);
    let mut reader = writer.finish()?;
    let (memory, peak_disk, peak_runs, peak_readers) = reader
        .owner
        .0
        .work
        .lock()
        .as_ref()
        .expect("owner is live")
        .observed_bounds();
    for (key, value) in expected {
        let record = reader
            .next_record()?
            .expect("every input record must be returned");
        assert_eq!(record.key(), key);
        assert_eq!(record.value(), value);
    }
    assert!(reader.next_record()?.is_none());
    assert!(reader.next_record()?.is_none());
    assert_eq!(scratch_owners(engine)?, 0);
    drop(reader);
    assert_eq!(memory.used(), 0);
    Ok((memory.peak(), peak_disk, peak_runs, peak_readers))
}

#[test]
fn should_return_stable_sorted_records_with_bounded_four_way_merges_as_input_grows(
) -> MidgeResult<()> {
    // Arrange
    let (_directory, engine) = open_local()?;

    // Act
    let smaller = compare_sort(&engine, 512)?;
    let larger = compare_sort(&engine, 4096)?;

    // Assert
    assert!(larger.1 > smaller.1);
    for (memory, disk, runs, readers) in [smaller, larger] {
        assert!(memory <= LIMITS.memory_bytes);
        assert!(disk > 0 && disk <= LIMITS.disk_bytes);
        assert!((runs::FAN_IN..=32).contains(&runs));
        assert_eq!(readers, runs::FAN_IN);
    }
    Ok(())
}

#[test]
fn should_charge_cloud_scratch_to_the_hybrid_disk_ledger_until_files_are_removed() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let engine =
        Engine::open(OpenOptions::cloud_simulated(directory.path(), "scratch", "ledger").build()?)?;
    let scratch_bytes = || {
        engine
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics")
            .local_storage
            .expect("cloud disk budget")
            .usage
            .transaction_spill_bytes
    };
    let mut first = engine.open_ordered_scratch(LIMITS)?;
    let mut second = engine.open_ordered_scratch(LIMITS)?;

    // Act
    push_rows(&mut first, 256)?;
    let first_bytes = scratch_bytes();
    assert!(first_bytes > 0);
    push_rows(&mut second, 256)?;
    assert_eq!(scratch_bytes(), first_bytes * 2);
    first.cancellation_handle().cancel();

    // Assert
    assert_eq!(scratch_bytes(), first_bytes);
    assert_eq!(scratch_owners(&engine)?, 1);
    assert!(matches!(
        first.push(b"a", b"b"),
        Err(MidgeError::Aborted(_))
    ));
    drop(second);
    assert_eq!(scratch_bytes(), 0);
    assert_eq!(scratch_owners(&engine)?, 0);
    Ok(())
}

#[test]
fn should_keep_records_in_memory_when_only_smaller_sort_buffer_growth_fits() -> MidgeResult<()> {
    // Arrange: leave room for the old sixteen slots and exactly seventeen new slots.
    let (_directory, engine) = open_local()?;
    let baseline = engine.open_ordered_scratch(LIMITS)?;
    let memory = baseline
        .owner
        .0
        .work
        .lock()
        .as_ref()
        .expect("owner is live")
        .observed_bounds()
        .0;
    let memory_bytes = memory.used()
        + 17 * reserve_record(&memory, 2)?.bytes()
        + (16 + 17) * size_of::<runs::Item>();
    drop(baseline);
    let mut writer = engine.open_ordered_scratch(OrderedScratchLimits {
        memory_bytes,
        disk_bytes: 0,
    })?;

    // Act
    for key in (0..17_u8).rev() {
        writer.push(&[key], &[key + 17])?;
    }
    let mut reader = writer.finish()?;

    // Assert
    let (accounting, disk, _, _) = reader
        .owner
        .0
        .work
        .lock()
        .as_ref()
        .expect("owner is live")
        .observed_bounds();
    assert_eq!(disk, 0);
    assert!(accounting.peak() <= memory_bytes);
    for key in 0..17_u8 {
        let record = reader.next_record()?.expect("record is present");
        assert_eq!(record.key(), &[key]);
        assert_eq!(record.value(), &[key + 17]);
    }
    assert!(reader.next_record()?.is_none());
    assert_eq!(scratch_owners(&engine)?, 0);
    Ok(())
}
