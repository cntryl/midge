mod config;
pub mod executor;
pub(crate) mod layout;
mod repair;
pub mod strategy;

#[cfg(test)]
mod fragment_tests;
#[cfg(test)]
mod grandparent_tests;
#[cfg(test)]
mod reader_metadata_tests;
#[cfg(test)]
mod ttl_gc_tests;
#[cfg(test)]
mod v6_tests;

pub(crate) use config::{
    OpenCompactionConfig, DEFAULT_COMPACTION_MEMORY_LIMIT, DEFAULT_TARGET_SST_SIZE,
};
pub use executor::GrandparentOverlap;
pub use strategy::{CompactionPlan, Compactor, LeveledCompactionConfig};

use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::FsError;
#[cfg(test)]
use cntryl_midge_core::types::EntryType;
use cntryl_midge_table::sst::fs::fs_relative_sst_path;
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;

/// Executes a compaction plan by merging per-SST streams directly into one
/// output SST file. This function performs:
///   1. Input SST discovery
///   2. Streaming merge across all inputs (sorted, deduped)
///   3. Tombstone filtering
///   4. Delegation to `SstFactory` to create new SST files
///
/// This is intentionally thin — the heavy lifting is inside `executor::*`
/// which performs the actual merge and write pipeline.
///
/// Outputs are written to `output_dir`, a location in the factory's output
/// filesystem; the runtime's factory is rooted at the SST directory, so it
/// passes an empty path. Output filenames use canonical SST names:
/// `{cf_id:06}_{level:02}_{generation:020}_{partition:010}.sst`.
#[cfg(test)]
pub fn execute_compaction(
    plan: &CompactionPlan,
    sst_factory: &dyn cntryl_midge_table::sst::SstFactory,
    output_dir: &Path,
    abort_check: Option<&dyn Fn() -> bool>,
) -> MidgeResult<Vec<String>> {
    execute_compaction_with_output_sink(plan, sst_factory, output_dir, abort_check, None, None)
}

#[cfg(test)]
pub(crate) fn execute_compaction_with_overlap_roll_counter(
    plan: &CompactionPlan,
    sst_factory: &dyn cntryl_midge_table::sst::SstFactory,
    output_dir: &Path,
    counter: std::sync::Arc<std::sync::atomic::AtomicU64>,
) -> MidgeResult<Vec<String>> {
    execute_compaction_at_target(
        plan,
        CompactionResources {
            target_sst_size: plan.target_sst_size,
            source_fan_in: LeveledCompactionConfig::default().max_compaction_input_files,
            budget: cntryl_midge_core::common::resource_budget::ResourceBudget::new(
                plan.compaction_memory_limit,
            ),
            grandparent_overlap_rolls: Some(counter),
        },
        sst_factory,
        output_dir,
        None,
        None,
        CompactionStaging::default(),
    )
}

pub(crate) type CompactionOutputSink<'a> = dyn Fn(
        &str,
        &Path,
        &cntryl_midge_core::common::resource_budget::ResourceBudget,
        Option<&cntryl_midge_table::sst::traits::FinalizedSst>,
    ) -> MidgeResult<()>
    + 'a;

#[cfg(test)]
pub(crate) fn execute_compaction_with_output_sink(
    plan: &CompactionPlan,
    sst_factory: &dyn cntryl_midge_table::sst::SstFactory,
    output_dir: &Path,
    abort_check: Option<&dyn Fn() -> bool>,
    output_sink: Option<&CompactionOutputSink<'_>>,
    output_size_limit: Option<usize>,
) -> MidgeResult<Vec<String>> {
    execute_compaction_at_target(
        plan,
        CompactionResources {
            target_sst_size: plan.target_sst_size,
            source_fan_in: LeveledCompactionConfig::default().max_compaction_input_files,
            budget: cntryl_midge_core::common::resource_budget::ResourceBudget::new(
                plan.compaction_memory_limit,
            ),
            grandparent_overlap_rolls: None,
        },
        sst_factory,
        output_dir,
        abort_check,
        output_sink,
        CompactionStaging {
            output_size_limit,
            ..CompactionStaging::default()
        },
    )
}

pub(crate) struct CompactionResources {
    pub(crate) target_sst_size: usize,
    pub(crate) source_fan_in: usize,
    pub(crate) budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
    pub(crate) grandparent_overlap_rolls: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct CompactionStaging<'a> {
    pub(crate) output_size_limit: Option<usize>,
    pub(crate) reserve: Option<&'a dyn Fn(usize) -> MidgeResult<()>>,
    pub(crate) resident_scratch: usize,
}

impl CompactionStaging<'_> {
    fn reserve_output(&self, encoded_bound: usize) -> MidgeResult<()> {
        if let Some(reserve) = self.reserve {
            // The streaming body and the destination temporary file coexist
            // until the final copy is persisted and the body is removed.
            reserve(
                self.resident_scratch
                    .saturating_add(encoded_bound.saturating_mul(2)),
            )?;
        }
        Ok(())
    }
}

pub(crate) fn execute_compaction_at_target(
    plan: &CompactionPlan,
    resources: CompactionResources,
    sst_factory: &dyn cntryl_midge_table::sst::SstFactory,
    output_dir: &Path,
    abort_check: Option<&dyn Fn() -> bool>,
    output_sink: Option<&CompactionOutputSink<'_>>,
    mut staging: CompactionStaging<'_>,
) -> MidgeResult<Vec<String>> {
    if plan.input_files != strategy::combined_input_files(&plan.source_files, &plan.target_files) {
        return Err(MidgeError::Corruption(
            "compaction replacement set differs from source and target inputs".into(),
        ));
    }

    validate_compaction_purpose(plan)?;

    // An empty plan is a planner no-op and must not create an unreferenced
    // output. The executor separately rejects non-empty plans whose selected
    // inputs decode to no versions or range tombstones.
    if plan.input_files.is_empty() {
        return Ok(Vec::new());
    }

    if matches!(plan.purpose, strategy::CompactionPurpose::Fragment { .. }) {
        return execute_fragmentation(
            plan,
            &resources,
            sst_factory,
            output_dir,
            abort_check,
            output_sink,
            staging,
        );
    }
    let same_level_repair = matches!(plan.purpose, strategy::CompactionPurpose::Repair);

    // --- 1. Open bounded source streams and chained level spans ------------
    let budget = resources.budget;
    let target_sst_size = resources.target_sst_size;
    let fan_in = resources.source_fan_in;
    let mut scratch = if same_level_repair && plan.source_files.len() > fan_in {
        executor::ensure_compaction_not_aborted(abort_check)?;
        let admitted_scratch = match staging.output_size_limit {
            Some(limit) => limit,
            None => repair::RepairScratch::local_capacity(sst_factory)?,
        };
        executor::ensure_compaction_not_aborted(abort_check)?;
        Some(repair::RepairScratch::new(
            sst_factory,
            output_dir,
            admitted_scratch,
        )?)
    } else {
        None
    };
    let repaired_sources = if let Some(scratch) = &mut scratch {
        let sources = scratch.merge_runs(
            sst_factory,
            &plan.source_files,
            fan_in,
            &budget,
            abort_check,
            staging,
        )?;
        staging.resident_scratch = scratch.used_bytes();
        Some(sources)
    } else {
        None
    };
    let inputs = executor::collect_compaction_stream_inputs(
        sst_factory,
        repaired_sources.as_deref().unwrap_or(&plan.source_files),
        &plan.target_files,
        plan.source_level,
        same_level_repair,
        &budget,
        abort_check,
    )?;

    // --- 2. K-way merge, deduplicate, and write partitioned outputs --------
    let outputs = executor::write_partitioned_compaction_outputs(
        sst_factory,
        output_dir,
        inputs,
        &budget,
        &executor::PartitionOutputConfig {
            cf_id: plan.cf_id,
            target_level: plan.target_level,
            generation: plan.output_seq,
            target_sst_size: bounded_partition_target_size(
                target_sst_size,
                plan.compaction_memory_limit,
            ),
            tombstone_gc: executor::TombstoneGcPolicy {
                snapshot_horizon: plan.snapshot_horizon,
                point_eligible: plan.point_tombstone_gc_eligible,
                range_eligible: plan.range_tombstone_gc_eligible,
            },
            staging,
            grandparent_overlap: &plan.grandparent_overlap,
            grandparent_overlap_rolls: resources.grandparent_overlap_rolls,
        },
        abort_check,
        output_sink,
    )?;
    if let Some(error) = scratch.as_mut().and_then(|scratch| scratch.cleanup().err()) {
        cleanup_repair_outputs(sst_factory, output_dir, &outputs);
        return Err(error);
    }
    Ok(outputs)
}

fn cleanup_repair_outputs(
    sst_factory: &dyn cntryl_midge_table::sst::SstFactory,
    output_dir: &Path,
    outputs: &[String],
) {
    let fs = sst_factory.output_fs();
    for name in outputs {
        let path = output_dir.join(name);
        if let Err(cleanup_error) = fs_relative_sst_path(&fs, &path)
            .and_then(|key| fs.remove_file(&key).map_err(FsError::into_midge))
        {
            tracing::warn!(file = %path.display(), %cleanup_error, "retaining unpublished repair output after scratch cleanup failure");
        }
    }
}

fn validate_compaction_purpose(plan: &CompactionPlan) -> MidgeResult<()> {
    let valid = match &plan.purpose {
        strategy::CompactionPurpose::Merge => plan.source_level != plan.target_level,
        strategy::CompactionPurpose::Repair | strategy::CompactionPurpose::Fragment { .. } => {
            plan.source_level == plan.target_level
                && plan.source_level > 0
                && plan.target_files.is_empty()
                && !plan.point_tombstone_gc_eligible
                && !plan.range_tombstone_gc_eligible
                && (!matches!(plan.purpose, strategy::CompactionPurpose::Fragment { .. })
                    || plan.source_files.len() == 1)
        }
    };
    if !valid {
        return Err(MidgeError::Corruption(
            "compaction purpose differs from its level, input, or tombstone retention contract"
                .into(),
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn execute_fragmentation(
    plan: &CompactionPlan,
    resources: &CompactionResources,
    sst_factory: &dyn cntryl_midge_table::sst::SstFactory,
    output_dir: &Path,
    abort_check: Option<&dyn Fn() -> bool>,
    output_sink: Option<&CompactionOutputSink<'_>>,
    staging: CompactionStaging<'_>,
) -> MidgeResult<Vec<String>> {
    let inputs = executor::collect_compaction_stream_inputs(
        sst_factory,
        &plan.source_files,
        &[],
        plan.source_level,
        true,
        &resources.budget,
        abort_check,
    )?;
    executor::write_fragmented_compaction_outputs(
        sst_factory,
        output_dir,
        plan,
        bounded_partition_target_size(resources.target_sst_size, plan.compaction_memory_limit),
        inputs,
        &resources.budget,
        abort_check,
        output_sink,
        staging,
    )
}

fn bounded_partition_target_size(configured_target: usize, compaction_pool: usize) -> usize {
    // Keep the ordinary writer target below the pool while leaving room for
    // the final block, metadata and an indivisible key. The runtime selects
    // any stricter target required by its publication policy.
    configured_target.min((compaction_pool / 2).max(1))
}

/// Construct the output filename for a completed compaction.
/// This is stable and predictable for crash recovery and manifest logging.
///
/// File names encode CF, target level, and creation sequence with fixed-width
/// numeric fields so plain directory/object-store listings sort predictably.
#[cfg(test)]
fn output_filename(plan: &CompactionPlan, partition: u32, output_dir: &Path) -> PathBuf {
    output_dir.join(cntryl_midge_core::cloud_layout::compaction_file_name(
        plan.cf_id,
        plan.target_level,
        plan.output_seq,
        partition,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cntryl_midge_core::io::FsError;
    use cntryl_midge_table::sst::traits::SstFactory;
    use tempfile::tempdir;

    #[test]
    fn should_retain_range_tombstone_when_planned_with_incomplete_unselected_bounds(
    ) -> MidgeResult<()> {
        // Arrange
        let directory = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(directory.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let source_name = "source.sst";
        let covered_name = "covered.sst";
        let incomplete_name = "incomplete-disjoint.sst";
        let mut source = factory.create()?;
        source.add_range_tombstone(b"b", b"m", 2)?;
        source.finish_to_path(&directory.path().join(source_name))?;
        let mut covered = factory.create()?;
        covered.add_with_meta(
            b"h",
            Some(b"covered"),
            1,
            cntryl_midge_core::types::EntryType::Put,
            None,
        )?;
        covered.finish_to_path(&directory.path().join(covered_name))?;
        let mut incomplete = factory.create()?;
        incomplete.add_with_meta(
            b"z",
            Some(b"outside"),
            1,
            cntryl_midge_core::types::EntryType::Put,
            None,
        )?;
        incomplete.finish_to_path(&directory.path().join(incomplete_name))?;
        let files = vec![
            test_file_meta(directory.path(), source_name, 0, (b"b", b"m"), (2, 2), true)?,
            test_file_meta(
                directory.path(),
                covered_name,
                1,
                (b"h", b"h"),
                (1, 1),
                true,
            )?,
            test_file_meta(
                directory.path(),
                incomplete_name,
                1,
                (b"z", b"z"),
                (1, 1),
                false,
            )?,
        ];
        let compactor = Compactor::with_config(LeveledCompactionConfig {
            l0_compaction_threshold: 1,
            ..LeveledCompactionConfig::default()
        });
        let mut plan = compactor
            .pick_compaction(&files, 0)?
            .expect("L0 range delete should produce compaction work");
        plan.output_seq = 700;
        assert!(plan.source_files.iter().any(|name| name == source_name));
        assert!(plan.target_files.iter().any(|name| name == covered_name));
        assert!(!plan.input_files.iter().any(|name| name == incomplete_name));
        assert!(plan.point_tombstone_gc_eligible);
        assert!(!plan.range_tombstone_gc_eligible);

        // Act
        let outputs = execute_compaction(&plan, &factory, directory.path(), None)?;

        // Assert
        assert_eq!(outputs.len(), 1);
        let reader = factory.open(std::path::Path::new(&outputs[0]))?;
        assert_eq!(reader.range_tombstones().len(), 1);
        let versions = reader
            .raw_version_cursor(None, None)?
            .collect::<MidgeResult<Vec<_>>>()?;
        assert!(versions.iter().any(|version| {
            version.key == b"h" && version.value.as_deref() == Some(b"covered")
        }));
        assert!(directory.path().join(incomplete_name).exists());
        Ok(())
    }

    fn test_file_meta(
        directory: &std::path::Path,
        name: &str,
        level: u32,
        key_bounds: (&[u8], &[u8]),
        sequence_bounds: (u64, u64),
        key_bounds_complete: bool,
    ) -> MidgeResult<cntryl_midge_durability::metadata::FileMeta> {
        let bytes = std::fs::read(directory.join(name))?;
        Ok(cntryl_midge_durability::metadata::FileMeta {
            name: name.to_string(),
            level,
            size_bytes: u64::try_from(bytes.len()).expect("SST size fits u64"),
            content_crc32c: Some(crc32c::crc32c(&bytes)),
            cf_id: 0,
            smallest_key: Some(key_bounds.0.to_vec()),
            largest_key: Some(key_bounds.1.to_vec()),
            smallest_seq: Some(sequence_bounds.0),
            largest_seq: Some(sequence_bounds.1),
            key_bounds_complete,
            ..Default::default()
        })
    }

    #[test]
    fn should_merge_repair_component_above_fan_in_without_losing_tombstone_or_ttl(
    ) -> MidgeResult<()> {
        // Arrange
        let dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096)
            .with_compaction_scratch_directory(dir.path().join(".flush-staging"));
        let mut plan = CompactionPlan::new(0, 1, 1).with_output_seq(400);
        plan.compaction_memory_limit = 8 * 1024 * 1024;
        plan.snapshot_horizon = Some(2);
        for index in 0..=64_u64 {
            let name = format!("input-{index:03}.sst");
            let mut writer = factory.create()?;
            writer.add_with_meta(
                b"key",
                Some(&[u8::try_from(index).expect("index fits")]),
                index + 1,
                cntryl_midge_core::types::EntryType::Put,
                Some(10_000),
            )?;
            if index == 0 {
                writer.add_range_tombstone(b"a", b"z", 1)?;
            }
            writer.finish_to_path(&dir.path().join(&name))?;
            plan.add_test_source(name);
        }

        // Act
        let outputs = execute_compaction_at_target(
            &plan,
            CompactionResources {
                target_sst_size: plan.target_sst_size,
                source_fan_in: 3,
                budget: cntryl_midge_core::common::resource_budget::ResourceBudget::new(
                    plan.compaction_memory_limit,
                ),
                grandparent_overlap_rolls: None,
            },
            &factory,
            dir.path(),
            None,
            None,
            CompactionStaging::default(),
        )?;

        // Assert
        assert_ne!(outputs.len(), 0);
        let reader = factory.open(Path::new(&outputs[0]))?;
        assert!(
            matches!(reader.get_state_at_with_time(b"key", u64::MAX, 100)?,
            cntryl_midge_core::types::KeyState::Value(value, 65, Some(10_000), _) if value.as_ref() == [64])
        );
        assert!(reader.range_tombstones().iter().any(|range| range.seq == 1));
        assert!(dir.path().join("input-000.sst").exists());
        assert_eq!(
            std::fs::read_dir(dir.path().join(".compaction-repair"))?.count(),
            0
        );
        Ok(())
    }

    #[test]
    fn should_merge_hybrid_repair_inputs_through_local_scratch() -> MidgeResult<()> {
        // Arrange
        let directory = tempdir()?;
        let local_dir = directory.path().join("local");
        let remote_dir = directory.path().join("remote");
        std::fs::create_dir_all(&local_dir)?;
        std::fs::create_dir_all(remote_dir.join("sst"))?;
        let local: std::sync::Arc<dyn cntryl_midge_core::io::Fs> = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(&local_dir).map_err(FsError::into_midge)?,
        );
        let input_factory = cntryl_midge_table::sst::FsSstFactoryIo::new(local.clone(), 4096);
        let cloud = std::sync::Arc::new(cntryl_midge_storage::filesystem::FileSystem::new(
            &remote_dir,
        )?);
        let remote_reads = std::sync::Arc::new(cntryl_midge_storage::remote_sst::RemoteSstFs::new(
            local,
            cloud,
            std::time::Duration::from_secs(5),
        ));
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(remote_reads, 4096)
            .with_compaction_scratch_directory(local_dir.join(".flush-staging"));
        let mut plan = CompactionPlan::new(0, 1, 1).with_output_seq(402);
        plan.compaction_memory_limit = 8 * 1024 * 1024;
        for index in 0..5_u64 {
            let name = format!("input-{index}.sst");
            let mut writer = input_factory.create()?;
            writer.add_with_meta(
                b"key",
                Some(&[u8::try_from(index).expect("small index")]),
                index + 1,
                EntryType::Put,
                None,
            )?;
            writer.finish_to_path(&local_dir.join(&name))?;
            std::fs::copy(local_dir.join(&name), remote_dir.join("sst").join(&name))?;
            plan.add_test_source(name);
        }

        // Act
        let outputs = execute_compaction_at_target(
            &plan,
            CompactionResources {
                target_sst_size: plan.target_sst_size,
                source_fan_in: 2,
                budget: cntryl_midge_core::common::resource_budget::ResourceBudget::new(
                    plan.compaction_memory_limit,
                ),
                grandparent_overlap_rolls: None,
            },
            &factory,
            &local_dir,
            None,
            None,
            CompactionStaging::default(),
        )?;

        // Assert
        let reader = input_factory.open(Path::new(&outputs[0]))?;
        assert!(
            matches!(reader.get_state_at_with_time(b"key", u64::MAX, 0)?,
            cntryl_midge_core::types::KeyState::Value(value, 5, None, _) if value.as_ref() == [4])
        );
        assert_eq!(
            std::fs::read_dir(local_dir.join(".compaction-repair"))?.count(),
            0
        );
        assert!(plan
            .source_files
            .iter()
            .all(|name| local_dir.join(name).exists()));
        Ok(())
    }

    #[test]
    fn should_keep_repair_inputs_when_scratch_budget_or_equal_sequence_proof_fails(
    ) -> MidgeResult<()> {
        // Arrange
        let dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096)
            .with_compaction_scratch_directory(dir.path().join(".flush-staging"));
        let mut plan = CompactionPlan::new(0, 1, 1).with_output_seq(401);
        plan.compaction_memory_limit = 8 * 1024 * 1024;
        for index in 0..=64_u64 {
            let name = format!("input-{index:03}.sst");
            let mut writer = factory.create()?;
            writer.add_with_meta(
                b"key",
                Some(if index == 64 {
                    b"conflict"
                } else {
                    b"original"
                }),
                1,
                cntryl_midge_core::types::EntryType::Put,
                None,
            )?;
            writer.finish_to_path(&dir.path().join(&name))?;
            plan.add_test_source(name);
        }

        // Act
        let exhausted =
            execute_compaction_with_output_sink(&plan, &factory, dir.path(), None, None, Some(1));
        let conflicting = execute_compaction(&plan, &factory, dir.path(), None);

        // Assert
        assert!(matches!(exhausted, Err(MidgeError::ResourceLimit(_))));
        assert!(matches!(conflicting, Err(MidgeError::Corruption(_))));
        assert!(plan
            .source_files
            .iter()
            .all(|name| dir.path().join(name).exists()));
        assert_eq!(
            std::fs::read_dir(dir.path().join(".compaction-repair"))?.count(),
            0
        );
        Ok(())
    }

    #[test]
    fn should_compact_legacy_oversized_uncompressed_entry_without_losing_readability(
    ) -> MidgeResult<()> {
        use cntryl_midge_core::codec::{
            CompressionAlgo, CompressionPolicy, MAX_DECOMPRESSED_BLOCK_SIZE,
        };

        // Arrange: reproduce the pre-admission writer's on-disk bytes directly.
        let dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(dir.path()).map_err(FsError::into_midge)?,
        );
        let value = vec![b'v'; MAX_DECOMPRESSED_BLOCK_SIZE];
        cntryl_midge_table::sst::fs::factory_io::write_legacy_oversized_uncompressed_sst(
            std::sync::Arc::clone(&fs) as std::sync::Arc<dyn cntryl_midge_core::io::Fs>,
            &dir.path().join("legacy.sst"),
            b"legacy",
            value.clone(),
            7,
        )?;

        for algo in [
            CompressionAlgo::None,
            CompressionAlgo::Lz4,
            CompressionAlgo::Zstd3,
        ] {
            let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs.clone(), 4096)
                .with_compression_policy(CompressionPolicy::Fixed(algo));
            assert!(
                matches!(factory.open(Path::new("legacy.sst"))?.get_state(b"legacy")?,
                cntryl_midge_core::types::KeyState::Value(actual, _, _, _) if actual.as_ref() == value.as_slice())
            );
            let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(42);
            plan.compaction_memory_limit = 1024 * 1024 * 1024;
            plan.add_test_source("legacy.sst".to_string());

            // Act
            let outputs = execute_compaction(&plan, &factory, dir.path(), None)?;

            // Assert
            let reader = factory.open(Path::new(&outputs[0]))?;
            assert!(matches!(reader.get_state(b"legacy")?,
                cntryl_midge_core::types::KeyState::Value(actual, _, _, _) if actual.as_ref() == value.as_slice()));
            assert!(matches!(
                reader.get_state(b"legacy")?,
                cntryl_midge_core::types::KeyState::Value(_, 7, Some(u64::MAX), _)
            ));
            assert!(dir.path().join("legacy.sst").exists());
        }
        Ok(())
    }

    #[test]
    fn should_roll_range_only_output_before_pending_metadata_exceeds_local_staging(
    ) -> MidgeResult<()> {
        // Arrange
        let dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let mut writer = factory.create()?;
        for index in 0..128_u8 {
            let mut start = vec![b'a'; 64];
            start[0] = index;
            let mut end = start.clone();
            end.push(b'z');
            writer.add_range_tombstone(&start, &end, u64::from(index) + 1)?;
        }
        writer.finish_to_path(&dir.path().join("ranges.sst"))?;
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(100);
        plan.add_test_source("ranges.sst");
        plan.target_sst_size = 128 * 1024;
        let observed = std::cell::RefCell::new(Vec::new());
        let sink =
            |name: &str,
             path: &Path,
             _budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
             _summary: Option<&cntryl_midge_table::sst::traits::FinalizedSst>| {
                let reader = factory.open(Path::new(name))?;
                observed
                    .borrow_mut()
                    .extend(reader.range_tombstones().into_iter().map(|range| range.seq));
                std::fs::remove_file(path)?;
                Ok(())
            };

        // Act
        let outputs = execute_compaction_with_output_sink(
            &plan,
            &factory,
            dir.path(),
            None,
            Some(&sink),
            Some(64 * 1024),
        )?;

        // Assert
        assert!(outputs.len() > 1);
        assert_eq!(*observed.borrow(), (1..=128_u64).collect::<Vec<_>>());
        assert_eq!(std::fs::read_dir(dir.path())?.count(), 1);
        Ok(())
    }

    #[test]
    fn should_roll_range_only_partition_when_local_tombstones_exceed_target() -> MidgeResult<()> {
        // Arrange: local deployments have no output size limit, so only the
        // soft target can roll. A span of range tombstones with no surviving
        // points must still roll instead of holding every tombstone at once.
        let dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let mut writer = factory.create()?;
        for index in 0..512_u32 {
            let mut start = index.to_be_bytes().to_vec();
            start.extend_from_slice(&[b'a'; 60]);
            let mut end = start.clone();
            end.push(b'z');
            writer.add_range_tombstone(&start, &end, u64::from(index) + 1)?;
        }
        writer.finish_to_path(&dir.path().join("ranges.sst"))?;
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(100);
        plan.add_test_source("ranges.sst");
        plan.target_sst_size = 16 * 1024;
        let observed = std::cell::RefCell::new(Vec::new());
        let sink =
            |name: &str,
             path: &Path,
             _budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
             _summary: Option<&cntryl_midge_table::sst::traits::FinalizedSst>| {
                let reader = factory.open(Path::new(name))?;
                observed
                    .borrow_mut()
                    .extend(reader.range_tombstones().into_iter().map(|range| range.seq));
                std::fs::remove_file(path)?;
                Ok(())
            };

        // Act
        let outputs = execute_compaction_with_output_sink(
            &plan,
            &factory,
            dir.path(),
            None,
            Some(&sink),
            None,
        )?;

        // Assert
        assert!(
            (2..=16).contains(&outputs.len()),
            "range-only span must roll near its target, not per tombstone: {} output(s)",
            outputs.len()
        );
        assert_eq!(*observed.borrow(), (1..=512_u64).collect::<Vec<_>>());
        Ok(())
    }

    #[test]
    fn should_roll_before_next_key_when_individual_records_fit_local_staging() -> MidgeResult<()> {
        // Arrange
        let dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096)
            .with_compression_policy(cntryl_midge_core::codec::CompressionPolicy::Fixed(
                cntryl_midge_core::codec::CompressionAlgo::None,
            ));
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(99);
        plan.target_sst_size = 128 * 1024;
        for index in 0..12_u8 {
            let name = format!("input-{index}.sst");
            let mut writer = factory.create()?;
            writer.add_with_meta(
                &[index],
                Some(&vec![index; 96 * 1024]),
                1,
                EntryType::Put,
                None,
            )?;
            writer.finish_to_path(&dir.path().join(&name))?;
            plan.add_test_source(name);
        }
        let observed = std::cell::RefCell::new(Vec::new());
        let sink =
            |name: &str,
             path: &Path,
             _budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
             _summary: Option<&cntryl_midge_table::sst::traits::FinalizedSst>| {
                assert!(std::fs::metadata(path)?.len() <= 256 * 1024);
                let reader = factory.open(Path::new(name))?;
                let entries = reader.scan_range_raw_state(None, None)?;
                observed
                    .borrow_mut()
                    .extend(entries.into_iter().map(|(key, _)| key[0]));
                std::fs::remove_file(path)?;
                Ok(())
            };

        // Act
        let outputs = execute_compaction_with_output_sink(
            &plan,
            &factory,
            dir.path(),
            None,
            Some(&sink),
            Some(256 * 1024),
        )?;

        // Assert
        assert_eq!(*observed.borrow(), (0..12_u8).collect::<Vec<_>>());
        assert_eq!(outputs.len(), 12);
        assert_eq!(
            std::fs::read_dir(dir.path())?.count(),
            12,
            "only authoritative inputs remain"
        );
        Ok(())
    }

    #[test]
    fn should_reject_indivisible_output_before_persisting_when_local_partition_limit_is_exceeded(
    ) -> MidgeResult<()> {
        // Arrange
        let dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let mut writer = factory.create()?;
        writer.add_with_meta(
            b"large",
            Some(&vec![b'v'; 128 * 1024]),
            1,
            EntryType::Put,
            None,
        )?;
        writer.finish_to_path(&dir.path().join("input.sst"))?;
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(1);
        plan.add_test_source("input.sst");

        // Act
        let result = execute_compaction_with_output_sink(
            &plan,
            &factory,
            dir.path(),
            None,
            None,
            Some(64 * 1024),
        );

        // Assert
        assert!(matches!(result, Err(MidgeError::ResourceLimit(_))));
        assert_eq!(
            std::fs::read_dir(dir.path())?.count(),
            1,
            "only the authoritative input remains"
        );
        Ok(())
    }

    #[test]
    fn should_drain_each_completed_partition_before_building_the_next_output() -> MidgeResult<()> {
        // Arrange
        let dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096)
            .with_compression_policy(cntryl_midge_core::codec::CompressionPolicy::Fixed(
                cntryl_midge_core::codec::CompressionAlgo::None,
            ));
        let mut writer = factory.create()?;
        for index in 0..100u32 {
            writer.add_with_meta(
                &index.to_be_bytes(),
                Some(&vec![b'v'; 1024]),
                1,
                EntryType::Put,
                None,
            )?;
        }
        writer.finish_to_path(&dir.path().join("input.sst"))?;
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(1);
        plan.add_test_source("input.sst");
        plan.target_sst_size = 32 * 1024;
        plan.compaction_memory_limit = 128 * 1024;
        let drained = std::cell::RefCell::new(Vec::new());
        let sink =
            |name: &str,
             path: &Path,
             _budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
             _summary: Option<&cntryl_midge_table::sst::traits::FinalizedSst>| {
                for previous in drained.borrow().iter() {
                    assert!(
                        !dir.path().join(previous).exists(),
                        "previous partitions must be gone before advancing"
                    );
                }
                std::fs::remove_file(path)?;
                drained.borrow_mut().push(name.to_string());
                Ok(())
            };

        // Act
        let outputs = execute_compaction_with_output_sink(
            &plan,
            &factory,
            dir.path(),
            None,
            Some(&sink),
            None,
        )?;

        // Assert
        assert!(outputs.len() > 1 && outputs.len() < 100, "a non-cloud sink must preserve configured rollover instead of emitting one SST per key; outputs={}", outputs.len());
        assert_eq!(outputs, *drained.borrow());
        assert!(
            dir.path().join("input.sst").exists(),
            "input authority remains untouched"
        );
        Ok(())
    }

    #[test]
    fn should_bound_partition_target_below_compaction_upload_reserve() {
        // Arrange
        let configured_target = 512 * 1024 * 1024;
        let compaction_pool = 256 * 1024 * 1024;

        // Act
        let target = bounded_partition_target_size(configured_target, compaction_pool);

        // Assert
        assert_eq!(target, 128 * 1024 * 1024);
        assert_eq!(bounded_partition_target_size(4096, compaction_pool), 4096);
    }

    // ============================================================================
    // Tests for output_filename invariant: stable, zero-padded naming
    // ============================================================================

    #[test]
    fn should_format_output_filename_with_zero_padded_sequence() {
        // Arrange
        let plan = CompactionPlan::new(0, 0, 1).with_output_seq(42);
        let cf_dir = Path::new("cf_00");

        // Act
        let filename = output_filename(&plan, 0, cf_dir);

        // Assert: should be fixed-width and lex-sortable
        assert_eq!(
            filename,
            PathBuf::from("cf_00/000000_01_00000000000000000042_0000000000.sst")
        );
    }

    #[test]
    fn should_format_compaction_output_with_canonical_lex_sortable_sst_name() {
        // Arrange
        let plan = CompactionPlan::new(7, 0, 2).with_output_seq(42);
        let output_dir = Path::new("sst");

        let filename = output_filename(&plan, 0, output_dir);

        // Act
        // Assert
        assert_eq!(
            filename,
            PathBuf::from("sst/000007_02_00000000000000000042_0000000000.sst")
        );
    }

    #[test]
    fn should_preserve_cf_directory_path_when_generating_filename() {
        // Arrange
        let plan = CompactionPlan::new(0, 0, 1).with_output_seq(1);
        let cf_dir = Path::new("data/cf_00");

        // Act
        let filename = output_filename(&plan, 0, cf_dir);

        // Assert: directory structure preserved
        assert_eq!(
            filename,
            PathBuf::from("data/cf_00/000000_01_00000000000000000001_0000000000.sst")
        );
    }

    #[test]
    fn should_handle_large_sequence_numbers_when_formatting() {
        // Arrange
        let plan = CompactionPlan::new(0, 0, 1).with_output_seq(999_999_999);
        let cf_dir = Path::new("cf_01");

        // Act
        let filename = output_filename(&plan, 0, cf_dir);

        // Assert: large numbers formatted correctly
        assert_eq!(
            filename,
            PathBuf::from("cf_01/000000_01_00000000000999999999_0000000000.sst")
        );
    }

    #[test]
    fn should_produce_lexicographically_sortable_filenames() {
        // Arrange: two plans with different sequences
        let plan_low = CompactionPlan::new(0, 0, 1).with_output_seq(1);
        let plan_mid = CompactionPlan::new(0, 0, 1).with_output_seq(10);
        let plan_high = CompactionPlan::new(0, 0, 1).with_output_seq(100);
        let cf_dir = Path::new("cf_00");

        // Act
        let filename_low = output_filename(&plan_low, 0, cf_dir);
        let filename_mid = output_filename(&plan_mid, 0, cf_dir);
        let filename_high = output_filename(&plan_high, 0, cf_dir);

        // Assert: filenames should sort correctly lexicographically
        let mut filenames = vec![
            filename_high
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap()
                .to_string(),
            filename_low
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap()
                .to_string(),
            filename_mid
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap()
                .to_string(),
        ];
        filenames.sort();

        let expected = vec![
            "000000_01_00000000000000000001_0000000000.sst",
            "000000_01_00000000000000000010_0000000000.sst",
            "000000_01_00000000000000000100_0000000000.sst",
        ];
        assert_eq!(filenames, expected);
    }

    #[test]
    fn should_handle_zero_sequence_number_when_formatting() {
        // Arrange
        let plan = CompactionPlan::new(0, 0, 1).with_output_seq(0);
        let cf_dir = Path::new("cf_00");

        // Act
        let filename = output_filename(&plan, 0, cf_dir);

        // Assert
        assert_eq!(
            filename,
            PathBuf::from("cf_00/000000_01_00000000000000000000_0000000000.sst")
        );
    }

    #[test]
    fn should_create_leveled_compaction_config_with_default_values() {
        // Arrange
        // (default config)

        // Act
        let config = LeveledCompactionConfig::default();

        // Assert
        assert_eq!(config.l0_compaction_threshold, 4 * 1024 * 1024);
        assert_eq!(config.l0_file_count_threshold, 4);
        assert_eq!(config.level_multiplier, 10);
        assert_eq!(config.l1_target_size, 40 * 1024 * 1024);
        assert_eq!(config.max_levels, 7);
    }

    #[test]
    fn should_produce_no_output_given_empty_compaction_input() -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let plan = CompactionPlan::new(0, 0, 1).with_output_seq(40);
        let output_path =
            temp_dir
                .path()
                .join(cntryl_midge_core::cloud_layout::compaction_file_name(
                    0, 1, 40, 0,
                ));

        // Act
        let output_names = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        assert_eq!(output_names.len(), 0);
        assert!(!output_path.exists());
        Ok(())
    }

    #[test]
    fn should_reject_nonempty_plan_when_selected_sst_contains_no_entries() -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let input = factory.create()?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            input,
            &temp_dir.path().join("empty-input.sst"),
        )?;
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(40);
        plan.add_test_source("empty-input.sst".to_string());

        // Act
        let result = execute_compaction(&plan, &factory, temp_dir.path(), None);

        // Assert
        assert!(matches!(result, Err(MidgeError::Internal(_))));
        assert!(temp_dir.path().join("empty-input.sst").is_file());
        Ok(())
    }

    #[test]
    fn should_reject_plan_when_replacement_set_differs_from_merge_inputs() -> MidgeResult<()> {
        // Arrange: the omitted SST must never be removed from a manifest edit
        // without contributing its contents to the replacement output.
        let dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        for (name, key) in [
            ("source.sst", &b"source"[..]),
            ("omitted.sst", &b"omitted"[..]),
        ] {
            let mut writer = factory.create()?;
            writer.add_with_meta(key, Some(b"value"), 1, EntryType::Put, None)?;
            writer.finish_to_path(&dir.path().join(name))?;
        }
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(42);
        plan.source_files = vec!["source.sst".into()];
        plan.input_files = vec!["omitted.sst".into(), "source.sst".into()];
        let output = output_filename(&plan, 0, dir.path());

        // Act
        let result = execute_compaction(&plan, &factory, dir.path(), None);

        // Assert
        assert!(matches!(result, Err(MidgeError::Corruption(_))));
        assert!(
            !output.exists(),
            "invalid plan must not write an output SST"
        );
        Ok(())
    }

    #[test]
    fn should_not_drop_unexpired_value_given_compaction_time_before_expiration() -> MidgeResult<()>
    {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let expiration = u64::MAX - 1;
        let mut input_writer = factory.create()?;
        input_writer.add_with_meta(b"live", Some(b"value"), 7, EntryType::Put, Some(expiration))?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            input_writer,
            &temp_dir.path().join("input.sst"),
        )?;
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(41);
        plan.add_test_source("input.sst".to_string());

        // Act
        let output_names = execute_compaction(&plan, &factory, temp_dir.path(), None)?;
        let reader = factory.open(std::path::Path::new(&output_names[0]))?;
        let state = reader.get_state_at_with_time(b"live", u64::MAX, expiration - 1)?;

        // Assert
        assert!(matches!(
            state,
            cntryl_midge_core::types::KeyState::Value(ref value, 7, Some(actual), _)
                if value.as_ref() == b"value" && actual == expiration
        ));
        Ok(())
    }

    #[test]
    fn should_preserve_expired_ttl_metadata_given_compaction_then_mask_at_read_time(
    ) -> MidgeResult<()> {
        // Arrange: compaction is deliberately time-independent. It preserves
        // raw TTL metadata so a snapshot can apply its own read timestamp.
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let expiration = 100;
        let mut writer = factory.create()?;
        writer.add_with_meta(
            b"expired",
            Some(b"value"),
            9,
            EntryType::Put,
            Some(expiration),
        )?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            writer,
            &temp_dir.path().join("expired.sst"),
        )?;
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(49);
        plan.add_test_source("expired.sst".to_string());

        // Act
        let output_names = execute_compaction(&plan, &factory, temp_dir.path(), None)?;
        let reader = factory.open(std::path::Path::new(&output_names[0]))?;
        let raw = reader.scan_range_raw_state(None, None)?;
        let visible = reader.get_state_at_with_time(b"expired", u64::MAX, expiration + 1)?;

        // Assert
        assert!(matches!(
            raw.as_slice(),
            [(key, cntryl_midge_core::types::KeyState::Value(value, 9, Some(actual), _))]
                if key.as_ref() == b"expired"
                    && value.as_ref() == b"value"
                    && *actual == expiration
        ));
        assert!(matches!(
            visible,
            cntryl_midge_core::types::KeyState::Tombstone(9)
        ));
        Ok(())
    }

    #[test]
    fn should_preserve_tombstone_visibility_given_overlapping_ssts_when_compacting(
    ) -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let mut older = factory.create()?;
        older.add_with_meta(b"same", Some(b"old"), 3, EntryType::Put, None)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            older,
            &temp_dir.path().join("older.sst"),
        )?;
        let mut newer = factory.create()?;
        newer.add_with_meta(b"same", None, 4, EntryType::Delete, None)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            newer,
            &temp_dir.path().join("newer.sst"),
        )?;
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(50);
        plan.add_test_source("older.sst");
        plan.add_test_source("newer.sst");

        // Act
        let output_names = execute_compaction(&plan, &factory, temp_dir.path(), None)?;
        let reader = factory.open(std::path::Path::new(&output_names[0]))?;

        // Assert
        assert!(matches!(
            reader.get_state(b"same")?,
            cntryl_midge_core::types::KeyState::Tombstone(4)
        ));
        Ok(())
    }

    #[test]
    fn should_preserve_latest_version_given_equal_sequence_versions_when_compacting(
    ) -> MidgeResult<()> {
        // Arrange: equal-sequence entries are safe only when their complete
        // logical payload is identical. Conflicting payloads are rejected by
        // the adjacent fail-closed corruption regression.
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        for name in ["first.sst", "second.sst"] {
            let mut writer = factory.create()?;
            writer.add_with_meta(b"same", Some(b"value"), 7, EntryType::Put, Some(900))?;
            cntryl_midge_table::sst::fs::finish_writer_to_path(
                writer,
                &temp_dir.path().join(name),
            )?;
        }
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(51);
        plan.add_test_source("first.sst");
        plan.add_test_source("second.sst");

        // Act
        let output_names = execute_compaction(&plan, &factory, temp_dir.path(), None)?;
        let reader = factory.open(std::path::Path::new(&output_names[0]))?;
        let versions = reader.scan_range_raw_state(None, None)?;

        // Assert
        assert!(matches!(
            versions.as_slice(),
            [(key, cntryl_midge_core::types::KeyState::Value(value, 7, Some(900), _))]
                if key.as_ref() == b"same" && value.as_ref() == b"value"
        ));
        Ok(())
    }

    #[test]
    fn should_preserve_range_tombstone_given_compaction_across_multiple_levels() -> MidgeResult<()>
    {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);

        let mut input_writer = factory.create()?;
        input_writer.add_with_meta(b"alpha", None, 11, EntryType::Delete, None)?;
        input_writer.add_range_tombstone(b"cat", b"cow", 7)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            input_writer,
            &temp_dir.path().join("input.sst"),
        )?;

        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(42);
        plan.add_test_source("input.sst".to_string());

        // Act
        let output_names = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        let output_name = cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, 42, 0);
        assert_eq!(output_names, vec![output_name.clone()]);

        let reader = factory.open(std::path::Path::new(&output_name))?;
        let states = reader.scan_range_state(None, None)?;
        assert!(
            states.iter().any(|(_, state)| matches!(
                state,
                cntryl_midge_core::types::KeyState::Tombstone(_)
            )),
            "point tombstone must be retained without a bottommost proof"
        );

        let range_tombstones = reader.range_tombstones();
        assert_eq!(range_tombstones.len(), 1);
        assert_eq!(range_tombstones[0].start, b"cat".to_vec());
        assert_eq!(range_tombstones[0].end, b"cow".to_vec());

        Ok(())
    }

    #[test]
    fn should_preserve_recent_point_tombstones_when_snapshot_horizon_exists() -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);

        let mut input_writer = factory.create()?;
        input_writer.add_with_meta(b"alpha", Some(b"older"), 5, EntryType::Put, None)?;
        input_writer.add_with_meta(b"alpha", None, 11, EntryType::Delete, None)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            input_writer,
            &temp_dir.path().join("input.sst"),
        )?;

        let mut plan = CompactionPlan::new(0, 0, 1)
            .with_output_seq(43)
            .with_snapshot_horizon(Some(10));
        plan.add_test_source("input.sst".to_string());

        // Act
        let output_names = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        let output_name = cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, 43, 0);
        assert_eq!(output_names, vec![output_name.clone()]);

        let reader = factory.open(std::path::Path::new(&output_name))?;
        match reader.get_state(b"alpha")? {
            cntryl_midge_core::types::KeyState::Tombstone(seq) => assert_eq!(seq, 11),
            other => panic!("expected preserved tombstone, got {other:?}"),
        }

        Ok(())
    }

    #[test]
    fn should_drop_obsolete_point_tombstone_when_compaction_has_bottommost_proof() -> MidgeResult<()>
    {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let mut input_writer = factory.create()?;
        input_writer.add_with_meta(b"alpha", None, 5, EntryType::Delete, None)?;
        input_writer.add_with_meta(b"beta", Some(b"live"), 6, EntryType::Put, None)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            input_writer,
            &temp_dir.path().join("input.sst"),
        )?;
        let mut plan = CompactionPlan::new(0, 5, 6)
            .with_output_seq(45)
            .with_tombstone_gc_eligibility(true, false);
        plan.add_test_source("input.sst".to_string());

        // Act
        let output_names = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        let reader = factory.open(std::path::Path::new(&output_names[0]))?;
        assert!(matches!(
            reader.get_state(b"alpha")?,
            cntryl_midge_core::types::KeyState::Absent
        ));
        assert!(matches!(
            reader.get_state(b"beta")?,
            cntryl_midge_core::types::KeyState::Value(_, 6, _, _)
        ));
        Ok(())
    }

    #[test]
    fn should_reclaim_obsolete_point_tombstone_when_l0_to_l1_is_key_range_bottommost(
    ) -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let input_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
        let mut input_writer = factory.create()?;
        input_writer.add_with_meta(b"alpha", None, 5, EntryType::Delete, None)?;
        input_writer.add_with_meta(b"beta", Some(b"live"), 6, EntryType::Put, None)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            input_writer,
            &temp_dir.path().join(&input_name),
        )?;
        let input_size = std::fs::metadata(temp_dir.path().join(&input_name))?.len();
        let files = vec![cntryl_midge_durability::metadata::FileMeta {
            name: input_name,
            level: 0,
            size_bytes: input_size,
            cf_id: 0,
            smallest_key: Some(b"alpha".to_vec()),
            largest_key: Some(b"beta".to_vec()),
            ..Default::default()
        }];
        let compactor = Compactor::with_config(LeveledCompactionConfig {
            l0_file_count_threshold: 1,
            ..LeveledCompactionConfig::default()
        });
        let mut plan = compactor
            .pick_compaction(&files, 0)?
            .expect("single-file threshold should plan ordinary L0 to L1 compaction");
        plan.output_seq = 50;

        // Act
        let output_names = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        assert_eq!(plan.target_level, 1);
        assert!(plan.point_tombstone_gc_eligible);
        let reader = factory.open(std::path::Path::new(&output_names[0]))?;
        assert!(matches!(
            reader.get_state(b"alpha")?,
            cntryl_midge_core::types::KeyState::Absent
        ));
        assert!(matches!(
            reader.get_state(b"beta")?,
            cntryl_midge_core::types::KeyState::Value(_, 6, _, _)
        ));
        Ok(())
    }

    #[test]
    fn should_retain_point_tombstone_when_selected_target_extends_into_deeper_overlap(
    ) -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let source_name = cntryl_midge_core::cloud_layout::file_name(0, 1, 1);
        let target_name = cntryl_midge_core::cloud_layout::file_name(0, 2, 2);

        let mut source_writer = factory.create()?;
        source_writer.add_with_meta(b"m", Some(b"live"), 6, EntryType::Put, None)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            source_writer,
            &temp_dir.path().join(&source_name),
        )?;
        let mut target_writer = factory.create()?;
        target_writer.add_with_meta(b"a", None, 5, EntryType::Delete, None)?;
        target_writer.add_with_meta(b"z", Some(b"edge"), 4, EntryType::Put, None)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            target_writer,
            &temp_dir.path().join(&target_name),
        )?;

        let files = vec![
            cntryl_midge_durability::metadata::FileMeta {
                name: source_name,
                level: 1,
                size_bytes: 2,
                cf_id: 0,
                smallest_key: Some(b"m".to_vec()),
                largest_key: Some(b"m".to_vec()),
                ..Default::default()
            },
            cntryl_midge_durability::metadata::FileMeta {
                name: target_name,
                level: 2,
                size_bytes: 1,
                cf_id: 0,
                smallest_key: Some(b"a".to_vec()),
                largest_key: Some(b"z".to_vec()),
                ..Default::default()
            },
            cntryl_midge_durability::metadata::FileMeta {
                name: cntryl_midge_core::cloud_layout::file_name(0, 3, 3),
                level: 3,
                size_bytes: 1,
                cf_id: 0,
                smallest_key: Some(b"a".to_vec()),
                largest_key: Some(b"b".to_vec()),
                ..Default::default()
            },
        ];
        let compactor = Compactor::with_config(LeveledCompactionConfig {
            l1_target_size: 1,
            ..LeveledCompactionConfig::default()
        });
        let mut plan = compactor
            .pick_compaction(&files, 0)?
            .expect("eligible inner-level compaction");
        plan.output_seq = 50;

        // Act
        let output_names = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        assert!(!plan.point_tombstone_gc_eligible);
        let reader = factory.open(std::path::Path::new(&output_names[0]))?;
        assert!(matches!(
            reader.get_state(b"a")?,
            cntryl_midge_core::types::KeyState::Tombstone(5)
        ));
        Ok(())
    }

    #[test]
    fn should_retain_tombstones_newer_than_snapshot_horizon_even_with_bottommost_proof(
    ) -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let mut input_writer = factory.create()?;
        input_writer.add_with_meta(b"point", None, 11, EntryType::Delete, None)?;
        input_writer.add_range_tombstone(b"a", b"z", 11)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            input_writer,
            &temp_dir.path().join("input.sst"),
        )?;
        let mut plan = CompactionPlan::new(0, 5, 6)
            .with_output_seq(49)
            .with_snapshot_horizon(Some(10))
            .with_tombstone_gc_eligibility(true, true);
        plan.add_test_source("input.sst".to_string());

        // Act
        let output_names = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        let reader = factory.open(std::path::Path::new(&output_names[0]))?;
        assert!(matches!(
            reader.get_state(b"point")?,
            cntryl_midge_core::types::KeyState::Tombstone(11)
        ));
        assert_eq!(reader.range_tombstones().len(), 1);
        assert_eq!(reader.range_tombstones()[0].seq, 11);
        Ok(())
    }

    #[test]
    fn should_remove_covered_value_before_dropping_obsolete_range_tombstone() -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let mut value_writer = factory.create()?;
        value_writer.add_with_meta(b"middle", Some(b"deleted"), 1, EntryType::Put, None)?;
        value_writer.add_with_meta(b"zulu", Some(b"live"), 3, EntryType::Put, None)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            value_writer,
            &temp_dir.path().join("values.sst"),
        )?;
        let mut tombstone_writer = factory.create()?;
        tombstone_writer.add_range_tombstone(b"a", b"z", 2)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            tombstone_writer,
            &temp_dir.path().join("range-delete.sst"),
        )?;
        let mut plan = CompactionPlan::new(0, 5, 6)
            .with_output_seq(46)
            .with_tombstone_gc_eligibility(true, true);
        plan.add_test_source("values.sst");
        plan.target_files.push("range-delete.sst".into());
        plan.input_files = strategy::combined_input_files(&plan.source_files, &plan.target_files);

        // Act
        let output_names = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        let reader = factory.open(std::path::Path::new(&output_names[0]))?;
        assert!(matches!(
            reader.get_state(b"middle")?,
            cntryl_midge_core::types::KeyState::Absent
        ));
        assert_eq!(reader.range_tombstones().len(), 0);
        assert!(matches!(
            reader.get_state(b"zulu")?,
            cntryl_midge_core::types::KeyState::Value(_, 3, _, _)
        ));
        Ok(())
    }

    #[test]
    fn should_publish_remove_only_compaction_when_all_entries_are_obsolete_tombstones(
    ) -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let mut input_writer = factory.create()?;
        input_writer.add_with_meta(b"deleted", None, 5, EntryType::Delete, None)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            input_writer,
            &temp_dir.path().join("input.sst"),
        )?;
        let mut plan = CompactionPlan::new(0, 5, 6)
            .with_output_seq(47)
            .with_tombstone_gc_eligibility(true, false);
        plan.add_test_source("input.sst".to_string());

        // Act
        let output_names = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        assert_eq!(output_names.len(), 0);
        assert!(!temp_dir
            .path()
            .join(cntryl_midge_core::cloud_layout::file_name(0, 6, 47))
            .exists());
        Ok(())
    }

    #[test]
    fn should_fail_compaction_when_equal_key_and_sequence_have_conflicting_values(
    ) -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        for (name, value) in [
            ("first.sst", b"first".as_slice()),
            ("second.sst", b"second"),
        ] {
            let mut writer = factory.create()?;
            writer.add_with_meta(b"same", Some(value), 7, EntryType::Put, None)?;
            cntryl_midge_table::sst::fs::finish_writer_to_path(
                writer,
                &temp_dir.path().join(name),
            )?;
        }
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(48);
        plan.add_test_source("first.sst");
        plan.add_test_source("second.sst");

        // Act
        let error = execute_compaction(&plan, &factory, temp_dir.path(), None)
            .expect_err("conflicting logical versions must not use input order as authority");

        // Assert
        assert!(matches!(error, MidgeError::Corruption(_)));
        assert!(!temp_dir
            .path()
            .join(cntryl_midge_core::cloud_layout::compaction_file_name(
                0, 1, 48, 0
            ))
            .exists());
        Ok(())
    }

    #[test]
    fn should_leave_inputs_untouched_when_compaction_is_cancelled() -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let input_name = "input.sst";
        let input_path = temp_dir.path().join(input_name);
        let mut writer = factory.create()?;
        writer.add_with_meta(b"key", Some(b"value"), 1, EntryType::Put, None)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(writer, &input_path)?;
        let input_bytes = std::fs::read(&input_path)?;

        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(44);
        plan.add_test_source(input_name.to_string());
        let cancelled = || true;

        // Act
        let error = execute_compaction(&plan, &factory, temp_dir.path(), Some(&cancelled))
            .expect_err("cancelled compaction must return an error");

        // Assert
        assert!(matches!(error, MidgeError::Aborted(_)));
        assert_eq!(std::fs::read(&input_path)?, input_bytes);
        assert!(!temp_dir
            .path()
            .join(cntryl_midge_core::cloud_layout::compaction_file_name(
                0, 1, 44, 0
            ))
            .exists());
        Ok(())
    }

    #[test]
    fn should_clean_temporary_output_given_compaction_write_failure() -> MidgeResult<()> {
        use std::sync::atomic::{AtomicBool, Ordering};

        // Arrange: observe a real successful output finalization before cancellation.
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let base_factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let input_name = "input.sst";
        let input_path = temp_dir.path().join(input_name);
        let mut writer = base_factory.create()?;
        writer.add_with_meta(b"key", Some(b"value"), 1, EntryType::Put, None)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(writer, &input_path)?;
        let input_bytes = std::fs::read(&input_path)?;
        let finalized = std::sync::Arc::new(AtomicBool::new(false));
        let factory = RejectFinishBytesFactory {
            inner: base_factory,
            finalized: Some(finalized.clone()),
        };

        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(45);
        plan.add_test_source(input_name.to_string());
        let cancelled_after_finalize = || finalized.load(Ordering::Acquire);

        // Act
        let error = execute_compaction(
            &plan,
            &factory,
            temp_dir.path(),
            Some(&cancelled_after_finalize),
        )
        .expect_err("late cancellation must not publish staged output");

        // Assert
        assert!(
            finalized.load(Ordering::Acquire),
            "actual output must finish first"
        );
        assert!(matches!(error, MidgeError::Aborted(_)));
        assert_eq!(std::fs::read(&input_path)?, input_bytes);
        assert!(
            !temp_dir
                .path()
                .join(cntryl_midge_core::cloud_layout::compaction_file_name(
                    0, 1, 45, 0
                ))
                .exists(),
            "aborted output must not survive for a later manifest publication"
        );
        Ok(())
    }

    struct RejectFinishBytesWriter {
        inner: Box<dyn cntryl_midge_table::sst::traits::DynSstWriter>,
        finalized: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    }

    impl cntryl_midge_table::sst::traits::DynSstWriter for RejectFinishBytesWriter {
        fn estimated_size_bytes(&self) -> usize {
            self.inner.estimated_size_bytes()
        }

        fn encoded_size_upper_bound(&self) -> Option<usize> {
            self.inner.encoded_size_upper_bound()
        }

        fn encoded_size_upper_bound_after_sorted_entry(
            &self,
            key: &[u8],
            value: Option<&[u8]>,
        ) -> Option<usize> {
            self.inner
                .encoded_size_upper_bound_after_sorted_entry(key, value)
        }

        fn additional_range_tombstone_size_upper_bound(
            &self,
            start: &[u8],
            end: &[u8],
        ) -> Option<usize> {
            self.inner
                .additional_range_tombstone_size_upper_bound(start, end)
        }

        #[cfg(test)]
        fn add_with_meta(
            &mut self,
            key: &[u8],
            value: Option<&[u8]>,
            seq: u64,
            op_type: EntryType,
            expiration: Option<u64>,
        ) -> MidgeResult<()> {
            self.inner
                .add_with_meta(key, value, seq, op_type, expiration)
        }

        fn add_sorted_with_meta(
            &mut self,
            key: &[u8],
            value: Option<&[u8]>,
            seq: u64,
            op_type: EntryType,
            expiration: Option<u64>,
        ) -> MidgeResult<()> {
            self.inner
                .add_sorted_with_meta(key, value, seq, op_type, expiration)
        }

        fn add_range_tombstone(&mut self, start: &[u8], end: &[u8], seq: u64) -> MidgeResult<()> {
            self.inner.add_range_tombstone(start, end, seq)
        }

        fn finish_to_path(self: Box<Self>, path: &Path) -> MidgeResult<()> {
            self.inner.finish_to_path(path)?;
            if let Some(finalized) = self.finalized {
                finalized.store(true, std::sync::atomic::Ordering::Release);
            }
            Ok(())
        }

        fn finish_bytes(self: Box<Self>) -> MidgeResult<Vec<u8>> {
            Err(MidgeError::Internal(
                "finish_bytes must not be used by compaction".to_string(),
            ))
        }
    }

    struct RejectFinishBytesFactory {
        inner: cntryl_midge_table::sst::FsSstFactoryIo,
        finalized: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    }

    impl cntryl_midge_table::sst::traits::SstFactory for RejectFinishBytesFactory {
        fn output_fs(&self) -> std::sync::Arc<dyn cntryl_midge_core::io::Fs> {
            self.inner.output_fs()
        }

        fn compaction_scratch_cleanup_verified(&self) -> bool {
            self.inner.compaction_scratch_cleanup_verified()
        }

        fn create_for_compaction(
            &self,
            budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
        ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::DynSstWriter>> {
            Ok(Box::new(RejectFinishBytesWriter {
                inner: self.inner.create_for_compaction(budget)?,
                finalized: self.finalized.clone(),
            }))
        }

        fn open_for_compaction(
            &self,
            path: &Path,
            budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
        ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::SstReaderExt>> {
            self.inner.open_for_compaction(path, budget)
        }

        #[cfg(test)]
        fn create(&self) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::DynSstWriter>> {
            Ok(Box::new(RejectFinishBytesWriter {
                inner: self.inner.create()?,
                finalized: self.finalized.clone(),
            }))
        }

        fn open(
            &self,
            path: &Path,
        ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::SstReaderExt>> {
            self.inner.open(path)
        }
    }

    #[test]
    fn should_stream_compaction_finalization_when_finish_bytes_is_rejected() -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let base_factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let mut input = base_factory.create()?;
        input.add_with_meta(b"key", Some(b"value"), 7, EntryType::Put, None)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            input,
            &temp_dir.path().join("input.sst"),
        )?;
        let factory = RejectFinishBytesFactory {
            inner: base_factory,
            finalized: None,
        };
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(46);
        plan.add_test_source("input.sst".to_string());

        // Act
        let outputs = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        assert_eq!(outputs.len(), 1);
        let reader = factory.open(Path::new(&outputs[0]))?;
        assert!(
            matches!(reader.get_state(b"key")?, cntryl_midge_core::types::KeyState::Value(value, _, _, _) if value.as_ref() == b"value")
        );
        Ok(())
    }

    #[test]
    fn should_partition_compaction_output_at_soft_target_between_user_keys() -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let mut input = factory.create()?;
        let value = vec![b'v'; 512];
        for index in 0..96u64 {
            let key = format!("key-{index:04}");
            input.add_with_meta(
                key.as_bytes(),
                Some(&value),
                index + 1,
                EntryType::Put,
                None,
            )?;
        }
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            input,
            &temp_dir.path().join("large-input.sst"),
        )?;
        let mut plan = CompactionPlan::new(7, 0, 1).with_output_seq(52);
        plan.target_sst_size = 4096;
        plan.add_test_source("large-input.sst".to_string());

        // Act
        let outputs = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        assert!(
            outputs.len() >= 4,
            "input larger than three targets must partition"
        );
        let mut observed_keys = Vec::new();
        for (partition, output) in outputs.iter().enumerate() {
            assert_eq!(
                output,
                &cntryl_midge_core::cloud_layout::compaction_file_name(
                    7,
                    1,
                    52,
                    u32::try_from(partition).expect("partition ordinal fits")
                )
            );
            let size = std::fs::metadata(temp_dir.path().join(output))?.len();
            let allowance =
                u64::try_from(value.len() + 4096 + 16 * 1024).expect("allowance fits in u64");
            assert!(
                size <= u64::try_from(plan.target_sst_size).unwrap_or(u64::MAX) + allowance,
                "partition {partition} size {size} exceeded target plus entry/block/metadata allowance"
            );
            observed_keys.extend(
                factory
                    .open(Path::new(output))?
                    .scan_range_raw_state(None, None)?
                    .into_iter()
                    .map(|(key, _)| key.to_vec()),
            );
        }
        assert_eq!(observed_keys.len(), 96);
        assert!(observed_keys.windows(2).all(|pair| pair[0] < pair[1]));
        Ok(())
    }

    #[test]
    fn should_include_filter_metadata_when_partitioning_many_small_keys() -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let mut input = factory.create()?;
        for index in 0..50_000u64 {
            let key = format!("structured-key-{index:020}");
            input.add_with_meta(key.as_bytes(), Some(b"v"), index + 1, EntryType::Put, None)?;
        }
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            input,
            &temp_dir.path().join("small-keys.sst"),
        )?;
        let mut plan = CompactionPlan::new(8, 0, 1).with_output_seq(53);
        plan.target_sst_size = 64 * 1024;
        plan.add_test_source("small-keys.sst".to_string());

        // Act
        let outputs = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        assert!(outputs.len() > 1);
        let allowance = u64::try_from(4096 + 16 * 1024).expect("allowance fits in u64");
        for output in outputs {
            let size = std::fs::metadata(temp_dir.path().join(output))?.len();
            assert!(
                size <= u64::try_from(plan.target_sst_size).unwrap_or(u64::MAX) + allowance,
                "partition size {size} exceeded target plus block/metadata allowance"
            );
        }
        Ok(())
    }

    #[test]
    fn should_fragment_range_tombstone_at_compaction_partition_boundaries() -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let mut input = factory.create()?;
        let value = vec![b'v'; 512];
        for index in 0..96u64 {
            let key = format!("key-{index:04}");
            input.add_with_meta(
                key.as_bytes(),
                Some(&value),
                index + 1,
                EntryType::Put,
                None,
            )?;
        }
        input.add_range_tombstone(b"key-0010", b"key-0080", 200)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            input,
            &temp_dir.path().join("range-input.sst"),
        )?;
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(53);
        plan.target_sst_size = 4096;
        plan.add_test_source("range-input.sst".to_string());

        // Act
        let outputs = execute_compaction(&plan, &factory, temp_dir.path(), None)?;
        let mut fragments = outputs
            .iter()
            .flat_map(|output| {
                factory
                    .open(Path::new(output))
                    .expect("open partition")
                    .range_tombstones()
            })
            .collect::<Vec<_>>();
        fragments.sort_by(|left, right| left.start.cmp(&right.start));

        // Assert
        assert!(fragments.len() > 1);
        assert_eq!(
            fragments.first().map(|item| item.start.as_slice()),
            Some(b"key-0010".as_slice())
        );
        assert_eq!(
            fragments.last().map(|item| item.end.as_slice()),
            Some(b"key-0080".as_slice())
        );
        assert!(fragments
            .windows(2)
            .all(|pair| pair[0].end == pair[1].start));
        assert!(fragments.iter().all(|fragment| fragment.seq == 200));
        Ok(())
    }

    #[test]
    fn should_include_range_tombstone_metadata_in_partition_rollover() -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096)
            .with_compression_policy(cntryl_midge_core::codec::CompressionPolicy::None);
        let mut input = factory.create()?;
        let value = vec![b'v'; 256];
        let keys = (0..512u64)
            .map(|index| format!("key-{index:04}-{index:0112x}").into_bytes())
            .collect::<Vec<_>>();
        for (index, key) in keys.iter().enumerate() {
            input.add_with_meta(
                key,
                Some(&value),
                u64::try_from(index).expect("index fits") + 1,
                EntryType::Put,
                None,
            )?;
        }
        for index in 0..256usize {
            input.add_range_tombstone(
                &keys[index],
                &keys[index + 256],
                u64::try_from(index).expect("index fits") + 1_000,
            )?;
        }
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            input,
            &temp_dir.path().join("metadata-heavy-input.sst"),
        )?;
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(54);
        plan.target_sst_size = 64 * 1024;
        plan.add_test_source("metadata-heavy-input.sst");

        // Act
        let outputs = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        assert!(outputs.len() > 1);
        let allowance =
            u64::try_from(value.len() + 4096 + 16 * 1024).expect("partition allowance fits in u64");
        for output in outputs {
            let size = std::fs::metadata(temp_dir.path().join(output))?.len();
            assert!(
                size <= u64::try_from(plan.target_sst_size).unwrap_or(u64::MAX) + allowance,
                "partition size {size} exceeded target plus indivisible entry/block allowance"
            );
        }
        Ok(())
    }

    #[test]
    fn should_stream_tombstone_only_compaction_output() -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let mut input = factory.create()?;
        input.add_range_tombstone(b"a", b"z", 17)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            input,
            &temp_dir.path().join("tombstone-only-input.sst"),
        )?;
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(54);
        plan.add_test_source("tombstone-only-input.sst");

        // Act
        let outputs = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        assert_eq!(outputs.len(), 1);
        let reader = factory.open(Path::new(&outputs[0]))?;
        assert_eq!(reader.range_tombstones().len(), 1);
        assert_eq!(
            reader.range_tombstones()[0],
            cntryl_midge_core::types::RangeTombstone::new(b"a".to_vec(), b"z".to_vec(), 17)
        );
        Ok(())
    }

    #[test]
    fn should_never_split_equal_user_keys_across_compaction_partitions() -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let mut input = factory.create()?;
        let large_value = vec![b'x'; 8 * 1024];
        input.add_with_meta(b"a", Some(&large_value), 1, EntryType::Put, None)?;
        for sequence in 2..=33 {
            input.add_with_meta(
                b"same",
                Some(format!("same-{sequence:02}").as_bytes()),
                sequence,
                EntryType::Put,
                None,
            )?;
        }
        input.add_with_meta(b"z", Some(&large_value), 34, EntryType::Put, None)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            input,
            &temp_dir.path().join("same-key.sst"),
        )?;
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(55);
        plan.target_sst_size = 4096;
        plan.add_test_source("same-key.sst".to_string());

        // Act
        let outputs = execute_compaction(&plan, &factory, temp_dir.path(), None)?;
        let keys_by_partition: Vec<Vec<Vec<u8>>> = outputs
            .iter()
            .map(|output| {
                factory
                    .open(Path::new(output))
                    .expect("open partition")
                    .scan_range_raw_state(None, None)
                    .expect("scan partition")
                    .into_iter()
                    .map(|(key, _)| key.to_vec())
                    .collect()
            })
            .collect();

        // Assert
        assert!(outputs.len() >= 2);
        assert_eq!(
            keys_by_partition
                .iter()
                .filter(|keys| keys.iter().any(|key| key == b"same"))
                .count(),
            1
        );
        let same_state = outputs
            .iter()
            .find_map(|output| {
                factory
                    .open(Path::new(output))
                    .expect("open partition")
                    .get_state(b"same")
                    .ok()
                    .filter(|state| !matches!(state, cntryl_midge_core::types::KeyState::Absent))
            })
            .expect("latest same-key version");
        assert!(matches!(
            same_state,
            cntryl_midge_core::types::KeyState::Value(value, 33, None, cntryl_midge_core::types::EntryType::Put)
                if value.as_ref() == b"same-33"
        ));
        Ok(())
    }

    struct CountingWriter {
        inner: Box<dyn cntryl_midge_table::sst::traits::DynSstWriter>,
        finalized: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    impl cntryl_midge_table::sst::traits::DynSstWriter for CountingWriter {
        fn encoded_size_upper_bound(&self) -> Option<usize> {
            self.inner.encoded_size_upper_bound()
        }

        fn encoded_size_upper_bound_after_sorted_entry(
            &self,
            key: &[u8],
            value: Option<&[u8]>,
        ) -> Option<usize> {
            self.inner
                .encoded_size_upper_bound_after_sorted_entry(key, value)
        }

        fn additional_range_tombstone_size_upper_bound(
            &self,
            start: &[u8],
            end: &[u8],
        ) -> Option<usize> {
            self.inner
                .additional_range_tombstone_size_upper_bound(start, end)
        }

        fn estimated_size_bytes(&self) -> usize {
            self.inner.estimated_size_bytes()
        }

        #[cfg(test)]
        fn add_with_meta(
            &mut self,
            key: &[u8],
            value: Option<&[u8]>,
            seq: u64,
            op_type: EntryType,
            expiration: Option<u64>,
        ) -> MidgeResult<()> {
            self.inner
                .add_with_meta(key, value, seq, op_type, expiration)
        }

        fn add_sorted_with_meta(
            &mut self,
            key: &[u8],
            value: Option<&[u8]>,
            seq: u64,
            op_type: EntryType,
            expiration: Option<u64>,
        ) -> MidgeResult<()> {
            self.inner
                .add_sorted_with_meta(key, value, seq, op_type, expiration)
        }

        fn add_range_tombstone(&mut self, start: &[u8], end: &[u8], seq: u64) -> MidgeResult<()> {
            self.inner.add_range_tombstone(start, end, seq)
        }

        fn finish_to_path(self: Box<Self>, path: &Path) -> MidgeResult<()> {
            let Self { inner, finalized } = *self;
            inner.finish_to_path(path)?;
            finalized.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }

        fn finish_bytes(self: Box<Self>) -> MidgeResult<Vec<u8>> {
            self.inner.finish_bytes()
        }
    }

    struct CountingFactory {
        inner: cntryl_midge_table::sst::FsSstFactoryIo,
        finalized: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    impl cntryl_midge_table::sst::traits::SstFactory for CountingFactory {
        fn output_fs(&self) -> std::sync::Arc<dyn cntryl_midge_core::io::Fs> {
            self.inner.output_fs()
        }

        fn compaction_scratch_cleanup_verified(&self) -> bool {
            self.inner.compaction_scratch_cleanup_verified()
        }

        fn open_for_compaction(
            &self,
            path: &Path,
            budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
        ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::SstReaderExt>> {
            self.inner.open_for_compaction(path, budget)
        }

        #[cfg(test)]
        fn create(&self) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::DynSstWriter>> {
            Ok(Box::new(CountingWriter {
                inner: self.inner.create()?,
                finalized: std::sync::Arc::clone(&self.finalized),
            }))
        }

        fn create_for_compaction(
            &self,
            budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
        ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::DynSstWriter>> {
            Ok(Box::new(CountingWriter {
                inner: self.inner.create_for_compaction(budget)?,
                finalized: std::sync::Arc::clone(&self.finalized),
            }))
        }

        fn open(
            &self,
            path: &Path,
        ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::SstReaderExt>> {
            self.inner.open(path)
        }
    }

    #[test]
    fn should_remove_every_completed_partition_when_cancelled_during_rollover() -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let base_factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let mut input = base_factory.create()?;
        let value = vec![b'v'; 512];
        for index in 0..96u64 {
            input.add_with_meta(
                format!("key-{index:04}").as_bytes(),
                Some(&value),
                index + 1,
                EntryType::Put,
                None,
            )?;
        }
        let input_path = temp_dir.path().join("cancel-input.sst");
        cntryl_midge_table::sst::fs::finish_writer_to_path(input, &input_path)?;
        let input_bytes = std::fs::read(&input_path)?;
        let finalized = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let factory = CountingFactory {
            inner: base_factory,
            finalized: std::sync::Arc::clone(&finalized),
        };
        let mut plan = CompactionPlan::new(0, 0, 1).with_output_seq(56);
        plan.target_sst_size = 4096;
        plan.add_test_source("cancel-input.sst".to_string());
        let abort = || finalized.load(std::sync::atomic::Ordering::SeqCst) > 0;

        // Act
        let error = execute_compaction(&plan, &factory, temp_dir.path(), Some(&abort))
            .expect_err("cancellation after first rollover must reject the output set");

        // Assert
        assert!(matches!(error, MidgeError::Aborted(_)));
        assert_eq!(finalized.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(std::fs::read(&input_path)?, input_bytes);
        assert!(
            (0..4).all(|partition| !temp_dir
                .path()
                .join(cntryl_midge_core::cloud_layout::compaction_file_name(
                    0, 1, 56, partition
                ))
                .exists()),
            "cancelled output set must leave no authoritative-looking partition"
        );
        Ok(())
    }

    #[test]
    fn should_compact_sixty_five_target_files_with_two_merge_heads() -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let source_name = "source.sst".to_string();
        let mut source = factory.create()?;
        source.add_with_meta(b"key-032", Some(b"new-source"), 1000, EntryType::Put, None)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            source,
            &temp_dir.path().join(&source_name),
        )?;
        let mut target_names = Vec::new();
        for index in 0..65u64 {
            let name = format!("target-{index:03}.sst");
            let mut writer = factory.create()?;
            writer.add_with_meta(
                format!("key-{index:03}").as_bytes(),
                Some(b"target"),
                index + 1,
                EntryType::Put,
                None,
            )?;
            cntryl_midge_table::sst::fs::finish_writer_to_path(
                writer,
                &temp_dir.path().join(&name),
            )?;
            target_names.push(name);
        }
        let mut plan = CompactionPlan::new(0, 1, 2).with_output_seq(57);
        plan.source_files.push(source_name);
        plan.target_files.clone_from(&target_names);
        plan.input_files = strategy::combined_input_files(&plan.source_files, &target_names);
        let budget = cntryl_midge_core::common::resource_budget::ResourceBudget::new(
            plan.compaction_memory_limit,
        );
        let streams = executor::collect_compaction_stream_inputs(
            &factory,
            &plan.source_files,
            &plan.target_files,
            plan.source_level,
            false,
            &budget,
            None,
        )?;

        // Act
        assert_eq!(streams.merge_head_count(), 2);
        drop(streams);
        let outputs = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        assert_ne!(outputs.len(), 0);
        let reader = factory.open(Path::new(&outputs[0]))?;
        assert!(matches!(
            reader.get_state(b"key-032")?,
            cntryl_midge_core::types::KeyState::Value(value, 1000, _, _)
                if value.as_ref() == b"new-source"
        ));
        Ok(())
    }

    #[test]
    fn should_keep_compaction_work_bounded_across_ten_thousand_targets() -> MidgeResult<()> {
        // Arrange
        let fs = std::sync::Arc::new(cntryl_midge_core::io::MockFs::new());
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let source_names = vec!["source-level-file.sst".to_string()];
        let target_names = (0..10_000)
            .map(|index| format!("target-level-{index:05}.sst"))
            .collect::<Vec<_>>();
        let pool_limit = crate::compaction::DEFAULT_COMPACTION_MEMORY_LIMIT;
        let budget = cntryl_midge_core::common::resource_budget::ResourceBudget::new(pool_limit);

        // Act
        let streams = executor::collect_compaction_stream_inputs(
            &factory,
            &source_names,
            &target_names,
            1,
            false,
            &budget,
            None,
        )?;

        // Assert
        assert_eq!(streams.merge_head_count(), 2);
        assert!(budget.peak() <= pool_limit);
        Ok(())
    }

    #[test]
    fn should_drain_equal_key_history_across_adjacent_target_files() -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        for (name, sequence, value) in [
            ("source.sst", 3, b"source".as_slice()),
            ("target-left.sst", 1, b"old".as_slice()),
            ("target-right.sst", 5, b"newest".as_slice()),
        ] {
            let mut writer = factory.create()?;
            writer.add_with_meta(b"boundary", Some(value), sequence, EntryType::Put, None)?;
            cntryl_midge_table::sst::fs::finish_writer_to_path(
                writer,
                &temp_dir.path().join(name),
            )?;
        }
        let mut plan = CompactionPlan::new(0, 1, 2).with_output_seq(58);
        plan.source_files.push("source.sst".to_string());
        plan.target_files.extend([
            "target-left.sst".to_string(),
            "target-right.sst".to_string(),
        ]);
        plan.input_files = strategy::combined_input_files(&plan.source_files, &plan.target_files);

        // Act
        let outputs = execute_compaction(&plan, &factory, temp_dir.path(), None)?;

        // Assert
        let reader = factory.open(Path::new(&outputs[0]))?;
        assert!(matches!(
            reader.get_state(b"boundary")?,
            cntryl_midge_core::types::KeyState::Value(value, 5, _, _)
                if value.as_ref() == b"newest"
        ));
        Ok(())
    }

    #[test]
    fn should_abort_safely_at_each_target_file_transition() -> MidgeResult<()> {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        struct TransitionFactory<'a> {
            inner: &'a dyn cntryl_midge_table::sst::SstFactory,
            opened: AtomicUsize,
            cancel_after_open: usize,
            cancelled: std::sync::Arc<AtomicBool>,
        }

        impl cntryl_midge_table::sst::SstFactory for TransitionFactory<'_> {
            fn output_fs(&self) -> std::sync::Arc<dyn cntryl_midge_core::io::Fs> {
                self.inner.output_fs()
            }

            fn compaction_scratch_cleanup_verified(&self) -> bool {
                self.inner.compaction_scratch_cleanup_verified()
            }

            #[cfg(test)]
            fn create(
                &self,
            ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::DynSstWriter>> {
                self.inner.create()
            }

            fn create_for_compaction(
                &self,
                budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
            ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::DynSstWriter>> {
                self.inner.create_for_compaction(budget)
            }

            fn open(
                &self,
                path: &Path,
            ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::SstReaderExt>> {
                self.inner.open(path)
            }

            fn open_for_compaction(
                &self,
                path: &Path,
                budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
            ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::SstReaderExt>> {
                let reader = self.inner.open_for_compaction(path, budget)?;
                let opened = self.opened.fetch_add(1, Ordering::SeqCst) + 1;
                if opened >= self.cancel_after_open {
                    self.cancelled.store(true, Ordering::SeqCst);
                }
                Ok(reader)
            }
        }

        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let base_factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let source_name = "transition-source.sst".to_string();
        let mut source = base_factory.create()?;
        source.add_with_meta(b"key-04", Some(b"source"), 100, EntryType::Put, None)?;
        cntryl_midge_table::sst::fs::finish_writer_to_path(
            source,
            &temp_dir.path().join(&source_name),
        )?;
        let mut target_names = Vec::new();
        for index in 0..8u64 {
            let name = format!("transition-target-{index:02}.sst");
            let mut writer = base_factory.create()?;
            writer.add_with_meta(
                format!("key-{index:02}").as_bytes(),
                Some(b"target"),
                index + 1,
                EntryType::Put,
                None,
            )?;
            cntryl_midge_table::sst::fs::finish_writer_to_path(
                writer,
                &temp_dir.path().join(&name),
            )?;
            target_names.push(name);
        }

        // Act: source opens first; each threshold then cancels before entering
        // the following target file.
        for completed_targets in 1..target_names.len() {
            let cancelled = std::sync::Arc::new(AtomicBool::new(false));
            let factory = TransitionFactory {
                inner: &base_factory,
                opened: AtomicUsize::new(0),
                cancel_after_open: completed_targets + 1,
                cancelled: std::sync::Arc::clone(&cancelled),
            };
            let mut plan = CompactionPlan::new(0, 1, 2)
                .with_output_seq(100 + u64::try_from(completed_targets).expect("small index"));
            plan.source_files.push(source_name.clone());
            plan.target_files.clone_from(&target_names);
            plan.input_files =
                strategy::combined_input_files(&plan.source_files, &plan.target_files);
            let abort = || cancelled.load(Ordering::SeqCst);
            let error = execute_compaction(&plan, &factory, temp_dir.path(), Some(&abort))
                .expect_err("transition cancellation must abort compaction");

            // Assert
            assert!(matches!(error, MidgeError::Aborted(_)));
            assert!(plan
                .input_files
                .iter()
                .all(|name| temp_dir.path().join(name).exists()));
        }
        Ok(())
    }

    #[test]
    fn should_keep_recorded_compaction_bytes_within_pool_for_aggregate_inputs_larger_than_pool(
    ) -> MidgeResult<()> {
        // Arrange
        let temp_dir = tempdir()?;
        let fs = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(temp_dir.path()).map_err(FsError::into_midge)?,
        );
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 4096);
        let value = vec![b'x'; 512];
        let mut input_names = Vec::new();
        let mut logical_input_bytes = 0usize;
        for input_index in 0..4u64 {
            let name = format!("resource-input-{input_index}.sst");
            let mut writer = factory.create()?;
            for key_index in 0..384u64 {
                let key = format!("{input_index}-key-{key_index:04}");
                logical_input_bytes = logical_input_bytes
                    .saturating_add(key.len())
                    .saturating_add(value.len());
                writer.add_with_meta(
                    key.as_bytes(),
                    Some(&value),
                    input_index.saturating_mul(1000).saturating_add(key_index),
                    EntryType::Put,
                    None,
                )?;
            }
            cntryl_midge_table::sst::fs::finish_writer_to_path(
                writer,
                &temp_dir.path().join(&name),
            )?;
            input_names.push(name);
        }
        let pool_limit = 128usize * 1024;
        let target_sst_size = 4096;
        assert!(logical_input_bytes > pool_limit.saturating_mul(4));
        assert!(logical_input_bytes > target_sst_size);
        let budget = cntryl_midge_core::common::resource_budget::ResourceBudget::new(pool_limit);
        let inputs = executor::collect_compaction_stream_inputs(
            &factory,
            &input_names,
            &[],
            0,
            false,
            &budget,
            None,
        )?;

        // Act
        let outputs = executor::write_partitioned_compaction_outputs(
            &factory,
            temp_dir.path(),
            inputs,
            &budget,
            &executor::PartitionOutputConfig {
                cf_id: 0,
                target_level: 1,
                generation: 54,
                target_sst_size,
                tombstone_gc: executor::TombstoneGcPolicy {
                    snapshot_horizon: None,
                    point_eligible: false,
                    range_eligible: false,
                },
                staging: CompactionStaging::default(),
                grandparent_overlap: &executor::GrandparentOverlap::default(),
                grandparent_overlap_rolls: None,
            },
            None,
            None,
        )?;

        // Assert
        assert!(outputs.len() > 1);
        assert!(budget.peak() <= pool_limit);
        Ok(())
    }
}
