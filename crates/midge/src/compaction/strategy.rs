//! Compaction strategy and planning
//!
//! Implements a classic *leveled compaction* picker for an LSM tree.
//!
//! Goals:
//!   - Compact L0 aggressively (high write amplification, unbounded ingest).
//!   - Maintain size ratio between levels (L1 ≈ threshold; Ln ≈ threshold * multiplier^(n-1)).
//!   - Keep read amplification low by honoring key-range overlap.
//!   - Produce deterministic compaction plans.

use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_durability::metadata::FileMeta;

#[cfg(test)]
#[path = "strategy/work_partition_tests.rs"]
mod work_partition_tests;

#[cfg(test)]
mod range_gc_tests {
    use super::*;

    #[test]
    fn should_prove_range_gc_with_complete_bounds_when_disjoint_files_are_unselected() {
        // Arrange
        let selected = FileMeta {
            name: "selected.sst".into(),
            key_bounds_complete: true,
            earliest_expiration_millis: None,
            smallest_key: Some(b"a".to_vec()),
            largest_key: Some(b"m".to_vec()),
            ..Default::default()
        };
        let outside = FileMeta {
            name: "outside.sst".into(),
            key_bounds_complete: true,
            earliest_expiration_millis: None,
            smallest_key: Some(b"x".to_vec()),
            largest_key: Some(b"z".to_vec()),
            ..Default::default()
        };
        let levels = vec![vec![&selected], vec![&outside]];

        // Act
        let proof =
            Compactor::tombstone_gc_eligibility(&levels, std::slice::from_ref(&selected.name))
                .unwrap();

        // Assert
        assert_eq!(proof, (true, true));
    }

    #[test]
    fn should_retain_ranges_when_unselected_bounds_are_incomplete() {
        // Arrange
        let selected = FileMeta {
            name: "selected.sst".into(),
            key_bounds_complete: true,
            earliest_expiration_millis: None,
            smallest_key: Some(b"a".to_vec()),
            largest_key: Some(b"m".to_vec()),
            ..Default::default()
        };
        let legacy = FileMeta {
            name: "legacy.sst".into(),
            key_bounds_complete: false,
            earliest_expiration_millis: None,
            smallest_key: Some(b"x".to_vec()),
            largest_key: Some(b"z".to_vec()),
            ..Default::default()
        };

        // Act
        let proof = Compactor::tombstone_gc_eligibility(
            &[vec![&selected], vec![&legacy]],
            std::slice::from_ref(&selected.name),
        )
        .unwrap();

        // Assert
        assert!(proof.0);
        assert!(!proof.1);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompactionPurpose {
    Merge,
    Repair,
    /// Rewrite one source in place without selecting versions or collecting
    /// tombstones. The interior cut reduces its next target overlap span.
    Fragment {
        split_key: Vec<u8>,
    },
}

/// A compaction plan describing which SSTs to read and which level to promote into.
#[derive(Debug, Clone)]
pub struct CompactionPlan {
    pub purpose: CompactionPurpose,
    /// Complete manifest replacement set. This remains the vector persisted in
    /// compaction intent and manifest edits.
    pub input_files: Vec<String>,
    /// Source-level files selected by the picker. L0 and same-level repair
    /// files are independent merge streams; ordinary inner-level files use
    /// one chained cursor.
    pub source_files: Vec<String>,
    /// Complete, key-ordered overlap span in the target level. Execution walks
    /// this span with one chained cursor instead of one merge head per file.
    pub target_files: Vec<String>,
    pub source_level: u32,
    pub target_level: u32,
    pub cf_id: u32,
    /// Output SST sequence number (assigned by sequence allocator)
    pub output_seq: u64,
    /// Soft output partition target derived from the engine goal.
    pub target_sst_size: usize,
    /// Internal byte pool covering compaction-owned readers, merge heads, and
    /// output buffers.
    pub compaction_memory_limit: usize,
    /// Oldest active snapshot sequence, if any, used for tombstone retention.
    pub snapshot_horizon: Option<u64>,
    /// Point tombstones may be removed only when every unselected file whose
    /// persisted point-key bounds overlap the plan is absent, so no older
    /// point value can be resurrected at any configured level.
    pub point_tombstone_gc_eligible: bool,
    /// Range tombstones additionally require complete source/target coverage;
    /// persisted legacy bounds are advisory and cannot prove a range delete
    /// does not reach an otherwise unselected file.
    pub range_tombstone_gc_eligible: bool,
    /// Soft next-level overlap target. Oversized individual grandparents or
    /// indivisible key coverage may exceed it; source key groups stay whole.
    pub grandparent_overlap: super::executor::GrandparentOverlap,
}

impl CompactionPlan {
    /// Create a new compaction plan for the given column family and level range.
    #[cfg(test)]
    pub fn new(cf_id: u32, source_level: u32, target_level: u32) -> Self {
        Self {
            purpose: if source_level == target_level {
                CompactionPurpose::Repair
            } else {
                CompactionPurpose::Merge
            },
            input_files: Vec::new(),
            source_files: Vec::new(),
            target_files: Vec::new(),
            source_level,
            target_level,
            cf_id,
            output_seq: 0,
            target_sst_size: super::DEFAULT_TARGET_SST_SIZE,
            compaction_memory_limit: super::DEFAULT_COMPACTION_MEMORY_LIMIT,
            snapshot_horizon: None,
            point_tombstone_gc_eligible: false,
            range_tombstone_gc_eligible: false,
            grandparent_overlap: crate::compaction::GrandparentOverlap::default(),
        }
    }

    #[cfg(test)]
    pub fn with_output_seq(mut self, output_seq: u64) -> Self {
        self.output_seq = output_seq;
        self
    }

    #[cfg(test)]
    pub fn with_snapshot_horizon(mut self, snapshot_horizon: Option<u64>) -> Self {
        self.snapshot_horizon = snapshot_horizon;
        self
    }

    #[cfg(test)]
    pub fn with_tombstone_gc_eligibility(
        mut self,
        point_tombstone_gc_eligible: bool,
        range_tombstone_gc_eligible: bool,
    ) -> Self {
        self.point_tombstone_gc_eligible = point_tombstone_gc_eligible;
        self.range_tombstone_gc_eligible = range_tombstone_gc_eligible;
        self
    }

    #[cfg(test)]
    pub fn add_test_source(&mut self, name: impl Into<String>) {
        self.source_files.push(name.into());
        self.input_files = combined_input_files(&self.source_files, &self.target_files);
    }
}

/// Configuration for leveled compaction.
///
/// Level size rules:
///   L0: special-case, file-count or size-based threshold.
///   L1: explicitly configured target.
///   Ln (n >= 2): `L1_target` * `level_multiplier^(n` - 1)
#[derive(Debug, Clone)]
pub struct LeveledCompactionConfig {
    /// Soft maximum bytes of level+2 intersected by one output. Zero disables.
    pub max_grandparent_overlap_bytes: u64,
    pub l0_compaction_threshold: u64,
    pub l0_file_count_threshold: usize,
    /// Hard safety bound for simultaneously active source merge streams.
    /// Same-level repair uses bounded raw scratch passes above this fan-in;
    /// the complete ordinary target span is walked sequentially.
    pub max_compaction_input_files: usize,
    pub level_multiplier: u64,
    pub l1_target_size: u64,
    pub max_levels: usize,
}

impl Default for LeveledCompactionConfig {
    fn default() -> Self {
        Self {
            max_grandparent_overlap_bytes: 320 * 1024 * 1024,
            l0_compaction_threshold: 4 * 1024 * 1024, // 4MB
            l0_file_count_threshold: 4,
            max_compaction_input_files: 64,
            level_multiplier: 10,
            l1_target_size: 40 * 1024 * 1024, // 40MB (4MB*10)
            max_levels: 7,
        }
    }
}

impl LeveledCompactionConfig {
    /// Conservative excess bytes in levels which can move to a deeper level.
    /// This is an admission estimate, not a prediction of physical rewrite I/O.
    pub(crate) fn estimated_pending_bytes<'a>(
        &self,
        files: impl IntoIterator<Item = &'a cntryl_midge_durability::metadata::FileMeta>,
    ) -> u64 {
        let mut levels = std::collections::BTreeMap::<(u32, u32), (u64, usize)>::new();
        for file in files {
            let entry = levels.entry((file.cf_id, file.level)).or_default();
            entry.0 = entry.0.saturating_add(file.size_bytes);
            entry.1 = entry.1.saturating_add(1);
        }
        levels
            .into_iter()
            .fold(0_u64, |total, ((_, level), (bytes, count))| {
                if usize::try_from(level).unwrap_or(usize::MAX) >= self.max_levels.saturating_sub(1)
                {
                    return total;
                }
                let excess = if level == 0 {
                    if count >= self.l0_file_count_threshold || bytes > self.l0_compaction_threshold
                    {
                        bytes
                    } else {
                        0
                    }
                } else {
                    bytes.saturating_sub(
                        self.l1_target_size
                            .saturating_mul(self.level_multiplier.saturating_pow(level - 1)),
                    )
                };
                total.saturating_add(excess)
            })
    }
}

/// Compaction planner implementing leveled compaction.
pub struct Compactor {
    pub config: LeveledCompactionConfig,
    work_target_bytes: Option<usize>,
}

#[derive(Clone, Copy)]
pub(crate) struct DebtScore {
    bytes: u64,
    target: u64,
}

pub(crate) type CompactionCursors = std::collections::HashMap<(u32, u32), SelectionCursor>;

pub(crate) struct SelectionCursor {
    pub(crate) key: Vec<u8>,
    pub(crate) name: String,
    pub(crate) reservation: cntryl_midge_core::common::resource_budget::ResourceReservation,
}

impl DebtScore {
    pub(crate) fn compare(self, other: Self) -> std::cmp::Ordering {
        match (self.target == 0, other.target == 0) {
            (true, false) => return std::cmp::Ordering::Greater,
            (false, true) => return std::cmp::Ordering::Less,
            (true, true) => return std::cmp::Ordering::Equal,
            (false, false) => {}
        }
        (u128::from(self.bytes) * u128::from(other.target))
            .cmp(&(u128::from(other.bytes) * u128::from(self.target)))
    }
}

impl Compactor {
    pub fn new() -> Self {
        Self::with_config(LeveledCompactionConfig::default())
    }

    pub fn with_config(config: LeveledCompactionConfig) -> Self {
        Self {
            config,
            work_target_bytes: None,
        }
    }

    /// Set a preferred maximum for source-plus-target input bytes. A source
    /// without a proven interior split retains its complete ordinary closure.
    pub(crate) fn set_work_target_bytes(&mut self, work_target_bytes: Option<usize>) {
        self.work_target_bytes = work_target_bytes;
    }

    /// Check if compaction should be triggered based on read amplification.
    ///
    /// Pick compaction using leveled strategy:
    ///   1. Repair the deepest defective L1+ level.
    ///   2. Check the highest-scored overfull L1+ level.
    ///   3. Check ordinary soft-L0 work.
    ///
    /// NOTE: This picker is deterministic for a given metadata snapshot.
    #[cfg(test)]
    pub fn pick_compaction(
        &self,
        files: &[FileMeta],
        cf_id: u32,
    ) -> MidgeResult<Option<CompactionPlan>> {
        if let Some(repair) = self.pick_repair_compaction(files, cf_id)? {
            return Ok(Some(repair));
        }
        self.pick_scored_inner_compaction(files, cf_id)?
            .map_or_else(
                || self.pick_l0_compaction(files, cf_id, false),
                |plan| Ok(Some(plan)),
            )
    }

    pub(crate) fn pick_l0_compaction(
        &self,
        files: &[FileMeta],
        cf_id: u32,
        force: bool,
    ) -> MidgeResult<Option<CompactionPlan>> {
        let Some(levels) = self.validated_levels(files, cf_id)? else {
            return Ok(None);
        };
        let l0_size: u64 = levels[0].iter().map(|file| file.size_bytes).sum();
        let eligible = force
            || l0_size > self.config.l0_compaction_threshold
            || levels[0].len() >= self.config.l0_file_count_threshold;
        if !eligible {
            return Ok(None);
        }
        self.plan_zero_level(&levels, cf_id)
    }

    #[cfg(test)]
    pub(crate) fn pick_scored_inner_compaction(
        &self,
        files: &[FileMeta],
        cf_id: u32,
    ) -> MidgeResult<Option<CompactionPlan>> {
        self.pick_available_inner_compaction(
            files,
            cf_id,
            &CompactionCursors::new(),
            |_, _| true,
            |_| true,
        )
        .map(|candidate| candidate.map(|(plan, _)| plan))
    }

    pub(crate) fn pick_available_inner_compaction(
        &self,
        files: &[FileMeta],
        cf_id: u32,
        cursors: &CompactionCursors,
        eligible: impl Fn(&FileMeta, u32) -> bool,
        admitted: impl Fn(&CompactionPlan) -> bool,
    ) -> MidgeResult<Option<(CompactionPlan, DebtScore)>> {
        let Some(levels) = self.validated_levels(files, cf_id)? else {
            return Ok(None);
        };
        let mut candidates = Vec::new();
        for (level, files) in levels
            .iter()
            .enumerate()
            .take(self.config.max_levels.saturating_sub(1))
            .skip(1)
        {
            let level_size = files
                .iter()
                .fold(0_u64, |total, file| total.saturating_add(file.size_bytes));
            let source_level = u32::try_from(level).expect("level index fits u32");
            let target = self.level_target_size(source_level);
            if level_size <= target {
                continue;
            }
            candidates.push((
                level,
                DebtScore {
                    bytes: level_size,
                    target,
                },
            ));
        }
        candidates.sort_by(|a, b| b.1.compare(a.1).then_with(|| b.0.cmp(&a.0)));
        for (level, score) in candidates {
            let source_level = u32::try_from(level).expect("level index fits u32");
            let available = |file: &FileMeta| eligible(file, source_level + 1);
            if let Some(plan) = self.plan_inner_level_filtered(
                &levels,
                cf_id,
                level,
                cursors.get(&(cf_id, source_level)),
                &available,
            )? {
                if admitted(&plan) {
                    return Ok(Some((plan, score)));
                }
            }
        }
        Ok(None)
    }

    /// Repair the first defective complete-bound component at the deepest
    /// level. This debt exists even below the ordinary byte threshold and at
    /// the bottom level, where no deeper compaction can fix the layout.
    pub(crate) fn pick_repair_compaction(
        &self,
        files: &[FileMeta],
        cf_id: u32,
    ) -> MidgeResult<Option<CompactionPlan>> {
        let Some(levels) = self.validated_levels(files, cf_id)? else {
            return Ok(None);
        };
        for level in (1..self.config.max_levels).rev() {
            let Some(component) = crate::compaction::layout::repair_components(&levels[level])
                .into_iter()
                .next()
            else {
                continue;
            };
            let source_files: Vec<_> = component
                .into_iter()
                .map(|index| levels[level][index].name.clone())
                .collect();
            return Ok(Some(CompactionPlan {
                purpose: CompactionPurpose::Repair,
                input_files: combined_input_files(&source_files, &[]),
                source_files,
                target_files: Vec::new(),
                source_level: u32::try_from(level).expect("level index fits in u32"),
                target_level: u32::try_from(level).expect("level index fits in u32"),
                cf_id,
                output_seq: 0,
                target_sst_size: super::DEFAULT_TARGET_SST_SIZE,
                compaction_memory_limit: super::DEFAULT_COMPACTION_MEMORY_LIMIT,
                snapshot_horizon: None,
                point_tombstone_gc_eligible: false,
                range_tombstone_gc_eligible: false,
                grandparent_overlap: super::GrandparentOverlap::default(),
            }));
        }
        Ok(None)
    }

    /// Report whether the manifest's logical compaction debt is clear.
    ///
    /// Every L0 key interval carries mandatory debt. An inner level carries
    /// debt when overfull or when complete bounds reveal a repair component.
    /// With finite levels and no new admissions, ordinary plans lower interval
    /// rank and repairs remove defect components. Source fragmentation first
    /// refines an interval at one strictly interior target boundary; the finite
    /// boundary inventory prevents repeating the same split for a fragment.
    /// Inseparable overlaps retain their complete conservative closure, so the
    /// preferred work target is not a hard bound for every layout.
    pub(crate) fn compaction_debt_is_clear(
        &self,
        files: &[FileMeta],
        cf_id: u32,
    ) -> MidgeResult<bool> {
        let Some(levels) = self.validated_levels(files, cf_id)? else {
            return Ok(true);
        };
        if (1..self.config.max_levels)
            .any(|level| !crate::compaction::layout::repair_components(&levels[level]).is_empty())
        {
            return Ok(false);
        }
        if !levels[0].is_empty() {
            return Ok(false);
        }
        Ok(!(1..self.config.max_levels.saturating_sub(1)).any(|level| {
            let level_size: u64 = levels[level].iter().map(|file| file.size_bytes).sum();
            level_size
                > self.level_target_size(u32::try_from(level).expect("level index fits in u32"))
        }))
    }

    fn validated_levels<'a>(
        &self,
        files: &'a [FileMeta],
        cf_id: u32,
    ) -> MidgeResult<Option<Vec<Vec<&'a FileMeta>>>> {
        let cf_files: Vec<&FileMeta> = files.iter().filter(|file| file.cf_id == cf_id).collect();
        if cf_files.is_empty() {
            return Ok(None);
        }
        self.validate_file_metadata(&cf_files, cf_id)?;
        let mut levels = vec![Vec::new(); self.config.max_levels];
        for file in cf_files {
            levels[file.level as usize].push(file);
        }
        Ok(Some(levels))
    }

    fn validate_file_metadata(&self, files: &[&FileMeta], cf_id: u32) -> MidgeResult<()> {
        for file in files {
            if file.level as usize >= self.config.max_levels {
                return Err(MidgeError::Corruption(format!(
                    "SST '{}' for column family {cf_id} has unsupported level {}",
                    file.name, file.level
                )));
            }
            let (Some(smallest), Some(largest)) = (&file.smallest_key, &file.largest_key) else {
                return Err(MidgeError::Corruption(format!(
                    "SST '{}' for column family {cf_id} is missing key-range metadata",
                    file.name
                )));
            };
            if smallest > largest {
                return Err(MidgeError::Corruption(format!(
                    "SST '{}' for column family {cf_id} has an inverted key range",
                    file.name
                )));
            }
        }
        Ok(())
    }

    /// Classic leveled size rule:
    ///   level=0: threshold tuned for L0
    ///   level=1: explicitly configured
    ///   level>=2: `l1_target_size` * (multiplier^(level - 1))
    fn level_target_size(&self, level: u32) -> u64 {
        match level {
            0 => self.config.l0_compaction_threshold,
            1 => self.config.l1_target_size,
            _ => {
                let exp = level - 1;
                self.config
                    .l1_target_size
                    .saturating_mul(self.config.level_multiplier.saturating_pow(exp))
            }
        }
    }

    /// Build a compaction plan for L0 → L1.
    ///
    /// Level order comes first: the batch never moves a file to L1 while an
    /// older L0 file still overlaps its keys (see
    /// [`select_level_ordered_l0_batch`]). Within that rule the batch is
    /// read-aware: hot files compact first to cut read amplification, and the
    /// oldest file is always the first pick so read-heat skew cannot starve
    /// cold data (#148).
    fn plan_zero_level(
        &self,
        levels: &[Vec<&FileMeta>],
        cf_id: u32,
    ) -> MidgeResult<Option<CompactionPlan>> {
        if levels[0].is_empty() {
            return Ok(None);
        }

        // Reads share atomic counters with these metadata references. Sample
        // each counter once so every comparison in this decision sees fixed keys.
        let candidates: Vec<(&FileMeta, u64)> = levels[0]
            .iter()
            .map(|&file| (file, file.get_read_count()))
            .collect();
        #[cfg(test)]
        tests::after_l0_candidate_capture();
        let batch_size = levels[0]
            .len()
            .min(self.config.l0_file_count_threshold.max(1));
        let l0_batch = select_level_ordered_l0_batch(&candidates, batch_size);

        let (source_files, target_files) =
            self.complete_overlap_span(&l0_batch, &levels[1], cf_id, 0, 1)?;
        let input_files = combined_input_files(&source_files, &target_files);
        let (point_tombstone_gc_eligible, range_tombstone_gc_eligible) =
            Self::tombstone_gc_eligibility(levels, &input_files)?;

        Ok(Some(CompactionPlan {
            purpose: CompactionPurpose::Merge,
            input_files,
            source_files,
            target_files,
            source_level: 0,
            target_level: 1,
            cf_id,
            output_seq: 0,
            target_sst_size: super::DEFAULT_TARGET_SST_SIZE,
            compaction_memory_limit: super::DEFAULT_COMPACTION_MEMORY_LIMIT,
            snapshot_horizon: None,
            point_tombstone_gc_eligible,
            range_tombstone_gc_eligible,
            grandparent_overlap: super::GrandparentOverlap::default(),
        }))
    }

    fn plan_inner_level_filtered(
        &self,
        levels: &[Vec<&FileMeta>],
        cf_id: u32,
        level: usize,
        cursor: Option<&SelectionCursor>,
        eligible: &dyn Fn(&FileMeta) -> bool,
    ) -> MidgeResult<Option<CompactionPlan>> {
        if levels[level].is_empty() {
            return Ok(None);
        }

        // Select a bounded, contiguous source-level range. Every overlapping
        // target file is still included below; overlap completeness is a
        // correctness requirement and must not be truncated to meet the cap.
        let mut source_files = levels[level].clone();
        source_files.sort_by(|left, right| {
            left.smallest_key
                .cmp(&right.smallest_key)
                .then_with(|| left.name.cmp(&right.name))
        });
        // Keep a contiguous available component. Combining both sides of an
        // active publication range would reserve a conflicting output span.
        let start = cursor.map_or(0, |cursor| {
            debug_assert!(cursor.reservation.bytes() >= cursor.key.len() + cursor.name.len());
            source_files.partition_point(|file| {
                (
                    file.smallest_key.as_deref().unwrap_or_default(),
                    file.name.as_str(),
                ) <= (cursor.key.as_slice(), cursor.name.as_str())
            })
        });
        let selected = source_files[start..]
            .iter()
            .position(|file| eligible(file))
            .map(|offset| (start + offset, source_files.len()))
            .or_else(|| {
                source_files[..start]
                    .iter()
                    .position(|file| eligible(file))
                    .map(|index| (index, start))
            });
        let Some((first, end)) = selected else {
            return Ok(None);
        };
        source_files = source_files
            .into_iter()
            .skip(first)
            .take(end - first)
            .take_while(|file| eligible(file))
            .collect();
        source_files.truncate(self.config.l0_file_count_threshold.max(1));
        if source_files.is_empty() {
            return Ok(None);
        }
        let source_level = u32::try_from(level).expect("level index fits in u32");
        let target_level = u32::try_from(level + 1).expect("level index fits in u32");
        let (mut source_names, mut target_files) = self.complete_overlap_span(
            &source_files,
            &levels[level + 1],
            cf_id,
            source_level,
            target_level,
        )?;
        if self.exceeds_work_target(&source_files, &levels[level + 1], &target_files) {
            source_files.truncate(1);
            (source_names, target_files) = self.complete_overlap_span(
                &source_files,
                &levels[level + 1],
                cf_id,
                source_level,
                target_level,
            )?;
            // The output roller owns enabled level+2 overlap limits. A large
            // level+1 target span is not evidence that those output cuts fail;
            // retain source fragmentation only when the overlap policy is off.
            if self.exceeds_work_target(&source_files, &levels[level + 1], &target_files)
                && self.config.max_grandparent_overlap_bytes == 0
            {
                if let Some(split_key) = Self::fragmentation_split_key(
                    source_files[0],
                    &levels[level],
                    &levels[level + 1],
                ) {
                    return Ok(Some(Self::source_fragmentation_plan(
                        source_files[0],
                        cf_id,
                        split_key,
                    )));
                }
            }
        }
        let input_files = combined_input_files(&source_names, &target_files);
        let (point_tombstone_gc_eligible, range_tombstone_gc_eligible) =
            Self::tombstone_gc_eligibility(levels, &input_files)?;

        Ok(Some(CompactionPlan {
            purpose: CompactionPurpose::Merge,
            input_files,
            source_files: source_names,
            target_files,
            source_level,
            target_level,
            cf_id,
            output_seq: 0,
            target_sst_size: super::DEFAULT_TARGET_SST_SIZE,
            compaction_memory_limit: super::DEFAULT_COMPACTION_MEMORY_LIMIT,
            snapshot_horizon: None,
            point_tombstone_gc_eligible,
            range_tombstone_gc_eligible,
            grandparent_overlap: super::GrandparentOverlap::default(),
        }))
    }

    fn exceeds_work_target(
        &self,
        source_files: &[&FileMeta],
        target_files: &[&FileMeta],
        selected_targets: &[String],
    ) -> bool {
        let Some(limit) = self.work_target_bytes else {
            return false;
        };
        let selected: std::collections::HashSet<_> =
            selected_targets.iter().map(String::as_str).collect();
        let input_bytes = source_files
            .iter()
            .chain(
                target_files
                    .iter()
                    .filter(|file| selected.contains(file.name.as_str())),
            )
            .try_fold(0_u64, |total, file| total.checked_add(file.size_bytes));
        input_bytes.is_none_or(|bytes| bytes > u64::try_from(limit).unwrap_or(u64::MAX))
    }

    fn fragmentation_split_key(
        source: &FileMeta,
        source_level: &[&FileMeta],
        target_level: &[&FileMeta],
    ) -> Option<Vec<u8>> {
        if source_level
            .iter()
            .chain(target_level)
            .any(|file| !file.key_bounds_complete)
            || !crate::compaction::layout::repair_components(source_level).is_empty()
            || !crate::compaction::layout::repair_components(target_level).is_empty()
        {
            return None;
        }
        let (smallest, largest) = source
            .smallest_key
            .as_ref()
            .zip(source.largest_key.as_ref())?;
        let mut cuts: Vec<_> = target_level
            .iter()
            .filter_map(|file| file.smallest_key.as_ref())
            .filter(|key| smallest < *key && *key < largest)
            .collect();
        cuts.sort_unstable();
        cuts.dedup();
        cuts.get(cuts.len() / 2).map(|key| (*key).clone())
    }

    fn source_fragmentation_plan(
        source: &FileMeta,
        cf_id: u32,
        split_key: Vec<u8>,
    ) -> CompactionPlan {
        CompactionPlan {
            purpose: CompactionPurpose::Fragment { split_key },
            input_files: vec![source.name.clone()],
            source_files: vec![source.name.clone()],
            target_files: Vec::new(),
            source_level: source.level,
            target_level: source.level,
            cf_id,
            output_seq: 0,
            target_sst_size: super::DEFAULT_TARGET_SST_SIZE,
            compaction_memory_limit: super::DEFAULT_COMPACTION_MEMORY_LIMIT,
            snapshot_horizon: None,
            point_tombstone_gc_eligible: false,
            range_tombstone_gc_eligible: false,
            grandparent_overlap: super::GrandparentOverlap::default(),
        }
    }

    fn tombstone_gc_eligibility(
        levels: &[Vec<&FileMeta>],
        input_files: &[String],
    ) -> MidgeResult<(bool, bool)> {
        let selected_names: std::collections::HashSet<_> =
            input_files.iter().map(String::as_str).collect();
        // Target files selected by the overlap closure can extend beyond the
        // original source range. The proof must cover the full output range;
        // otherwise a tombstone in that extension could be dropped while an
        // unselected deeper file still contains the value it masks.
        let selected_files = levels
            .iter()
            .flatten()
            .filter(|file| selected_names.contains(file.name.as_str()))
            .copied()
            .collect::<Vec<_>>();
        let (min_key, max_key) = smallest_and_largest(&selected_files)?;
        let unselected_point_overlap = levels.iter().flatten().any(|file| {
            !selected_names.contains(file.name.as_str())
                && file
                    .smallest_key
                    .as_ref()
                    .zip(file.largest_key.as_ref())
                    .is_none_or(|(smallest, largest)| {
                        smallest.as_slice() <= max_key.as_slice()
                            && largest.as_slice() >= min_key.as_slice()
                    })
        });
        let point_tombstone_gc_eligible = !unselected_point_overlap;

        // Complete bounds include both range endpoints. Legacy/incomplete
        // bounds cannot establish disjointness, even outside their point span.
        let total_files = levels.iter().map(Vec::len).sum::<usize>();
        let complete_bounds = levels.iter().flatten().all(|file| file.key_bounds_complete);
        let range_tombstone_gc_eligible =
            point_tombstone_gc_eligible && (selected_names.len() == total_files || complete_bounds);
        Ok((point_tombstone_gc_eligible, range_tombstone_gc_eligible))
    }

    fn validate_source_fan_in(
        &self,
        source_files: &[String],
        cf_id: u32,
        source_level: u32,
        target_level: u32,
    ) -> MidgeResult<()> {
        let limit = self.config.max_compaction_input_files.max(1);
        let active_streams = if source_level == 0 {
            source_files.len()
        } else {
            usize::from(!source_files.is_empty())
        };
        if active_streams > limit {
            return Err(MidgeError::resource_limit(ResourceLimitReason::Other, format!(
                "compaction L{source_level}->L{target_level} for column family {cf_id} requires {active_streams} simultaneous source streams, exceeding the configured safety limit {limit}",
            )));
        }
        Ok(())
    }

    fn complete_overlap_span(
        &self,
        source_files: &[&FileMeta],
        target_files: &[&FileMeta],
        cf_id: u32,
        source_level: u32,
        target_level: u32,
    ) -> MidgeResult<(Vec<String>, Vec<String>)> {
        let (min_key, max_key) = smallest_and_largest(source_files)?;
        let mut source_names = source_files
            .iter()
            .map(|file| file.name.clone())
            .collect::<Vec<_>>();
        source_names.dedup();
        self.validate_source_fan_in(&source_names, cf_id, source_level, target_level)?;

        let mut ordered_targets = target_files.to_vec();
        ordered_targets.sort_by(|left, right| {
            left.smallest_key
                .cmp(&right.smallest_key)
                .then_with(|| left.largest_key.cmp(&right.largest_key))
                .then_with(|| left.name.cmp(&right.name))
        });
        let first_overlap = ordered_targets.iter().position(|file| {
            file.smallest_key.as_deref().is_some_and(|smallest| {
                smallest <= max_key.as_slice()
                    && file
                        .largest_key
                        .as_deref()
                        .is_some_and(|largest| largest >= min_key.as_slice())
            })
        });
        let Some(mut first) = first_overlap else {
            return Ok((source_names, Vec::new()));
        };
        let mut last = ordered_targets
            .iter()
            .rposition(|file| {
                file.smallest_key.as_deref().is_some_and(|smallest| {
                    smallest <= max_key.as_slice()
                        && file
                            .largest_key
                            .as_deref()
                            .is_some_and(|largest| largest >= min_key.as_slice())
                })
            })
            .expect("first target overlap has a last overlap");
        let mut closure_min = min_key;
        let mut closure_max = max_key;
        for file in &ordered_targets[first..=last] {
            if let Some(smallest) = &file.smallest_key {
                closure_min = closure_min.min(smallest.clone());
            }
            if let Some(largest) = &file.largest_key {
                closure_max = closure_max.max(largest.clone());
            }
        }
        loop {
            let previous_overlaps = first.checked_sub(1).is_some_and(|index| {
                ordered_targets[index]
                    .largest_key
                    .as_deref()
                    .is_some_and(|largest| largest >= closure_min.as_slice())
            });
            if previous_overlaps {
                first -= 1;
                if let Some(smallest) = &ordered_targets[first].smallest_key {
                    closure_min = closure_min.min(smallest.clone());
                }
                if let Some(largest) = &ordered_targets[first].largest_key {
                    closure_max = closure_max.max(largest.clone());
                }
                continue;
            }
            let next_overlaps = ordered_targets
                .get(last.saturating_add(1))
                .is_some_and(|file| {
                    file.smallest_key
                        .as_deref()
                        .is_some_and(|smallest| smallest <= closure_max.as_slice())
                });
            if next_overlaps {
                last += 1;
                if let Some(largest) = &ordered_targets[last].largest_key {
                    closure_max = closure_max.max(largest.clone());
                }
                if let Some(smallest) = &ordered_targets[last].smallest_key {
                    closure_min = closure_min.min(smallest.clone());
                }
                continue;
            }
            break;
        }
        let target_names = ordered_targets[first..=last]
            .iter()
            .map(|file| file.name.clone())
            .collect();
        Ok((source_names, target_names))
    }
}

pub(super) fn combined_input_files(
    source_files: &[String],
    target_files: &[String],
) -> Vec<String> {
    let mut inputs = Vec::with_capacity(source_files.len().saturating_add(target_files.len()));
    inputs.extend_from_slice(source_files);
    inputs.extend_from_slice(target_files);
    dedupe_sort(&mut inputs);
    inputs
}

/// Extract smallest and largest user keys across a slice of `FileMeta`.
fn smallest_and_largest(files: &[&FileMeta]) -> MidgeResult<(Vec<u8>, Vec<u8>)> {
    let smallest = files
        .iter()
        .map(|file| {
            file.smallest_key.clone().ok_or_else(|| {
                MidgeError::Corruption(format!(
                    "SST '{}' is missing its smallest-key metadata",
                    file.name
                ))
            })
        })
        .collect::<MidgeResult<Vec<_>>>()?
        .into_iter()
        .min()
        .ok_or_else(|| MidgeError::Internal("compaction range has no input files".to_string()))?;
    let largest = files
        .iter()
        .map(|file| {
            file.largest_key.clone().ok_or_else(|| {
                MidgeError::Corruption(format!(
                    "SST '{}' is missing its largest-key metadata",
                    file.name
                ))
            })
        })
        .collect::<MidgeResult<Vec<_>>>()?
        .into_iter()
        .max()
        .ok_or_else(|| MidgeError::Internal("compaction range has no input files".to_string()))?;
    Ok((smallest, largest))
}

/// Choose the L0 files for one L0 → L1 compaction without breaking level
/// order (#902).
///
/// Every read that stops at the first level holding a key relies on deeper
/// levels holding only older versions. Moving a file to L1 while an older L0
/// file still overlaps its keys breaks that: L1 would hold a newer version
/// than L0. So a file may join the batch only once every older L0 file whose
/// key range overlaps it is already in the batch. The oldest remaining file is
/// always admissible, so the batch fills to `batch_size`; among admissible
/// files the hottest goes first (older first on ties), so hot data still
/// compacts early where order allows, and the oldest file is the first pick.
/// Unknown key bounds count as overlapping everything.
fn select_level_ordered_l0_batch<'a>(
    candidates: &[(&'a FileMeta, u64)],
    batch_size: usize,
) -> Vec<&'a FileMeta> {
    let mut remaining: Vec<(&FileMeta, u64)> = candidates.to_vec();
    remaining.sort_by(|(left, _), (right, _)| file_age_key(left).cmp(&file_age_key(right)));
    let mut batch = Vec::with_capacity(batch_size);
    if batch_size > 0 && !remaining.is_empty() {
        // The oldest file first, unconditionally: it is always admissible,
        // and taking it before any heat comparison is what keeps read-heat
        // skew from starving cold data (#148).
        batch.push(remaining.remove(0).0);
    }
    while batch.len() < batch_size && !remaining.is_empty() {
        // `remaining` is in age order: the older files of index `i` are the
        // ones before it, and all of them must already be out of `remaining`.
        let pick = remaining
            .iter()
            .enumerate()
            .filter(|(index, (file, _))| {
                remaining[..*index]
                    .iter()
                    .all(|(older, _)| !l0_key_ranges_overlap(older, file))
            })
            .max_by(|(_, (left, left_heat)), (_, (right, right_heat))| {
                left_heat
                    .cmp(right_heat)
                    .then_with(|| file_age_key(right).cmp(&file_age_key(left)))
            })
            .map(|(index, _)| index)
            .expect("the oldest remaining L0 file is always admissible");
        batch.push(remaining.remove(pick).0);
    }
    batch
}

/// Whether two files' inclusive key ranges intersect; a file without complete
/// bounds (missing endpoints, or a legacy entry whose range tombstones were
/// not folded into its bounds) may hold any key, so it overlaps everything.
fn l0_key_ranges_overlap(left: &FileMeta, right: &FileMeta) -> bool {
    if !left.key_bounds_complete || !right.key_bounds_complete {
        return true;
    }
    match (
        &left.smallest_key,
        &left.largest_key,
        &right.smallest_key,
        &right.largest_key,
    ) {
        (Some(left_first), Some(left_last), Some(right_first), Some(right_last)) => {
            left_first <= right_last && right_first <= left_last
        }
        _ => true,
    }
}

fn file_age_key(file: &FileMeta) -> (u64, &str) {
    let encoded_sequence = std::path::Path::new(&file.name)
        .file_stem()
        .and_then(|stem| stem.to_str())
        .and_then(|stem| stem.rsplit('_').next())
        .and_then(|sequence| sequence.parse::<u64>().ok());
    (file.sst_seq.max(encoded_sequence.unwrap_or(0)), &file.name)
}

/// Deduplicate + sort file list for deterministic plan output.
fn dedupe_sort(v: &mut Vec<String>) {
    v.sort();
    v.dedup();
}

impl Default for Compactor {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        static L0_CANDIDATE_CAPTURE_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }

    pub(super) fn after_l0_candidate_capture() {
        let hook = L0_CANDIDATE_CAPTURE_HOOK.with(|slot| slot.borrow_mut().take());
        if let Some(hook) = hook {
            hook();
        }
    }

    fn make_file(
        name: &str,
        cf_id: u32,
        level: u32,
        size_bytes: u64,
        smallest_key: Option<Vec<u8>>,
        largest_key: Option<Vec<u8>>,
    ) -> FileMeta {
        FileMeta {
            name: name.to_string(),
            cf_id,
            level,
            size_bytes,
            content_crc32c: None,
            sst_seq: 0,
            smallest_key,
            largest_key,
            smallest_seq: None,
            largest_seq: None,
            key_bounds_complete: false,
            earliest_expiration_millis: None,
            sublevel: 0,
            read_count: std::sync::Arc::default(),
        }
    }

    // ============================================================================
    // Tests for level target size calculation invariant
    // ============================================================================

    #[test]
    fn should_calculate_level_target_sizes_when_multiplying_by_level_multiplier() {
        // Arrange
        let compactor = Compactor::new();

        // Act
        let l0_target = compactor.level_target_size(0); // 4MB
        let l1_target = compactor.level_target_size(1); // 40MB
        let l2_target = compactor.level_target_size(2); // 40MB * 10 = 400MB

        // Assert: exponential growth by multiplier
        assert_eq!(l1_target, compactor.config.l1_target_size);
        assert_eq!(l1_target, l0_target * 10);
        assert_eq!(l2_target, l1_target * 10);
    }

    #[test]
    fn should_calculate_exponential_level_targets_for_higher_levels() {
        // Arrange
        let compactor = Compactor::new();
        let l1_target = compactor.config.l1_target_size;
        let multiplier = compactor.config.level_multiplier;

        // Act: calculate higher level targets

        // Assert: verify exponential growth
        assert_eq!(compactor.level_target_size(2), l1_target * multiplier);
        assert_eq!(
            compactor.level_target_size(3),
            l1_target * multiplier * multiplier
        );
        assert_eq!(
            compactor.level_target_size(4),
            l1_target * multiplier * multiplier * multiplier
        );
    }

    #[test]
    fn should_handle_saturation_with_large_exponents() {
        // Arrange: a level high enough that multiplier^(level-1) overflows u64
        // (10^25 vastly exceeds u64::MAX), so saturating_pow/saturating_mul
        // must clamp instead of panicking.
        let compactor = Compactor::new();

        // Act
        let saturated_target = compactor.level_target_size(25);

        // Assert: result is clamped to u64::MAX, not wrapped or panicked
        assert_eq!(saturated_target, u64::MAX);
    }

    // ============================================================================
    // Tests for LeveledCompactionConfig invariants
    // ============================================================================

    #[test]
    fn should_have_l1_target_as_multiple_of_l0_threshold() {
        // Arrange
        // (no setup required)

        // Act
        let config = LeveledCompactionConfig::default();

        // Assert: L1 = L0 * multiplier
        assert_eq!(
            config.l1_target_size,
            config.l0_compaction_threshold * config.level_multiplier
        );
    }

    // ============================================================================
    // Tests for compaction picking invariants
    // ============================================================================

    #[test]
    fn should_return_none_when_no_files_exist() {
        // Arrange
        let compactor = Compactor::new();
        let empty_files = [];

        // Act
        let plan = compactor
            .pick_compaction(&empty_files, 0)
            .expect("compaction planning");

        // Assert
        assert!(plan.is_none());
    }

    #[test]
    fn should_return_none_when_no_files_for_cf() {
        // Arrange
        let compactor = Compactor::new();
        let files = vec![
            make_file(
                "file1.sst",
                0,
                0,
                1000,
                Some(b"a".to_vec()),
                Some(b"b".to_vec()),
            ),
            make_file(
                "file2.sst",
                0,
                0,
                1000,
                Some(b"c".to_vec()),
                Some(b"d".to_vec()),
            ),
        ];

        // Act: request compaction for different CF
        let plan = compactor
            .pick_compaction(&files, 1)
            .expect("compaction planning");

        // Assert
        assert!(plan.is_none());
    }

    #[test]
    fn should_trigger_l0_compaction_when_size_exceeds_threshold() {
        // Arrange
        let compactor = Compactor::new();
        let threshold = compactor.config.l0_compaction_threshold;

        let files = vec![
            make_file(
                "file1.sst",
                0,
                0,
                threshold / 2 + 1,
                Some(b"a".to_vec()),
                Some(b"m".to_vec()),
            ),
            make_file(
                "file2.sst",
                0,
                0,
                threshold / 2 + 1,
                Some(b"n".to_vec()),
                Some(b"z".to_vec()),
            ),
        ];

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("compaction planning");

        // Assert: should trigger L0 → L1 compaction
        assert!(plan.is_some());
        let plan = plan.unwrap();
        assert_eq!(plan.source_level, 0);
        assert_eq!(plan.target_level, 1);
    }

    #[test]
    fn should_trigger_l0_compaction_when_file_count_exceeds_threshold() {
        // Arrange
        let compactor = Compactor::new();
        let count_threshold = compactor.config.l0_file_count_threshold;

        let mut files = Vec::new();
        for i in 0..=count_threshold {
            let byte = u8::try_from(i).unwrap_or_else(|_| {
                panic!("test fixture key index must fit in u8 for synthetic payload");
            });
            files.push(make_file(
                &format!("file{i}.sst"),
                0,
                0,
                1000,
                Some(vec![byte]),
                Some(vec![byte.wrapping_add(1)]),
            ));
        }

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("compaction planning");

        // Assert: should trigger due to file count
        assert!(plan.is_some());
        assert_eq!(plan.unwrap().source_level, 0);
    }

    #[test]
    fn should_trigger_inner_level_compaction_when_size_exceeds() {
        // Arrange
        let compactor = Compactor::new();
        let l1_target = compactor.config.l1_target_size;

        let files = vec![
            // L1 files exceeding target size
            make_file(
                "file1.sst",
                0,
                1,
                l1_target / 2 + 1,
                Some(b"a".to_vec()),
                Some(b"m".to_vec()),
            ),
            make_file(
                "file2.sst",
                0,
                1,
                l1_target / 2 + 1,
                Some(b"n".to_vec()),
                Some(b"z".to_vec()),
            ),
        ];

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("compaction planning");

        // Assert: should trigger L1 → L2 compaction
        assert!(plan.is_some());
        let plan = plan.unwrap();
        assert_eq!(plan.source_level, 1);
        assert_eq!(plan.target_level, 2);
    }

    #[test]
    fn should_prioritize_overfull_inner_level_over_ordinary_l0() {
        // Arrange
        let compactor = Compactor::new();
        let l0_threshold = compactor.config.l0_compaction_threshold;
        let l1_target = compactor.config.l1_target_size;

        let files = vec![
            // L0 exceeding threshold
            make_file(
                "l0_file1.sst",
                0,
                0,
                l0_threshold / 2 + 1,
                Some(b"a".to_vec()),
                Some(b"m".to_vec()),
            ),
            make_file(
                "l0_file2.sst",
                0,
                0,
                l0_threshold / 2 + 1,
                Some(b"n".to_vec()),
                Some(b"z".to_vec()),
            ),
            // L1 also exceeding target
            make_file(
                "l1_file1.sst",
                0,
                1,
                l1_target + 1,
                Some(b"a".to_vec()),
                Some(b"z".to_vec()),
            ),
        ];

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("compaction planning");

        // Assert: downstream debt should be paid before ordinary L0 work
        assert!(plan.is_some());
        assert_eq!(plan.unwrap().source_level, 1);
    }

    #[test]
    fn should_not_compact_when_all_levels_within_threshold() {
        // Arrange
        let compactor = Compactor::new();

        let files = vec![
            make_file(
                "file1.sst",
                0,
                1,
                1000,
                Some(b"a".to_vec()),
                Some(b"z".to_vec()),
            ),
            make_file(
                "file2.sst",
                0,
                2,
                1000,
                Some(b"a".to_vec()),
                Some(b"z".to_vec()),
            ),
        ];

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("compaction planning");

        // Assert: no compaction triggered
        assert!(plan.is_none());
    }

    /// Selected table names are random, so key order says nothing about them.
    #[test]
    fn should_plan_an_exact_replacement_when_repair_names_are_not_in_key_order() {
        // Arrange
        let compactor = Compactor::new();
        let mut files = vec![
            make_file("z.sst", 0, 1, 10, Some(b"a".to_vec()), Some(b"y".to_vec())),
            make_file("a.sst", 0, 1, 10, Some(b"b".to_vec()), Some(b"c".to_vec())),
        ];
        for file in &mut files {
            file.key_bounds_complete = true;
        }

        // Act
        let plan = compactor
            .pick_repair_compaction(&files, 0)
            .expect("repair plan")
            .expect("overlap debt");

        // Assert: the executor refuses any other input list.
        assert_eq!(
            plan.input_files,
            combined_input_files(&plan.source_files, &plan.target_files)
        );
    }

    #[test]
    fn should_repair_underfull_transitive_inner_overlap_before_size_work() {
        // Arrange
        let compactor = Compactor::new();
        let mut files = vec![
            make_file("a.sst", 0, 1, 10, Some(b"a".to_vec()), Some(b"z".to_vec())),
            make_file("b.sst", 0, 1, 10, Some(b"b".to_vec()), Some(b"c".to_vec())),
            make_file("c.sst", 0, 1, 10, Some(b"d".to_vec()), Some(b"e".to_vec())),
            make_file(
                "other.sst",
                0,
                1,
                10,
                Some(b"zz".to_vec()),
                Some(b"zzz".to_vec()),
            ),
        ];
        for file in &mut files {
            file.key_bounds_complete = true;
        }

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("repair plan")
            .expect("overlap debt");

        // Assert
        assert_eq!((plan.source_level, plan.target_level), (1, 1));
        assert_eq!(plan.input_files, ["a.sst", "b.sst", "c.sst"]);
        assert!(!plan.point_tombstone_gc_eligible);
        assert!(!plan.range_tombstone_gc_eligible);
        assert!(!compactor.compaction_debt_is_clear(&files, 0).expect("debt"));
    }

    #[test]
    fn should_repair_three_file_equality_without_repairing_two_file_boundary() {
        // Arrange
        let compactor = Compactor::new();
        let mut files = vec![
            make_file(
                "left.sst",
                0,
                2,
                10,
                Some(b"a".to_vec()),
                Some(b"m".to_vec()),
            ),
            make_file(
                "middle.sst",
                0,
                2,
                10,
                Some(b"m".to_vec()),
                Some(b"m".to_vec()),
            ),
            make_file(
                "right.sst",
                0,
                2,
                10,
                Some(b"m".to_vec()),
                Some(b"z".to_vec()),
            ),
        ];
        for file in &mut files {
            file.key_bounds_complete = true;
        }

        // Act
        let three = compactor
            .pick_compaction(&files, 0)
            .expect("three-way plan");
        files.remove(1);
        let two = compactor.pick_compaction(&files, 0).expect("two-way plan");

        // Assert
        assert_eq!(three.expect("three-way debt").input_files.len(), 3);
        assert!(two.is_none());
    }

    #[test]
    fn should_report_debt_clear_only_without_l0_or_overfull_inner_levels() {
        // Arrange
        let compactor = Compactor::with_config(LeveledCompactionConfig {
            l1_target_size: 10,
            level_multiplier: 10,
            max_levels: 4,
            ..LeveledCompactionConfig::default()
        });
        let soft_inner = vec![make_file(
            "soft-l1.sst",
            0,
            1,
            10,
            Some(b"a".to_vec()),
            Some(b"b".to_vec()),
        )];
        let l0 = vec![make_file(
            "l0.sst",
            0,
            0,
            1,
            Some(b"a".to_vec()),
            Some(b"b".to_vec()),
        )];
        let overfull = vec![make_file(
            "overfull-l2.sst",
            0,
            2,
            101,
            Some(b"a".to_vec()),
            Some(b"b".to_vec()),
        )];
        let bottom = vec![make_file(
            "bottom.sst",
            0,
            3,
            u64::MAX,
            Some(b"a".to_vec()),
            Some(b"b".to_vec()),
        )];

        // Act
        // Assert
        assert!(compactor
            .compaction_debt_is_clear(&soft_inner, 0)
            .expect("soft inner debt"));
        assert!(!compactor.compaction_debt_is_clear(&l0, 0).expect("L0 debt"));
        assert!(!compactor
            .compaction_debt_is_clear(&overfull, 0)
            .expect("overfull inner debt"));
        assert!(compactor
            .compaction_debt_is_clear(&bottom, 0)
            .expect("bottom-level debt"));
    }

    // ============================================================================
    // Tests for key range overlap detection invariant
    // ============================================================================

    #[test]
    fn should_include_overlapping_files_in_compaction_plan() {
        // Arrange
        let compactor = Compactor::new();
        let threshold = compactor.config.l0_compaction_threshold;

        let files = vec![
            // L0 file triggering compaction
            make_file(
                "l0_file.sst",
                0,
                0,
                threshold + 1,
                Some(b"b".to_vec()),
                Some(b"c".to_vec()),
            ),
            // L1 file overlapping
            make_file(
                "l1_overlap.sst",
                0,
                1,
                1000,
                Some(b"a".to_vec()),
                Some(b"d".to_vec()),
            ),
            // L1 file non-overlapping
            make_file(
                "l1_no_overlap.sst",
                0,
                1,
                1000,
                Some(b"x".to_vec()),
                Some(b"z".to_vec()),
            ),
        ];

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("compaction planning");

        // Assert: plan includes overlapping file
        assert!(plan.is_some());
        let plan = plan.unwrap();
        assert!(plan.input_files.contains(&"l0_file.sst".to_string()));
        assert!(plan.input_files.contains(&"l1_overlap.sst".to_string()));
        assert!(!plan.input_files.contains(&"l1_no_overlap.sst".to_string()));
    }

    #[test]
    fn should_fail_compaction_planning_when_file_key_range_is_missing() {
        // Arrange
        let compactor = Compactor::new();
        let threshold = compactor.config.l0_compaction_threshold;

        let files = vec![
            make_file("l0_file.sst", 0, 0, threshold + 1, None, None), // No key range
        ];

        // Act
        let error = compactor
            .pick_compaction(&files, 0)
            .expect_err("missing persisted key-range metadata must fail closed");

        // Assert
        assert!(matches!(
            error,
            cntryl_midge_core::common::MidgeError::Corruption(_)
        ));
    }

    #[test]
    fn should_fail_compaction_planning_when_target_file_key_range_is_missing() {
        // Arrange
        let compactor = Compactor::new();
        let files = vec![
            make_file(
                "source.sst",
                0,
                0,
                compactor.config.l0_compaction_threshold + 1,
                Some(b"a".to_vec()),
                Some(b"z".to_vec()),
            ),
            make_file("unknown-target.sst", 0, 1, 1, None, None),
        ];

        // Act
        let error = compactor
            .pick_compaction(&files, 0)
            .expect_err("unknown target overlap must fail closed");

        // Assert
        assert!(matches!(
            error,
            cntryl_midge_core::common::MidgeError::Corruption(_)
        ));
    }

    #[test]
    fn should_fail_compaction_planning_when_file_key_range_is_inverted() {
        // Arrange
        let compactor = Compactor::new();
        let files = vec![make_file(
            "inverted.sst",
            0,
            0,
            compactor.config.l0_compaction_threshold + 1,
            Some(b"z".to_vec()),
            Some(b"a".to_vec()),
        )];

        // Act
        let error = compactor
            .pick_compaction(&files, 0)
            .expect_err("inverted range must fail closed");

        // Assert
        assert!(matches!(
            error,
            cntryl_midge_core::common::MidgeError::Corruption(_)
        ));
    }

    // ============================================================================
    // Tests for file deduplication invariant
    // ============================================================================

    #[test]
    fn should_deduplicate_files_in_compaction_plan() {
        // Arrange: force a real collision through bounded_overlap_closure by
        // giving the *same* file name at both the source level (L1) and the
        // overlapping target level (L2). The overlap closure independently
        // collects source files and overlapping target files, so without
        // `dedupe_sort` this name would appear twice in `input_files`.
        let compactor = Compactor::with_config(LeveledCompactionConfig {
            l1_target_size: 1,
            ..LeveledCompactionConfig::default()
        });
        let files = vec![
            make_file(
                "dup.sst",
                0,
                1,
                2, // exceeds l1_target_size of 1, triggers L1->L2 planning
                Some(b"a".to_vec()),
                Some(b"z".to_vec()),
            ),
            make_file("dup.sst", 0, 2, 1, Some(b"a".to_vec()), Some(b"z".to_vec())),
        ];

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("compaction planning")
            .expect("plan for oversized L1");

        // Assert: the colliding name is deduplicated to a single entry
        assert_eq!(
            plan.input_files.iter().filter(|n| *n == "dup.sst").count(),
            1,
            "duplicate file name across source/target overlap must be deduplicated"
        );
        assert_eq!(plan.input_files, vec!["dup.sst".to_string()]);
    }

    #[test]
    fn should_sort_files_in_compaction_plan() {
        // Arrange
        let compactor = Compactor::new();
        let threshold = compactor.config.l0_compaction_threshold;

        let files = vec![
            make_file(
                "z_file.sst",
                0,
                0,
                threshold / 2 + 1,
                Some(b"z".to_vec()),
                Some(b"zz".to_vec()),
            ),
            make_file(
                "a_file.sst",
                0,
                0,
                threshold / 2 + 1,
                Some(b"a".to_vec()),
                Some(b"aa".to_vec()),
            ),
            make_file(
                "m_file.sst",
                0,
                0,
                threshold / 2 + 1,
                Some(b"m".to_vec()),
                Some(b"mm".to_vec()),
            ),
        ];

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("compaction planning");

        // Assert: files should be sorted
        let plan = plan.unwrap();
        let mut sorted = plan.input_files.clone();
        sorted.sort();
        assert_eq!(plan.input_files, sorted);
    }

    // ============================================================================
    // Tests for determinism invariant
    // ============================================================================

    #[test]
    fn should_produce_same_plan_for_identical_input() {
        // Arrange
        let compactor = Compactor::new();
        let threshold = compactor.config.l0_compaction_threshold;

        let files = vec![
            make_file(
                "l0_file.sst",
                0,
                0,
                threshold + 1,
                Some(b"a".to_vec()),
                Some(b"z".to_vec()),
            ),
            make_file(
                "l1_file.sst",
                0,
                1,
                1000,
                Some(b"a".to_vec()),
                Some(b"z".to_vec()),
            ),
        ];

        // Act: run pick_compaction twice
        let plan1 = compactor
            .pick_compaction(&files, 0)
            .expect("first compaction planning");
        let plan2 = compactor
            .pick_compaction(&files, 0)
            .expect("second compaction planning");

        // Assert: plans should be identical
        assert_eq!(plan1.is_some(), plan2.is_some());
        if let (Some(p1), Some(p2)) = (plan1, plan2) {
            assert_eq!(p1.input_files, p2.input_files);
            assert_eq!(p1.source_level, p2.source_level);
            assert_eq!(p1.target_level, p2.target_level);
        }
    }

    // ============================================================================
    // Tests for CF filtering invariant
    // ============================================================================

    #[test]
    fn should_only_include_files_from_specified_cf() {
        // Arrange
        let compactor = Compactor::new();
        let threshold = compactor.config.l0_compaction_threshold;

        let files = vec![
            make_file(
                "cf0_file1.sst",
                0,
                0,
                threshold / 2 + 1,
                Some(b"a".to_vec()),
                Some(b"m".to_vec()),
            ),
            make_file(
                "cf0_file2.sst",
                0,
                0,
                threshold / 2 + 1,
                Some(b"n".to_vec()),
                Some(b"z".to_vec()),
            ),
            make_file(
                "cf1_file.sst",
                1,
                0,
                threshold + 1,
                Some(b"a".to_vec()),
                Some(b"z".to_vec()),
            ),
        ];

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("compaction planning");

        // Assert: only CF 0 files in plan
        assert!(plan.is_some());
        let plan = plan.unwrap();
        assert_eq!(plan.cf_id, 0);
        assert!(!plan.input_files.iter().any(|f| f.contains("cf1")));
    }

    #[test]
    fn should_bound_l1_plus_compaction_batch_size_when_level_grows_large() {
        // Arrange
        let compactor = Compactor::new();
        let mut files = Vec::new();
        for index in 0..12_u8 {
            files.push(make_file(
                &format!("l1_{index:02}.sst"),
                0,
                1,
                compactor.config.l1_target_size,
                Some(vec![index]),
                Some(vec![index]),
            ));
        }

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("compaction planning")
            .expect("oversized L1 should produce a compaction plan");

        // Assert
        assert!(
            plan.input_files.len() <= compactor.config.l0_file_count_threshold,
            "inner-level compaction must keep its input batch bounded: {:?}",
            plan.input_files
        );
    }

    #[test]
    fn should_include_every_target_overlap_when_inner_source_batch_is_bounded() {
        // Arrange
        let compactor = Compactor::new();
        let mut files = Vec::new();
        for index in 0..8_u8 {
            files.push(make_file(
                &format!("source_{index}.sst"),
                0,
                1,
                compactor.config.l1_target_size,
                Some(vec![index]),
                Some(vec![index]),
            ));
        }
        for index in 0..6_u8 {
            files.push(make_file(
                &format!("target_{index}.sst"),
                0,
                2,
                1,
                Some(vec![0]),
                Some(vec![3]),
            ));
        }

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("compaction planning")
            .expect("inner-level plan");

        // Assert
        assert_eq!(
            plan.input_files
                .iter()
                .filter(|name| name.starts_with("source_"))
                .count(),
            compactor.config.l0_file_count_threshold
        );
        assert_eq!(
            plan.input_files
                .iter()
                .filter(|name| name.starts_with("target_"))
                .count(),
            6,
            "target overlap closure must never be truncated to the source cap"
        );
    }

    #[test]
    fn should_enable_tombstone_gc_with_key_range_bottommost_overlap_proof() {
        // Arrange
        let compactor = Compactor::with_config(LeveledCompactionConfig {
            l1_target_size: 1,
            ..LeveledCompactionConfig::default()
        });
        let complete_files = vec![
            make_file(
                "source.sst",
                0,
                1,
                2,
                Some(b"a".to_vec()),
                Some(b"z".to_vec()),
            ),
            make_file(
                "target.sst",
                0,
                2,
                1,
                Some(b"a".to_vec()),
                Some(b"z".to_vec()),
            ),
        ];
        let mut incomplete_files = complete_files.clone();
        incomplete_files.push(make_file(
            "unrelated-target.sst",
            0,
            2,
            1,
            Some(b"zz".to_vec()),
            Some(b"zzz".to_vec()),
        ));
        let mut overlapping_upper_files = complete_files.clone();
        overlapping_upper_files.push(make_file(
            "overlapping-upper.sst",
            0,
            0,
            1,
            Some(b"m".to_vec()),
            Some(b"n".to_vec()),
        ));

        // Act
        let complete = compactor
            .pick_compaction(&complete_files, 0)
            .expect("complete planning")
            .expect("complete plan");
        let incomplete = compactor
            .pick_compaction(&incomplete_files, 0)
            .expect("incomplete planning")
            .expect("incomplete plan");
        let overlapping_upper = compactor
            .pick_compaction(&overlapping_upper_files, 0)
            .expect("overlapping upper-level planning")
            .expect("overlapping upper-level plan");

        // Assert
        assert!(complete.point_tombstone_gc_eligible);
        assert!(complete.range_tombstone_gc_eligible);
        assert!(incomplete.point_tombstone_gc_eligible);
        assert!(!incomplete.range_tombstone_gc_eligible);
        assert!(!overlapping_upper.point_tombstone_gc_eligible);
        assert!(!overlapping_upper.range_tombstone_gc_eligible);
    }

    #[test]
    fn should_retain_point_tombstones_when_selected_target_extends_into_deeper_overlap() {
        // Arrange
        let compactor = Compactor::with_config(LeveledCompactionConfig {
            l1_target_size: 1,
            ..LeveledCompactionConfig::default()
        });
        let files = vec![
            make_file(
                "source.sst",
                0,
                1,
                2,
                Some(b"m".to_vec()),
                Some(b"n".to_vec()),
            ),
            make_file(
                "broad-target.sst",
                0,
                2,
                1,
                Some(b"a".to_vec()),
                Some(b"z".to_vec()),
            ),
            make_file(
                "deeper-value.sst",
                0,
                3,
                1,
                Some(b"a".to_vec()),
                Some(b"b".to_vec()),
            ),
        ];

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("plan compaction")
            .expect("eligible inner-level plan");

        // Assert
        assert_eq!(
            plan.input_files,
            vec!["broad-target.sst".to_string(), "source.sst".to_string()]
        );
        assert!(!plan.point_tombstone_gc_eligible);
        assert!(!plan.range_tombstone_gc_eligible);
    }

    #[test]
    fn should_keep_bounded_source_range_independent_of_complete_target_span() {
        // Arrange
        let compactor = Compactor::with_config(LeveledCompactionConfig {
            l1_target_size: 1,
            l0_file_count_threshold: 4,
            max_compaction_input_files: 5,
            ..LeveledCompactionConfig::default()
        });
        let mut files = Vec::new();
        for index in 0..4_u8 {
            files.push(make_file(
                &format!("source-{index}.sst"),
                0,
                1,
                1,
                Some(vec![index]),
                Some(vec![index]),
            ));
            files.push(make_file(
                &format!("target-{index}.sst"),
                0,
                2,
                1,
                Some(vec![index]),
                Some(vec![index]),
            ));
        }

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("bounded planning")
            .expect("decomposed inner-level plan");

        // Assert
        assert_eq!(plan.source_files.len(), 4);
        assert_eq!(plan.target_files.len(), 4);
        assert_eq!(plan.input_files.len(), 8);
    }

    #[test]
    fn should_plan_complete_target_overlap_beyond_source_stream_limit() {
        // Arrange
        let compactor = Compactor::with_config(LeveledCompactionConfig {
            l1_target_size: 1,
            l0_file_count_threshold: 4,
            max_compaction_input_files: 8,
            ..LeveledCompactionConfig::default()
        });
        let mut files = vec![make_file(
            "broad-source.sst",
            0,
            1,
            2,
            Some(b"a".to_vec()),
            Some(b"z".to_vec()),
        )];
        for index in 0..8_u8 {
            files.push(make_file(
                &format!("target-{index}.sst"),
                0,
                2,
                1,
                Some(vec![b'a'.saturating_add(index)]),
                Some(vec![b'a'.saturating_add(index)]),
            ));
        }

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("plan complete overlap")
            .expect("eligible plan");

        // Assert
        assert_eq!(plan.source_files, vec!["broad-source.sst".to_string()]);
        assert_eq!(plan.target_files.len(), 8);
        assert_eq!(plan.input_files.len(), 9);
    }

    #[test]
    fn should_close_target_span_across_equal_adjacent_boundaries() {
        // Arrange
        let compactor = Compactor::with_config(LeveledCompactionConfig {
            l1_target_size: 1,
            ..LeveledCompactionConfig::default()
        });
        let files = vec![
            make_file(
                "source.sst",
                0,
                1,
                2,
                Some(b"b".to_vec()),
                Some(b"c".to_vec()),
            ),
            make_file(
                "target-left.sst",
                0,
                2,
                1,
                Some(b"a".to_vec()),
                Some(b"m".to_vec()),
            ),
            make_file(
                "target-right.sst",
                0,
                2,
                1,
                Some(b"m".to_vec()),
                Some(b"z".to_vec()),
            ),
        ];

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("plan equality closure")
            .expect("eligible plan");

        // Assert
        assert_eq!(
            plan.target_files,
            vec![
                "target-left.sst".to_string(),
                "target-right.sst".to_string(),
            ]
        );
    }

    #[test]
    fn should_plan_ten_thousand_target_files_with_one_source_stream() {
        // Arrange
        let compactor = Compactor::with_config(LeveledCompactionConfig {
            l1_target_size: 1,
            max_compaction_input_files: 1,
            ..LeveledCompactionConfig::default()
        });
        let mut files = vec![make_file(
            "broad-source.sst",
            0,
            1,
            2,
            Some(vec![0; 4]),
            Some(vec![u8::MAX; 4]),
        )];
        for index in 0..10_000_u32 {
            let key = index.to_be_bytes().to_vec();
            files.push(make_file(
                &format!("target-{index:05}.sst"),
                0,
                2,
                0,
                Some(key.clone()),
                Some(key),
            ));
        }

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("plan cardinality-independent overlap")
            .expect("eligible plan");

        // Assert
        assert_eq!(plan.source_files.len(), 1);
        assert_eq!(plan.target_files.len(), 10_000);
        assert_eq!(plan.input_files.len(), 10_001);
    }

    #[test]
    fn should_keep_sampled_l0_heat_order_when_reads_change_before_sorting() {
        // Arrange: the batch must contain the oldest file and one heat winner.
        let compactor = Compactor::with_config(LeveledCompactionConfig {
            l0_file_count_threshold: 2,
            ..LeveledCompactionConfig::default()
        });
        let files: Vec<_> = (1..=5_u64)
            .map(|sequence| {
                let key = vec![u8::try_from(sequence).expect("fixture sequence")];
                let mut file = make_file(
                    &cntryl_midge_core::cloud_layout::file_name(0, 0, sequence),
                    0,
                    0,
                    1,
                    Some(key.clone()),
                    Some(key),
                );
                // Disjoint single-key files; complete bounds let heat order them.
                file.key_bounds_complete = true;
                file
            })
            .collect();
        for _ in 0..10 {
            files[1].record_read();
        }
        let newly_hot_counter = files[2].read_count.clone();
        let (captured_tx, captured_rx) = std::sync::mpsc::channel();
        let (updated_tx, updated_rx) = std::sync::mpsc::channel();
        let wait_bound = std::time::Duration::from_secs(10);

        // Act: a real concurrent reader changes heat after candidate capture.
        let first = std::thread::scope(|scope| {
            let reader = scope.spawn(move || {
                captured_rx
                    .recv_timeout(wait_bound)
                    .expect("planner reached candidate capture");
                newly_hot_counter.fetch_add(1_000, std::sync::atomic::Ordering::Relaxed);
                updated_tx.send(()).expect("planner awaiting updated heat");
            });
            L0_CANDIDATE_CAPTURE_HOOK.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    captured_tx.send(()).expect("reader awaiting capture");
                    updated_rx
                        .recv_timeout(wait_bound)
                        .expect("reader updated heat before sorting");
                }));
            });
            let plan = compactor
                .pick_l0_compaction(&files, 0, false)
                .expect("first compaction planning")
                .expect("L0 threshold should produce a compaction plan");
            reader.join().expect("reader completed its bounded update");
            plan
        });
        let next = compactor
            .pick_l0_compaction(&files, 0, false)
            .expect("next compaction planning")
            .expect("L0 threshold should produce a compaction plan");

        // Assert: this decision keeps captured heat; the next samples it anew.
        assert_eq!(
            first.source_files,
            vec![files[0].name.clone(), files[1].name.clone()]
        );
        assert_eq!(
            next.source_files,
            vec![files[0].name.clone(), files[2].name.clone()]
        );
        assert_eq!(first.target_files, Vec::<String>::new());
        assert_eq!(next.target_files, Vec::<String>::new());
    }

    /// An L0 file with disjoint, increasing sequence ranges per flush; `heat`
    /// read hits make the picker prefer it.
    fn l0_file_with_sequences(
        sequence: u64,
        smallest_key: &[u8],
        largest_key: &[u8],
        heat: u64,
    ) -> FileMeta {
        let mut file = make_file(
            &cntryl_midge_core::cloud_layout::file_name(0, 0, sequence),
            0,
            0,
            1,
            Some(smallest_key.to_vec()),
            Some(largest_key.to_vec()),
        );
        file.sst_seq = sequence;
        file.smallest_seq = Some(sequence * 100);
        file.largest_seq = Some(sequence * 100 + 99);
        file.key_bounds_complete = true;
        for _ in 0..heat {
            file.record_read();
        }
        file
    }

    fn key_ranges_overlap(left: &FileMeta, right: &FileMeta) -> bool {
        if !left.key_bounds_complete || !right.key_bounds_complete {
            return true;
        }
        match (
            &left.smallest_key,
            &left.largest_key,
            &right.smallest_key,
            &right.largest_key,
        ) {
            (Some(ls), Some(ll), Some(rs), Some(rl)) => ls <= rl && rs <= ll,
            _ => true,
        }
    }

    /// Pairs `(remaining, selected)` where an L0 file the plan leaves behind
    /// overlaps a selected L0 file and holds older versions. Compacting the
    /// selected file into L1 would then leave L1 with a newer version than
    /// L0 for the same key, which breaks the "deeper level holds older
    /// versions" rule every level-ordered read depends on (#902).
    fn l0_level_order_violations(
        files: &[FileMeta],
        plan: &CompactionPlan,
    ) -> Vec<(String, String)> {
        let l0: Vec<&FileMeta> = files.iter().filter(|file| file.level == 0).collect();
        let selected: Vec<&FileMeta> = l0
            .iter()
            .copied()
            .filter(|file| plan.source_files.contains(&file.name))
            .collect();
        let mut violations = Vec::new();
        for remaining in l0
            .iter()
            .copied()
            .filter(|file| !plan.source_files.contains(&file.name))
        {
            for chosen in &selected {
                let remaining_is_older = match (remaining.largest_seq, chosen.smallest_seq) {
                    (Some(remaining_last), Some(chosen_first)) => remaining_last < chosen_first,
                    _ => false,
                };
                if remaining_is_older && key_ranges_overlap(remaining, chosen) {
                    violations.push((remaining.name.clone(), chosen.name.clone()));
                }
            }
        }
        violations
    }

    #[test]
    fn should_keep_remaining_l0_versions_newer_than_compacted_ones_given_hot_newer_files_when_planning(
    ) {
        // Arrange: six overlapping L0 files flushed in order; the three newest
        // are hot, the two just after the oldest are cold.
        let compactor = Compactor::new();
        let files: Vec<FileMeta> = (1..=6_u64)
            .map(|sequence| {
                let heat = if sequence >= 4 { 10 } else { 0 };
                l0_file_with_sequences(sequence, b"a", b"z", heat)
            })
            .collect();

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("compaction planning")
            .expect("L0 threshold should produce a compaction plan");

        // Assert: no file left in L0 is older than a file moving to L1 over
        // the same keys.
        let violations = l0_level_order_violations(&files, &plan);
        assert!(
            violations.is_empty(),
            "plan {:?} leaves older L0 versions behind newer L1 ones: {violations:?}",
            plan.source_files
        );
    }

    #[test]
    fn should_block_newer_files_given_older_l0_file_with_incomplete_bounds_when_planning() {
        // Arrange: the middle file is a legacy entry whose bounds omit its
        // range tombstones, so it may cover any key; the newest file is hot
        // and disjoint from every recorded range.
        let compactor = Compactor::with_config(LeveledCompactionConfig {
            l0_file_count_threshold: 2,
            ..LeveledCompactionConfig::default()
        });
        let mut legacy = l0_file_with_sequences(2, b"d", b"f", 0);
        legacy.key_bounds_complete = false;
        let files = vec![
            l0_file_with_sequences(1, b"a", b"c", 0),
            legacy,
            l0_file_with_sequences(3, b"m", b"z", 10),
            l0_file_with_sequences(4, b"m", b"z", 10),
        ];

        // Act
        let plan = compactor
            .pick_l0_compaction(&files, 0, false)
            .expect("compaction planning")
            .expect("L0 threshold should produce a compaction plan");

        // Assert: the hot files stay behind the legacy file that may cover
        // their keys; the batch is the two oldest.
        let mut selected = plan.source_files.clone();
        selected.sort();
        let mut expected = vec![files[0].name.clone(), files[1].name.clone()];
        expected.sort();
        assert_eq!(selected, expected);
        assert_eq!(l0_level_order_violations(&files, &plan), Vec::new());
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(256))]
        #[test]
        fn should_never_leave_older_overlapping_l0_files_behind_given_random_layouts_when_planning(
            specs in proptest::collection::vec((0_u8..8, 0_u8..8, 0_u64..20), 2..10),
        ) {
            // Arrange: files flushed in order with random key ranges and heat.
            let files: Vec<FileMeta> = specs
                .iter()
                .enumerate()
                .map(|(index, (low, high, heat))| {
                    let (small, large) = if low <= high { (*low, *high) } else { (*high, *low) };
                    l0_file_with_sequences(
                        u64::try_from(index + 1).expect("index fits"),
                        &[b'a' + small],
                        &[b'a' + large],
                        *heat,
                    )
                })
                .collect();
            let compactor = Compactor::new();

            // Act
            let plan = compactor.pick_l0_compaction(&files, 0, false).expect("planning");

            // Assert
            if let Some(plan) = plan {
                let violations = l0_level_order_violations(&files, &plan);
                proptest::prop_assert!(
                    violations.is_empty(),
                    "plan {:?} leaves older L0 versions behind newer L1 ones: {violations:?}",
                    plan.source_files
                );
            }
        }
    }

    #[test]
    fn should_eventually_include_oldest_cold_l0_file_when_read_heat_is_skewed() {
        // Arrange
        let compactor = Compactor::new();
        let mut files = Vec::new();
        for sequence in 1..=6_u64 {
            let name = cntryl_midge_core::cloud_layout::file_name(0, 0, sequence);
            let file = make_file(
                &name,
                0,
                0,
                1,
                Some(vec![u8::try_from(sequence).expect("fixture sequence")]),
                Some(vec![u8::try_from(sequence).expect("fixture sequence")]),
            );
            if sequence > 1 {
                for _ in 0..sequence {
                    file.record_read();
                }
            }
            files.push(file);
        }
        let oldest_cold = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("compaction planning")
            .expect("L0 threshold should produce a compaction plan");

        // Assert
        assert!(
            plan.input_files.contains(&oldest_cold),
            "every L0 batch must make progress on the oldest cold file"
        );
    }

    #[test]
    fn should_scale_l0_batch_size_with_configured_file_count_threshold() {
        // Arrange
        let configured_threshold = 6;
        let compactor = Compactor::with_config(LeveledCompactionConfig {
            l0_file_count_threshold: configured_threshold,
            ..LeveledCompactionConfig::default()
        });
        let files: Vec<_> = (1..=8_u64)
            .map(|sequence| {
                make_file(
                    &cntryl_midge_core::cloud_layout::file_name(0, 0, sequence),
                    0,
                    0,
                    1,
                    Some(vec![u8::try_from(sequence).expect("fixture sequence")]),
                    Some(vec![u8::try_from(sequence).expect("fixture sequence")]),
                )
            })
            .collect();

        // Act
        let plan = compactor
            .pick_compaction(&files, 0)
            .expect("compaction planning")
            .expect("L0 threshold should produce a compaction plan");

        // Assert
        assert_eq!(plan.input_files.len(), configured_threshold);
    }
}
