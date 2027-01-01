//! Immutable SST candidate index shared by read snapshots.

use cntryl_midge_durability::metadata::{FileMeta, Manifest};
use std::collections::{BTreeMap, HashMap, HashSet};
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[derive(Debug)]
struct LevelReadView {
    ordered: Vec<Arc<FileMeta>>,
    fallback: Vec<Arc<FileMeta>>,
}

/// Candidate files for one non-zero level.
pub(crate) struct LevelRangeCandidates {
    /// Complete-bound, non-overlapping files in key order.
    pub(crate) ordered: Vec<Arc<FileMeta>>,
    /// Files whose bounds cannot safely participate in the ordered index.
    pub(crate) fallback: Vec<Arc<FileMeta>>,
}

/// SST candidates intersecting one range query.
pub(crate) struct RangeCandidates {
    /// Contiguous recency groups, ordered by key within each strictly disjoint
    /// run. Unknown bounds remain singleton runs in their original position.
    pub(crate) l0: Vec<Vec<Arc<FileMeta>>>,
    /// At most one ordered cursor is needed for each non-zero level.
    pub(crate) levels: Vec<LevelRangeCandidates>,
}

#[cfg(test)]
impl RangeCandidates {
    /// Maximum number of SST-backed cursors retained by `SnapshotScan` for
    /// this candidate set. Fallback files are materialized one at a time and
    /// therefore do not add a cursor per file.
    pub(crate) fn active_sst_cursor_count(&self) -> usize {
        self.l0.len().saturating_add(self.levels.len())
    }
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ReadViewWork {
    pub(crate) metadata_comparisons: usize,
    pub(crate) candidate_readers_opened: usize,
}

/// Candidates a point read holds without allocating: overlapping L0 files
/// plus the few adjacent files of each deeper level.
const INLINE_CANDIDATES: usize = 16;

/// The files one point read may have to open, borrowed from the view.
pub(crate) enum PointCandidates<'a> {
    Empty,
    /// Slots at `len` and beyond are unused copies of the first file.
    Inline {
        files: [&'a FileMeta; INLINE_CANDIDATES],
        len: usize,
    },
    Heap(Vec<&'a FileMeta>),
}

impl<'a> PointCandidates<'a> {
    fn push(&mut self, file: &'a FileMeta) {
        match self {
            Self::Empty => {
                *self = Self::Inline {
                    files: [file; INLINE_CANDIDATES],
                    len: 1,
                };
            }
            Self::Inline { files, len } if *len < INLINE_CANDIDATES => {
                files[*len] = file;
                *len += 1;
            }
            Self::Inline { files, .. } => {
                let mut heap = Vec::with_capacity(INLINE_CANDIDATES * 2);
                heap.extend_from_slice(files);
                heap.push(file);
                *self = Self::Heap(heap);
            }
            Self::Heap(files) => files.push(file),
        }
    }
}

impl<'a> std::ops::Deref for PointCandidates<'a> {
    type Target = [&'a FileMeta];

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Empty => &[],
            Self::Inline { files, len } => &files[..*len],
            Self::Heap(files) => files,
        }
    }
}

impl std::ops::DerefMut for PointCandidates<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Self::Empty => &mut [],
            Self::Inline { files, len } => &mut files[..*len],
            Self::Heap(files) => files,
        }
    }
}

/// Immutable per-column-family SST catalog optimized for read selection.
///
/// L0 is kept in newest-first order. Complete-bound files in L1+ are kept in
/// key order and searched with partition points. Legacy files remain in a
/// conservative fallback bucket until maintenance verifies their real SST
/// bounds. If complete files reveal a true leveled overlap, the whole level is
/// quarantined into that same fallback rather than relying on a false index.
#[derive(Debug)]
pub(crate) struct SstReadView {
    /// The immutable reader handles and candidate index always move together.
    pub(super) selected: Option<Box<super::read_snapshot::SelectedTables>>,
    l0: Vec<Arc<FileMeta>>,
    l0_runs: Vec<Vec<Arc<FileMeta>>>,
    levels: BTreeMap<u32, LevelReadView>,
    pinned_sst_names: Arc<HashSet<String>>,
    #[cfg(test)]
    metadata_comparisons: AtomicUsize,
    #[cfg(test)]
    candidate_readers_opened: AtomicUsize,
}

impl SstReadView {
    pub(crate) fn new(
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        files: impl IntoIterator<Item = FileMeta>,
    ) -> Self {
        Self::from_shared(
            files
                .into_iter()
                .filter(|file| file.cf_id == cf_id)
                .map(Arc::new),
        )
    }

    pub(super) fn from_shared(files: impl IntoIterator<Item = Arc<FileMeta>>) -> Self {
        let mut l0 = Vec::new();
        let mut level_files = BTreeMap::<u32, Vec<Arc<FileMeta>>>::new();
        let mut pinned_sst_names = HashSet::new();

        for file in files {
            pinned_sst_names.insert(file.name.clone());
            if file.level == 0 {
                l0.push(file);
            } else {
                level_files.entry(file.level).or_default().push(file);
            }
        }

        l0.sort_by(|left, right| {
            right
                .sst_seq
                .cmp(&left.sst_seq)
                .then_with(|| right.largest_seq.cmp(&left.largest_seq))
                .then_with(|| right.name.cmp(&left.name))
        });

        let levels = level_files
            .into_iter()
            .map(|(level, files)| (level, Self::build_level(level, files)))
            .collect();
        let l0_runs = Self::build_l0_runs(&l0);

        Self {
            selected: None,
            l0,
            l0_runs,
            levels,
            pinned_sst_names: Arc::new(pinned_sst_names),
            #[cfg(test)]
            metadata_comparisons: AtomicUsize::new(0),
            #[cfg(test)]
            candidate_readers_opened: AtomicUsize::new(0),
        }
    }

    /// Every SST of the family, in no particular order.
    pub(crate) fn files(&self) -> impl Iterator<Item = &FileMeta> {
        self.levels
            .values()
            .flat_map(|level| level.ordered.iter().chain(&level.fallback))
            .chain(&self.l0)
            .map(AsRef::as_ref)
    }

    #[cfg(test)]
    fn record_metadata_comparison(&self) {
        self.metadata_comparisons.fetch_add(1, Ordering::Relaxed);
    }

    fn build_level(level: u32, files: Vec<Arc<FileMeta>>) -> LevelReadView {
        let (mut ordered, mut fallback): (Vec<_>, Vec<_>) = files.into_iter().partition(|file| {
            file.key_bounds_complete
                && file
                    .smallest_key
                    .as_ref()
                    .zip(file.largest_key.as_ref())
                    .is_some_and(|(smallest, largest)| smallest <= largest)
        });
        ordered.sort_by(|left, right| {
            left.smallest_key
                .cmp(&right.smallest_key)
                .then_with(|| left.largest_key.cmp(&right.largest_key))
                .then_with(|| left.name.cmp(&right.name))
        });

        let complete: Vec<_> = ordered.iter().map(AsRef::as_ref).collect();
        let quarantined = !crate::compaction::layout::repair_components(&complete).is_empty();
        if quarantined {
            tracing::error!(
                level,
                file_count = ordered.len(),
                "quarantining complete-bound SST level with overlapping key coverage"
            );
            fallback.append(&mut ordered);
            fallback.sort_by(|left, right| left.name.cmp(&right.name));
        }

        LevelReadView { ordered, fallback }
    }

    fn build_l0_runs(files: &[Arc<FileMeta>]) -> Vec<Vec<Arc<FileMeta>>> {
        use std::ops::Bound::{Included, Unbounded};

        let mut runs = Vec::new();
        let mut ordered = BTreeMap::<&[u8], Arc<FileMeta>>::new();
        for file in files {
            let bounds = file
                .smallest_key
                .as_deref()
                .zip(file.largest_key.as_deref())
                .filter(|(smallest, largest)| file.key_bounds_complete && smallest <= largest);
            let Some((smallest, largest)) = bounds else {
                if !ordered.is_empty() {
                    runs.push(std::mem::take(&mut ordered).into_values().collect());
                }
                runs.push(vec![Arc::clone(file)]);
                continue;
            };
            let overlaps = ordered
                .range::<[u8], _>((Unbounded, Included(smallest)))
                .next_back()
                .is_some_and(|(_, previous)| {
                    previous.largest_key.as_deref().expect("complete L0 bound") >= smallest
                })
                || ordered
                    .range::<[u8], _>((Included(smallest), Unbounded))
                    .next()
                    .is_some_and(|(next_start, _)| *next_start <= largest);
            // Only contiguous recency groups may be reordered. An overlapping
            // or equal endpoint closes the run, preserving source precedence
            // for equal-sequence values in both scan directions.
            if overlaps {
                runs.push(std::mem::take(&mut ordered).into_values().collect());
            }
            ordered.insert(smallest, Arc::clone(file));
        }
        if !ordered.is_empty() {
            runs.push(ordered.into_values().collect());
        }
        runs
    }

    pub(crate) fn point_candidates<'a>(&'a self, key: &'a [u8]) -> PointCandidates<'a> {
        let mut candidates = PointCandidates::Empty;
        for file in self.point_candidate_refs(key) {
            candidates.push(file);
        }
        #[cfg(test)]
        self.candidate_readers_opened
            .fetch_add(candidates.len(), Ordering::Relaxed);
        candidates
    }

    pub(super) fn point_candidate_refs<'a>(
        &'a self,
        key: &'a [u8],
    ) -> impl Iterator<Item = &'a Arc<FileMeta>> + 'a {
        let l0 = self.l0.iter().filter(move |file| {
            if !file.key_bounds_complete {
                return true;
            }
            let Some((smallest, largest)) = file
                .smallest_key
                .as_deref()
                .zip(file.largest_key.as_deref())
            else {
                return true;
            };
            #[cfg(test)]
            self.record_metadata_comparison();
            if smallest > largest {
                return true;
            }
            #[cfg(test)]
            self.record_metadata_comparison();
            if key < smallest {
                return false;
            }
            #[cfg(test)]
            self.record_metadata_comparison();
            key <= largest
        });
        l0.chain(self.levels.values().flat_map(move |level| {
            let first = level.ordered.partition_point(|file| {
                #[cfg(test)]
                self.record_metadata_comparison();
                file.largest_key.as_deref().expect("indexed largest bound") < key
            });
            level.ordered[first..]
                .iter()
                .take_while(move |file| {
                    #[cfg(test)]
                    self.record_metadata_comparison();
                    file.smallest_key
                        .as_deref()
                        .expect("indexed smallest bound")
                        <= key
                })
                .filter(move |file| {
                    #[cfg(test)]
                    self.record_metadata_comparison();
                    file.largest_key.as_deref().expect("indexed largest bound") >= key
                })
                .chain(&level.fallback)
        }))
    }

    pub(crate) fn range_candidates(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> RangeCandidates {
        let ordered_range = |files: &[Arc<FileMeta>]| {
            let first = start.map_or(0, |start_key| {
                files.partition_point(|file| {
                    #[cfg(test)]
                    self.record_metadata_comparison();
                    file.largest_key.as_deref().expect("indexed largest bound") < start_key
                })
            });
            let last = end.map_or(files.len(), |end_key| {
                files.partition_point(|file| {
                    #[cfg(test)]
                    self.record_metadata_comparison();
                    file.smallest_key
                        .as_deref()
                        .expect("indexed smallest bound")
                        < end_key
                })
            });
            if first < last {
                files[first..last].to_vec()
            } else {
                Vec::new()
            }
        };
        let l0 = self
            .l0_runs
            .iter()
            .map(|run| {
                let uncertain = run.len() == 1
                    && run.first().is_some_and(|file| {
                        if !file.key_bounds_complete {
                            return true;
                        }
                        let Some((smallest, largest)) = file
                            .smallest_key
                            .as_deref()
                            .zip(file.largest_key.as_deref())
                        else {
                            return true;
                        };
                        #[cfg(test)]
                        self.record_metadata_comparison();
                        smallest > largest
                    });
                if uncertain {
                    run.clone()
                } else {
                    ordered_range(run)
                }
            })
            .filter(|run| !run.is_empty())
            .collect();
        let levels = self
            .levels
            .values()
            .map(|level| LevelRangeCandidates {
                ordered: ordered_range(&level.ordered),
                fallback: level.fallback.clone(),
            })
            .filter(|level| !level.ordered.is_empty() || !level.fallback.is_empty())
            .collect();

        RangeCandidates { l0, levels }
    }

    /// The installed table `name` with the handle that serves it.
    pub(crate) fn selected_table(&self, name: &str) -> Option<super::read_snapshot::SelectedTable> {
        self.selected.as_ref()?.table(name)
    }

    pub(crate) fn pinned_sst_names(&self) -> Arc<HashSet<String>> {
        Arc::clone(&self.pinned_sst_names)
    }

    pub(crate) fn file_count(&self) -> usize {
        self.pinned_sst_names.len()
    }

    #[cfg(test)]
    pub(crate) fn reset_test_work(&self) {
        self.metadata_comparisons.store(0, Ordering::Relaxed);
        self.candidate_readers_opened.store(0, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn test_work(&self) -> ReadViewWork {
        ReadViewWork {
            metadata_comparisons: self.metadata_comparisons.load(Ordering::Relaxed),
            candidate_readers_opened: self.candidate_readers_opened.load(Ordering::Relaxed),
        }
    }

    #[cfg(test)]
    pub(crate) fn is_level_quarantined(&self, level: u32) -> bool {
        self.levels.get(&level).is_some_and(|view| {
            view.ordered.is_empty()
                && !view.fallback.is_empty()
                && view.fallback.iter().all(|file| file.key_bounds_complete)
        })
    }
}

/// Event-loop-owned cache. It rebuilds once after a manifest edit and lets all
/// later snapshot publications clone only one `Arc` per column family.
pub(crate) struct SstReadViewCache {
    dirty: bool,
    views: HashMap<cntryl_midge_core::types::ColumnFamilyId, Arc<SstReadView>>,
    files: HashMap<cntryl_midge_core::types::ColumnFamilyId, Vec<Arc<FileMeta>>>,
    #[cfg(test)]
    file_meta_clones: usize,
}

impl Default for SstReadViewCache {
    fn default() -> Self {
        Self::new()
    }
}

impl SstReadViewCache {
    pub(crate) fn new() -> Self {
        Self {
            dirty: true,
            views: HashMap::new(),
            files: HashMap::new(),
            #[cfg(test)]
            file_meta_clones: 0,
        }
    }

    pub(crate) fn invalidate(&mut self) {
        self.dirty = true;
    }

    fn refresh_if_dirty(&mut self, manifest: &Manifest) {
        if self.dirty {
            let mut grouped = HashMap::<u32, Vec<Arc<FileMeta>>>::new();
            for file in &manifest.files {
                #[cfg(test)]
                {
                    self.file_meta_clones = self.file_meta_clones.saturating_add(1);
                }
                grouped
                    .entry(file.cf_id)
                    .or_default()
                    .push(Arc::new(file.clone()));
            }
            // A manifest edit in one family must not invalidate every other
            // family's source Arc, including families with no SSTs yet.
            for &id in self.views.keys() {
                grouped.entry(id).or_default();
            }
            for (&id, files) in &grouped {
                let unchanged = self.files.get(&id).is_some_and(|previous| {
                    previous.len() == files.len()
                        && previous.iter().zip(files).all(|(left, right)| {
                            left.same_identity(right)
                                && left.sst_seq == right.sst_seq
                                && left.sublevel == right.sublevel
                        })
                });
                if !unchanged {
                    self.views.insert(
                        id,
                        Arc::new(SstReadView::from_shared(files.iter().cloned())),
                    );
                }
            }
            self.files = grouped;
            self.dirty = false;
        }
    }

    pub(crate) fn view_for(
        &mut self,
        manifest: &Manifest,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> Arc<SstReadView> {
        self.refresh_if_dirty(manifest);

        self.views
            .entry(cf_id)
            .or_insert_with(|| {
                self.files.entry(cf_id).or_default();
                Arc::new(SstReadView::new(cf_id, Vec::new()))
            })
            .clone()
    }

    #[cfg(test)]
    pub(crate) fn reset_file_meta_clone_count(&mut self) {
        self.file_meta_clones = 0;
    }

    #[cfg(test)]
    pub(crate) fn file_meta_clone_count(&self) -> usize {
        self.file_meta_clones
    }
}

#[cfg(test)]
mod l0_bounds_tests;

#[cfg(test)]
mod tests {
    use super::*;

    const SYNTHETIC_LOWER_LEVELS: usize = 3;

    fn complete_file(level: u32, index: usize) -> FileMeta {
        let start = u64::try_from(index).expect("test index").to_be_bytes();
        let end = u64::try_from(index + 1).expect("test index").to_be_bytes();
        FileMeta {
            name: format!("{level}-{index}.sst"),
            level,
            cf_id: 7,
            sst_seq: u64::try_from(index).expect("test sequence"),
            smallest_key: Some(start.to_vec()),
            largest_key: Some(end.to_vec()),
            key_bounds_complete: true,
            ..Default::default()
        }
    }

    fn synthetic_manifest(interval_count: usize, hard_l0_ceiling: usize) -> Manifest {
        let mut manifest = Manifest::default();
        manifest.files.extend((0..interval_count).map(|index| {
            let level = u32::try_from(index % SYNTHETIC_LOWER_LEVELS + 1).expect("synthetic level");
            complete_file(level, index / SYNTHETIC_LOWER_LEVELS)
        }));
        manifest
            .files
            .extend((0..hard_l0_ceiling).map(|index| complete_file(0, index)));
        manifest
    }

    fn ceil_log2(value: usize) -> usize {
        if value <= 1 {
            0
        } else {
            usize::try_from((value - 1).bit_width()).expect("log2 fits usize")
        }
    }

    #[test]
    fn should_select_at_most_two_adjacent_files_per_lower_level_for_point_read() {
        // Arrange
        let files = (0..100_000)
            .map(|index| complete_file(1, index))
            .collect::<Vec<_>>();
        let view = SstReadView::new(7, files);
        let key = 50_000_u64.to_be_bytes();

        // Act
        let candidates = view.point_candidates(&key);

        // Assert
        assert_eq!(candidates.len(), 2);
        assert_eq!(candidates[0].name, "1-49999.sst");
        assert_eq!(candidates[1].name, "1-50000.sst");
    }

    #[test]
    fn should_keep_legacy_file_in_conservative_fallback_bucket() {
        // Arrange
        let mut legacy = complete_file(2, 9);
        legacy.key_bounds_complete = false;
        legacy.smallest_key = Some(b"narrow".to_vec());
        legacy.largest_key = Some(b"narrow".to_vec());
        let view = SstReadView::new(7, [legacy]);

        // Act
        let candidates = view.point_candidates(b"outside-advisory-bounds");

        // Assert
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].name, "2-9.sst");
    }

    #[test]
    fn should_quarantine_lower_level_when_complete_bounds_truly_overlap() {
        // Arrange
        let mut first = complete_file(1, 1);
        first.smallest_key = Some(b"a".to_vec());
        first.largest_key = Some(b"z".to_vec());
        let mut second = complete_file(1, 2);
        second.smallest_key = Some(b"m".to_vec());
        second.largest_key = Some(b"zz".to_vec());

        // Act
        let view = SstReadView::new(7, [first, second]);

        // Assert
        assert!(view.is_level_quarantined(1));
        assert_eq!(view.point_candidates(b"0").len(), 2);
    }

    #[test]
    fn should_refresh_view_when_invalidated_manifest_membership_changes() {
        // Arrange
        let mut manifest = Manifest::default();
        manifest.files.push(complete_file(1, 1));
        let mut cache = SstReadViewCache::new();

        // Act
        let first = cache.view_for(&manifest, 7);
        let second = cache.view_for(&manifest, 7);
        cache.invalidate();
        let unchanged = cache.view_for(&manifest, 7);
        manifest.files.push(complete_file(1, 2));
        cache.invalidate();
        let third = cache.view_for(&manifest, 7);

        // Assert
        assert!(Arc::ptr_eq(&first, &second));
        assert!(Arc::ptr_eq(&second, &unchanged));
        assert!(!Arc::ptr_eq(&second, &third));
        assert_eq!(second.file_count(), 1);
        assert_eq!(third.file_count(), 2);
    }

    #[test]
    fn should_prove_read_work_bounds_across_synthetic_manifest_cardinalities() {
        let hard_l0_ceiling =
            crate::runtime::RuntimeState::new("/tmp/midge-read-view-proof".into(), true)
                .l0_hard_ceiling();
        for interval_count in [1, 1_000, 100_000, 1_000_000] {
            // Arrange
            let manifest = synthetic_manifest(interval_count, hard_l0_ceiling);
            let mut cache = SstReadViewCache::new();
            let published_view = cache.view_for(&manifest, 7);
            assert_eq!(
                cache.file_meta_clone_count(),
                interval_count + hard_l0_ceiling
            );
            cache.reset_file_meta_clone_count();
            let query_index = interval_count
                .checked_div(SYNTHETIC_LOWER_LEVELS)
                .unwrap_or(0)
                .saturating_sub(1)
                / 2;
            let query_key = u64::try_from(query_index)
                .expect("synthetic query index")
                .to_be_bytes();

            // Act
            let first_snapshot_view = cache.view_for(&manifest, 7);
            let second_snapshot_view = cache.view_for(&manifest, 7);
            first_snapshot_view.reset_test_work();
            let point_candidates = first_snapshot_view.point_candidates(&query_key);
            let point_work = first_snapshot_view.test_work();
            first_snapshot_view.reset_test_work();
            let range_candidates = first_snapshot_view.range_candidates(None, None);
            first_snapshot_view.reset_test_work();
            let range_end = u64::try_from(query_index + 1)
                .expect("range end")
                .to_be_bytes();
            let _bounded_range =
                first_snapshot_view.range_candidates(Some(&query_key), Some(&range_end));
            let range_work = first_snapshot_view.test_work();

            // Assert
            assert!(Arc::ptr_eq(&published_view, &first_snapshot_view));
            assert!(Arc::ptr_eq(&first_snapshot_view, &second_snapshot_view));
            assert_eq!(
                cache.file_meta_clone_count(),
                0,
                "snapshot capture cloned FileMeta at {interval_count} intervals"
            );
            assert_eq!(
                first_snapshot_view.file_count(),
                interval_count + hard_l0_ceiling
            );
            let configured_levels = SYNTHETIC_LOWER_LEVELS + 1;
            let point_reader_bound = hard_l0_ceiling + 2 * configured_levels.saturating_sub(1);
            assert_eq!(point_work.candidate_readers_opened, point_candidates.len());
            assert!(
                point_work.candidate_readers_opened <= point_reader_bound,
                "point read selected {} readers above bound {point_reader_bound} at {interval_count} intervals",
                point_work.candidate_readers_opened
            );
            let largest_level = interval_count.div_ceil(SYNTHETIC_LOWER_LEVELS);
            let populated_levels = interval_count.min(SYNTHETIC_LOWER_LEVELS);
            // Each complete L0 interval needs at most three comparisons:
            // validate its ordering, then check both inclusive endpoints.
            let comparison_bound = 3 * hard_l0_ceiling
                + populated_levels * (ceil_log2(largest_level).saturating_add(6));
            assert!(
                point_work.metadata_comparisons <= comparison_bound,
                "point read used {} comparisons above logarithmic bound {comparison_bound} at {interval_count} intervals",
                point_work.metadata_comparisons
            );
            let range_cursor_bound = hard_l0_ceiling + configured_levels.saturating_sub(1);
            let range_comparison_bound =
                3 * hard_l0_ceiling + 2 * populated_levels * (ceil_log2(largest_level) + 1);
            assert!(
                range_work.metadata_comparisons <= range_comparison_bound,
                "range used {} comparisons above bound {range_comparison_bound}",
                range_work.metadata_comparisons
            );
            assert!(
                range_candidates.active_sst_cursor_count() <= range_cursor_bound,
                "range retained {} SST cursors above bound {range_cursor_bound} at {interval_count} intervals",
                range_candidates.active_sst_cursor_count()
            );
        }
    }
}
