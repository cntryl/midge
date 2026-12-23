use super::{ensure_compaction_not_aborted, CompactionVersion};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
#[cfg(test)]
use cntryl_midge_core::types::KeyState;
use cntryl_midge_core::types::{EntryType, RangeTombstone};
use cntryl_midge_table::sst::traits::{RawSstVersionCursor, SstFactory};
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::path::Path;

#[cfg(test)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SstCompactionInput {
    pub versions: Vec<CompactionVersion>,
    pub range_tombstones: Vec<RangeTombstone>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct TombstoneGcPolicy {
    pub(crate) snapshot_horizon: Option<u64>,
    pub(crate) point_eligible: bool,
    pub(crate) range_eligible: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CompactionEvent {
    /// A legal partition boundary with no logical mutation.
    Boundary(Vec<u8>),
    RangeEnd(RangeTombstone),
    RangeStart(RangeTombstone),
    Version(CompactionVersion),
}

impl CompactionEvent {
    pub(super) fn key(&self) -> &[u8] {
        match self {
            Self::Boundary(key) => key,
            Self::RangeEnd(tombstone) => &tombstone.end,
            Self::RangeStart(tombstone) => &tombstone.start,
            Self::Version(version) => &version.key,
        }
    }

    fn sequence(&self) -> u64 {
        match self {
            Self::Boundary(_) => 0,
            Self::RangeEnd(tombstone) | Self::RangeStart(tombstone) => tombstone.seq,
            Self::Version(version) => version.seq,
        }
    }

    fn kind_rank(&self) -> u8 {
        match self {
            Self::Boundary(_) => 3,
            Self::RangeEnd(_) => 0,
            Self::RangeStart(_) => 1,
            Self::Version(_) => 2,
        }
    }

    pub(super) fn retained_bytes(&self) -> usize {
        match self {
            Self::Boundary(key) => std::mem::size_of::<Self>().saturating_add(key.capacity()),
            Self::RangeEnd(tombstone) | Self::RangeStart(tombstone) => std::mem::size_of::<Self>()
                .saturating_add(tombstone.start.capacity())
                .saturating_add(tombstone.end.capacity()),
            Self::Version(version) => std::mem::size_of::<Self>()
                .saturating_add(version.key.capacity())
                .saturating_add(version.value.as_ref().map_or(0, Vec::capacity)),
        }
    }
}

pub(super) type CompactionEventCursor<'a> =
    Box<dyn Iterator<Item = MidgeResult<CompactionEvent>> + 'a>;

/// One sorted input and its current merge head.
struct EventMergeInput<'a> {
    cursor: CompactionEventCursor<'a>,
}

pub(super) struct BudgetedEvent {
    pub(super) event: CompactionEvent,
    _reservation: cntryl_midge_core::common::resource_budget::ResourceReservation,
}

impl BudgetedEvent {
    fn new(
        event: CompactionEvent,
        budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
    ) -> MidgeResult<Self> {
        // The filesystem cursor keeps a yielded-version reservation until its
        // next advance. This deliberately overlaps the merge reservation: the
        // merge head outlives that advance. The conservative handoff prevents
        // either allocation from ever
        // becoming unaccounted while input advancement can allocate again.
        let reservation = budget.reserve(event.retained_bytes(), "merge head")?;
        Ok(Self {
            event,
            _reservation: reservation,
        })
    }
}

/// Heap item that orders compaction versions by key ascending and sequence
/// descending. `BinaryHeap` is a max heap, so the key ordering is inverted.
struct VersionHeapItem {
    retained: BudgetedEvent,
    input_idx: usize,
}

impl PartialEq for VersionHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.retained.event.key() == other.retained.event.key()
            && self.retained.event.sequence() == other.retained.event.sequence()
            && self.retained.event.kind_rank() == other.retained.event.kind_rank()
            && self.input_idx == other.input_idx
    }
}

impl Eq for VersionHeapItem {}

impl PartialOrd for VersionHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for VersionHeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        let event = &self.retained.event;
        let other_event = &other.retained.event;
        match event.key().cmp(other_event.key()) {
            Ordering::Less => Ordering::Greater,
            Ordering::Greater => Ordering::Less,
            Ordering::Equal => match other_event.kind_rank().cmp(&event.kind_rank()) {
                Ordering::Equal => match event.sequence().cmp(&other_event.sequence()) {
                    Ordering::Less => Ordering::Less,
                    Ordering::Greater => Ordering::Greater,
                    Ordering::Equal => self.input_idx.cmp(&other.input_idx).reverse(),
                },
                ordering => ordering,
            },
        }
    }
}

/// K-way merge over the per-SST version vectors. It emits one input head at a
/// time, so deduplication and SST writing never need an additional global
/// version vector or key map.
pub(super) struct EventMergeIterator<'a> {
    inputs: Vec<EventMergeInput<'a>>,
    heap: BinaryHeap<VersionHeapItem>,
    budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
    _container_reservation: cntryl_midge_core::common::resource_budget::ResourceReservation,
    abort_check: Option<&'a dyn Fn() -> bool>,
}

impl<'a> EventMergeIterator<'a> {
    pub(super) fn new(
        mut cursors: Vec<CompactionEventCursor<'a>>,
        budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
        abort_check: Option<&'a dyn Fn() -> bool>,
    ) -> MidgeResult<Self> {
        let container_bytes = cursors.len().saturating_mul(
            std::mem::size_of::<EventMergeInput<'a>>()
                .saturating_add(std::mem::size_of::<VersionHeapItem>()),
        );
        let container_reservation =
            budget.reserve(container_bytes, "merge cursor and heap containers")?;
        let mut inputs = Vec::with_capacity(cursors.len());
        let mut heap = BinaryHeap::new();

        for (input_idx, mut cursor) in cursors.drain(..).enumerate() {
            ensure_compaction_not_aborted(abort_check)?;
            let current = cursor
                .next()
                .transpose()?
                .map(|event| BudgetedEvent::new(event, &budget))
                .transpose()?;
            if let Some(retained) = current {
                heap.push(VersionHeapItem {
                    retained,
                    input_idx,
                });
            }
            inputs.push(EventMergeInput { cursor });
        }

        Ok(Self {
            inputs,
            heap,
            budget,
            _container_reservation: container_reservation,
            abort_check,
        })
    }

    pub(super) fn next_event(&mut self) -> MidgeResult<Option<BudgetedEvent>> {
        let Some(mut head) = self.heap.peek_mut() else {
            return Ok(None);
        };
        let input = self.inputs.get_mut(head.input_idx).ok_or_else(|| {
            cntryl_midge_core::common::MidgeError::Internal(
                "compaction merge input is missing".to_string(),
            )
        })?;
        ensure_compaction_not_aborted(self.abort_check)?;
        let current = if let Some(next) = input.cursor.next().transpose()? {
            let next = BudgetedEvent::new(next, &self.budget)?;
            // Dropping PeekMut repairs the heap once after replacement. The
            // key used for comparisons lives in the retained event itself.
            std::mem::replace(&mut head.retained, next)
        } else {
            std::collections::binary_heap::PeekMut::pop(head).retained
        };

        // Carry the heap reservation into the caller's key group.
        Ok(Some(current))
    }

    pub(super) fn peek_event(&self) -> Option<&CompactionEvent> {
        self.heap.peek().map(|head| &head.retained.event)
    }
}

#[cfg(test)]
pub(super) fn collect_reader_input(
    reader: &dyn cntryl_midge_table::sst::traits::SstReaderExt,
) -> MidgeResult<SstCompactionInput> {
    let versions = reader
        .scan_range_raw_state(None, None)?
        .into_iter()
        .filter_map(|(key, state)| match state {
            KeyState::Absent => None,
            KeyState::Tombstone(seq) => Some(CompactionVersion {
                key: key.to_vec(),
                seq,
                is_tombstone: true,
                value: None,
                expiration: None,
            }),
            KeyState::Value(value, seq, expiration, _op_type) => Some(CompactionVersion {
                key: key.to_vec(),
                seq,
                is_tombstone: false,
                value: Some(value.to_vec()),
                expiration,
            }),
        })
        .collect();

    Ok(SstCompactionInput {
        versions,
        range_tombstones: reader.range_tombstones(),
    })
}

/// One end of a range tombstone, named by its position in the file.
#[derive(Clone, Copy)]
struct RangeBound {
    tombstone: u32,
    is_start: bool,
}

/// The start and end events of one file's range tombstones in merge order.
///
/// Only positions are sorted. A tombstone is copied when its event becomes the
/// merge head, which charges that copy, so a file with many range deletes does
/// not need several times their size while it is merged.
struct RangeEvents {
    tombstones: Vec<RangeTombstone>,
    bounds: std::iter::Peekable<std::vec::IntoIter<RangeBound>>,
    _reservation: cntryl_midge_core::common::resource_budget::ResourceReservation,
}

impl RangeEvents {
    fn new(
        tombstones: Vec<RangeTombstone>,
        budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
    ) -> MidgeResult<Self> {
        let count = u32::try_from(tombstones.len()).map_err(|_| {
            MidgeError::ResourceLimit("SST holds too many range tombstones to merge".into())
        })?;
        let reservation = budget.reserve(
            tombstones
                .len()
                .saturating_mul(2 * std::mem::size_of::<RangeBound>()),
            "range tombstone events",
        )?;
        let mut bounds = Vec::with_capacity(tombstones.len().saturating_mul(2));
        for tombstone in 0..count {
            bounds.extend([true, false].map(|is_start| RangeBound {
                tombstone,
                is_start,
            }));
        }
        // The position decides last, so the in-place sort is deterministic.
        bounds.sort_unstable_by(|left, right| {
            let (left_key, left_rank, left_seq) = Self::order(&tombstones, *left);
            let (right_key, right_rank, right_seq) = Self::order(&tombstones, *right);
            left_key
                .cmp(right_key)
                .then_with(|| left_rank.cmp(&right_rank))
                .then_with(|| right_seq.cmp(&left_seq))
                .then_with(|| left.tombstone.cmp(&right.tombstone))
        });
        Ok(Self {
            tombstones,
            bounds: bounds.into_iter().peekable(),
            _reservation: reservation,
        })
    }

    /// Key, kind rank and sequence of the event, as in [`CompactionEvent`].
    fn order(tombstones: &[RangeTombstone], bound: RangeBound) -> (&[u8], u8, u64) {
        let tombstone = &tombstones[bound.tombstone as usize];
        if bound.is_start {
            (&tombstone.start, 1, tombstone.seq)
        } else {
            (&tombstone.end, 0, tombstone.seq)
        }
    }

    fn peek_key(&mut self) -> Option<&[u8]> {
        let bound = *self.bounds.peek()?;
        Some(Self::order(&self.tombstones, bound).0)
    }

    fn next_event(&mut self) -> Option<CompactionEvent> {
        let bound = self.bounds.next()?;
        let tombstone = self.tombstones[bound.tombstone as usize].clone();
        Some(if bound.is_start {
            CompactionEvent::RangeStart(tombstone)
        } else {
            CompactionEvent::RangeEnd(tombstone)
        })
    }
}

struct SstEventCursor {
    range_events: RangeEvents,
    /// Holds the reader, and with it the charge for the range tombstones.
    versions: std::iter::Peekable<RawSstVersionCursor>,
}

impl SstEventCursor {
    fn open(
        sst_factory: &dyn SstFactory,
        filename: &str,
        budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
    ) -> MidgeResult<Self> {
        let mut reader = sst_factory.open_for_compaction(Path::new(filename), budget.clone())?;
        let range_events = RangeEvents::new(reader.take_range_tombstones(), budget)?;
        let versions = reader
            .raw_version_cursor_with_budget(None, None, Some(budget.clone()))?
            .peekable();
        Ok(Self {
            range_events,
            versions,
        })
    }
}

impl Iterator for SstEventCursor {
    type Item = MidgeResult<CompactionEvent>;

    fn next(&mut self) -> Option<Self::Item> {
        match (self.range_events.peek_key(), self.versions.peek()) {
            (None, None) => None,
            (Some(_), None) => self.range_events.next_event().map(Ok),
            (None, Some(_)) => self
                .versions
                .next()
                .map(|version| version.map(CompactionEvent::Version)),
            // Both range events of a key precede its versions.
            (Some(event_key), Some(Ok(version))) => {
                if event_key <= version.key.as_slice() {
                    self.range_events.next_event().map(Ok)
                } else {
                    self.versions
                        .next()
                        .map(|version| version.map(CompactionEvent::Version))
                }
            }
            (Some(_), Some(Err(_))) => self
                .versions
                .next()
                .map(|version| version.map(CompactionEvent::Version)),
        }
    }
}

struct ChainedSstEventCursor<'a> {
    sst_factory: &'a dyn SstFactory,
    files: std::slice::Iter<'a, String>,
    current: Option<SstEventCursor>,
    budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
    abort_check: Option<&'a dyn Fn() -> bool>,
    last_key: Option<(
        Vec<u8>,
        cntryl_midge_core::common::resource_budget::ResourceReservation,
    )>,
}

impl<'a> ChainedSstEventCursor<'a> {
    fn new(
        sst_factory: &'a dyn SstFactory,
        files: &'a [String],
        budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
        abort_check: Option<&'a dyn Fn() -> bool>,
    ) -> Self {
        Self {
            sst_factory,
            files: files.iter(),
            current: None,
            budget,
            abort_check,
            last_key: None,
        }
    }
}

impl Iterator for ChainedSstEventCursor<'_> {
    type Item = MidgeResult<CompactionEvent>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(current) = &mut self.current {
                if let Some(event) = current.next() {
                    return Some(event.and_then(|event| {
                        if self
                            .last_key
                            .as_ref()
                            .is_some_and(|(last, _reservation)| last.as_slice() > event.key())
                        {
                            return Err(cntryl_midge_core::common::MidgeError::Corruption(
                                "chained compaction level is not key ordered".to_string(),
                            ));
                        }
                        let reservation = self
                            .budget
                            .reserve(event.key().len(), "chained cursor boundary key")?;
                        self.last_key = Some((event.key().to_vec(), reservation));
                        Ok(event)
                    }));
                }
                self.current = None;
            }
            let filename = self.files.next()?;
            if self.abort_check.is_some_and(|check| check()) {
                return Some(Err(cntryl_midge_core::common::MidgeError::Aborted(
                    "compaction aborted while transitioning target files".to_string(),
                )));
            }
            match SstEventCursor::open(self.sst_factory, filename, &self.budget) {
                Ok(cursor) => self.current = Some(cursor),
                Err(error) => return Some(Err(error)),
            }
        }
    }
}

pub(crate) struct CompactionStreamInputs<'a> {
    pub(super) cursors: Vec<CompactionEventCursor<'a>>,
    pub(super) _cursor_reservation: cntryl_midge_core::common::resource_budget::ResourceReservation,
}

#[cfg(test)]
impl CompactionStreamInputs<'_> {
    pub(crate) fn merge_head_count(&self) -> usize {
        self.cursors.len()
    }
}

/// Open every selected SST without advancing any input beyond its first merge
/// head. Each production filesystem cursor retains at most one decoded block.
pub(crate) fn collect_compaction_stream_inputs<'a>(
    sst_factory: &'a dyn SstFactory,
    source_files: &'a [String],
    target_files: &'a [String],
    source_level: u32,
    same_level_repair: bool,
    budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
    abort_check: Option<&'a dyn Fn() -> bool>,
) -> MidgeResult<CompactionStreamInputs<'a>> {
    let source_streams = if source_level == 0 || same_level_repair {
        source_files.len()
    } else {
        usize::from(!source_files.is_empty())
    };
    let cursor_count = source_streams.saturating_add(usize::from(!target_files.is_empty()));
    let cursor_bytes = cursor_count.saturating_mul(
        std::mem::size_of::<CompactionEventCursor<'a>>().saturating_add(std::mem::size_of::<
            cntryl_midge_core::common::resource_budget::ResourceReservation,
        >()),
    );
    let cursor_reservation = budget.reserve(cursor_bytes, "raw cursor containers")?;
    let mut cursors: Vec<CompactionEventCursor<'a>> = Vec::with_capacity(cursor_count);

    if source_level == 0 || same_level_repair {
        for filename in source_files {
            ensure_compaction_not_aborted(abort_check)?;
            cursors.push(Box::new(SstEventCursor::open(
                sst_factory,
                filename,
                budget,
            )?));
        }
    } else if !source_files.is_empty() {
        cursors.push(Box::new(ChainedSstEventCursor::new(
            sst_factory,
            source_files,
            budget.clone(),
            abort_check,
        )));
    }
    if !target_files.is_empty() {
        cursors.push(Box::new(ChainedSstEventCursor::new(
            sst_factory,
            target_files,
            budget.clone(),
            abort_check,
        )));
    }

    Ok(CompactionStreamInputs {
        cursors,
        _cursor_reservation: cursor_reservation,
    })
}

/// Make a non-authoritative raw run from at most one admitted fan-in batch.
/// No version selection or tombstone GC is allowed here: a later pass must
/// still see every input to validate equal-sequence conflicts and snapshots.
pub(crate) fn merge_repair_inputs_to_run(
    sst_factory: &dyn SstFactory,
    sources: &[String],
    path: &Path,
    budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
    byte_limit: usize,
    abort_check: Option<&dyn Fn() -> bool>,
    staging: crate::compaction::CompactionStaging<'_>,
) -> MidgeResult<()> {
    let inputs =
        collect_compaction_stream_inputs(sst_factory, sources, &[], 1, true, budget, abort_check)?;
    ensure_compaction_not_aborted(abort_check)?;
    let CompactionStreamInputs {
        cursors,
        _cursor_reservation,
    } = inputs;
    let mut merged = EventMergeIterator::new(cursors, budget.clone(), abort_check)?;
    ensure_compaction_not_aborted(abort_check)?;
    let mut writer = sst_factory.create_for_compaction(budget.clone())?;
    let mut seen = 0usize;
    while let Some(event) = merged.next_event()?.map(|retained| retained.event) {
        if seen.is_multiple_of(1024) {
            ensure_compaction_not_aborted(abort_check)?;
        }
        seen = seen.saturating_add(1);
        if staging.reserve.is_some() {
            staging.reserve_output(repair_run_size_after(&*writer, &event)?)?;
        }
        match event {
            CompactionEvent::Version(version) => writer.add_sorted_with_meta(
                &version.key,
                version.value.as_deref(),
                version.seq,
                if version.is_tombstone {
                    EntryType::Delete
                } else {
                    EntryType::Put
                },
                version.expiration,
            )?,
            CompactionEvent::RangeStart(tombstone) => {
                writer.add_range_tombstone(&tombstone.start, &tombstone.end, tombstone.seq)?;
            }
            CompactionEvent::RangeEnd(_) | CompactionEvent::Boundary(_) => {}
        }
        if writer
            .encoded_size_upper_bound()
            .is_none_or(|bytes| bytes > byte_limit)
        {
            return Err(cntryl_midge_core::common::MidgeError::ResourceLimit(
                "repair scratch run exceeds admitted local capacity".into(),
            ));
        }
    }
    if seen == 0 {
        return Err(cntryl_midge_core::common::MidgeError::Corruption(
            "overlap repair input has no versions or tombstones".into(),
        ));
    }
    ensure_compaction_not_aborted(abort_check)?;
    if staging.reserve.is_some() {
        staging.reserve_output(writer.encoded_size_upper_bound().ok_or_else(|| {
            MidgeError::ResourceLimit("repair writer cannot bound its local output".into())
        })?)?;
    }
    writer.finish_to_path(path)
}

fn repair_run_size_after(
    writer: &dyn cntryl_midge_table::sst::traits::DynSstWriter,
    event: &CompactionEvent,
) -> MidgeResult<usize> {
    let size = match event {
        CompactionEvent::Version(version) => writer
            .encoded_size_upper_bound_after_sorted_entry(&version.key, version.value.as_deref()),
        CompactionEvent::RangeStart(range) => writer.encoded_size_upper_bound().and_then(|size| {
            writer
                .additional_range_tombstone_size_upper_bound(&range.start, &range.end)
                .map(|growth| size.saturating_add(growth))
        }),
        CompactionEvent::RangeEnd(_) | CompactionEvent::Boundary(_) => {
            writer.encoded_size_upper_bound()
        }
    };
    size.ok_or_else(|| {
        MidgeError::ResourceLimit("repair writer cannot bound its next local output".into())
    })
}
