//! A compaction input owns one verified file and advances the two physical
//! streams independently. The diagnostic reader still exposes owned ranges.
#[cfg(any(test, feature = "internal-testing"))]
use super::{Bytes, KeyState};
use super::{RawCursor, Reader, ResourceReservation};
use crate::sst::traits::{CompactionCursors, RawSstVersion, RawSstVersionCursor, SstStateReader};
use cntryl_midge_core::common::{resource_budget::ResourceBudget, MidgeResult};
use cntryl_midge_core::types::RangeTombstone;
use std::sync::Arc;

mod ranges;

struct MergeInput {
    reader: Reader<'static>,
    ranges: Vec<RangeTombstone>,
    charge: ResourceReservation,
}

struct MergeCursor {
    cursor: RawCursor<'static>,
    _ranges: ResourceReservation,
}

impl Iterator for MergeCursor {
    type Item = MidgeResult<RawSstVersion>;

    fn next(&mut self) -> Option<Self::Item> {
        self.cursor.next()
    }
}

impl Reader<'static> {
    /// Stream both point versions and ordered range starts on the same handle.
    ///
    /// # Errors
    /// Rejects invalid roots or insufficient memory for either index path.
    pub fn compaction_cursors(self) -> MidgeResult<CompactionCursors> {
        let reader = Arc::new(self.without_cache());
        let ranges = ranges::RangeCursor::new(Arc::clone(&reader))?;
        Ok(CompactionCursors {
            ranges: Box::new(ranges),
            versions: Box::new(
                RawCursor::from_shared(reader, None, None)?.with_compaction_read_ahead(),
            ),
        })
    }

    /// Build a reader for consumers requiring the complete owned range list.
    ///
    /// # Errors
    /// Rejects invalid pages and range sets that exceed the compaction pool.
    pub fn into_compaction(self) -> MidgeResult<Box<dyn crate::sst::traits::SstReaderExt>> {
        let mut ranges = Vec::new();
        let mut charge = self.memory.reserve(0, "V12 merge ranges")?;
        self.visit_ranges(false, |range| {
            let bytes = range
                .start
                .len()
                .saturating_add(range.end.len())
                .saturating_add(std::mem::size_of::<RangeTombstone>() * 2);
            charge.resize(charge.bytes().saturating_add(bytes), "V12 merge ranges")?;
            ranges.push(range.clone());
            Ok(true)
        })?;
        Ok(Box::new(MergeInput {
            reader: self,
            ranges,
            charge,
        }))
    }
}

impl SstStateReader for MergeInput {
    fn raw_version_cursor_with_budget(
        self: Box<Self>,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        budget: Option<ResourceBudget>,
    ) -> MidgeResult<RawSstVersionCursor> {
        if budget
            .as_ref()
            .is_some_and(|pool| !self.charge.is_charged_to(pool))
        {
            return Err(cntryl_midge_core::common::MidgeError::InvalidArgument(
                "V12 merge cursor requires its reader's memory pool".into(),
            ));
        }
        Ok(Box::new(MergeCursor {
            cursor: self.reader.raw_version_cursor(start, end)?,
            _ranges: self.charge,
        }))
    }

    fn range_tombstones(&self) -> Vec<RangeTombstone> {
        self.ranges.clone()
    }

    fn take_range_tombstones(&mut self) -> Vec<RangeTombstone> {
        std::mem::take(&mut self.ranges)
    }

    fn range_tombstone_memory_usage(&self) -> usize {
        self.charge.bytes()
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn get_state(&self, key: &[u8]) -> MidgeResult<KeyState> {
        self.get_state_at(key, u64::MAX)
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn get_state_at(&self, key: &[u8], snapshot: u64) -> MidgeResult<KeyState> {
        self.get_state_at_with_time(
            key,
            snapshot,
            cntryl_midge_core::common::time::unix_time_millis(),
        )
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn get_state_at_with_time(&self, key: &[u8], snapshot: u64, now: u64) -> MidgeResult<KeyState> {
        self.reader.get(key, snapshot, now)
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn scan_range_raw_state(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> MidgeResult<Vec<(Bytes, KeyState)>> {
        let mut rows = vec![];
        self.reader.visit_points(false, |key, state| {
            if end.is_some_and(|limit| key >= limit) {
                return Ok(false);
            }
            if start.is_none_or(|limit| key >= limit) {
                rows.push((Bytes::copy_from_slice(key), state));
            }
            Ok(true)
        })?;
        Ok(rows)
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn scan_range_state(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> MidgeResult<Vec<(Bytes, KeyState)>> {
        self.scan_range_state_with_time(
            start,
            end,
            cntryl_midge_core::common::time::unix_time_millis(),
        )
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn scan_range_state_with_time(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        now: u64,
    ) -> MidgeResult<Vec<(Bytes, KeyState)>> {
        let mut rows = self.scan_range_raw_state(start, end)?;
        for (_, state) in &mut rows {
            if let KeyState::Value(_, sequence, Some(expiration), _) = state {
                if *expiration <= now {
                    *state = KeyState::Tombstone(*sequence);
                }
            }
        }
        Ok(rows)
    }
}
