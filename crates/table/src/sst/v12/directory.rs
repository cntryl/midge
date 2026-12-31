//! Point leaves prefix-compress their inclusive upper fences. Interior
//! fences and range summaries are independent, so a lookup can binary search
//! without materializing a table-wide key arena.

use super::{
    checked_end, invalid, size, BlockHandle, Buf, BufMut, Bytes, MidgeResult, Page, ReadMemory,
};
use crate::sst::data_block::RESTART_INTERVAL;
use crate::sst::encoding::{put_varint, take, take_varint};
use std::cmp::Ordering;

mod scratch;
mod search;
use scratch::FenceScratch;
pub(super) use scratch::PointFenceScratch;
use search::PointSearch;

#[cfg(test)]
mod tests;

pub(super) const MAX_DEPTH: u32 = 4;
pub(super) const PARTITION: usize = 32 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Child {
    pub handle: BlockHandle,
    pub ordinal: u32,
}

pub(super) enum Fence {
    Point {
        upper: Vec<u8>,
        sequence: u64,
        bloom: Vec<u8>,
        continues: bool,
    },
    Range {
        start: Vec<u8>,
        end: Vec<u8>,
        min: u64,
        max: u64,
    },
}

impl Fence {
    pub fn point_weight(upper: &[u8]) -> usize {
        52 + upper.len()
    }

    pub fn weight(&self) -> usize {
        match self {
            Self::Point { upper, bloom, .. } => Self::point_weight(upper) + bloom.len(),
            Self::Range { start, end, .. } => 52 + start.len() + end.len(),
        }
    }
}

pub(super) fn put_key(out: &mut Vec<u8>, key: &[u8]) -> MidgeResult<()> {
    put_varint(size(key.len())?, out);
    out.extend_from_slice(key);
    Ok(())
}

pub(super) fn key<'a>(data: &'a [u8], cursor: &mut usize) -> MidgeResult<&'a [u8]> {
    let len = take_varint(data, cursor)? as usize;
    take(data, cursor, len)
}

pub(super) fn encode(depth: u32, rows: &[(Fence, Child)]) -> MidgeResult<Vec<u8>> {
    let mut previous: &[u8] = &[];
    let mut records = Vec::new();
    let mut filters = Vec::new();
    let mut offsets = Vec::with_capacity(rows.len());
    for (index, (fence, child)) in rows.iter().enumerate() {
        offsets.push(size(records.len())?);
        match fence {
            Fence::Point {
                upper, sequence, ..
            } => {
                let mut shared = 0;
                if depth == 0 {
                    if !index.is_multiple_of(RESTART_INTERVAL) {
                        shared = previous
                            .iter()
                            .zip(upper)
                            .take_while(|(a, b)| a == b)
                            .count();
                    }
                    put_varint(size(shared)?, &mut records);
                }
                put_key(&mut records, &upper[shared..])?;
                previous = upper;
                records.put_u64_le(*sequence);
            }
            Fence::Range {
                start,
                end,
                min,
                max,
            } => {
                put_key(&mut records, start)?;
                put_key(&mut records, end)?;
                records.put_u64_le(*min);
                records.put_u64_le(*max);
            }
        }
        records.put_u64_le(child.handle.offset);
        records.put_u64_le(child.handle.size);
        records.put_u32_le(child.ordinal);
        if let Fence::Point {
            bloom, continues, ..
        } = fence
        {
            if depth == 0 {
                records.put_u32_le(size(filters.len())?);
                records.put_u32_le(size(bloom.len())?);
                records.put_u8(u8::from(*continues));
                filters.extend_from_slice(bloom);
            }
        }
    }
    let mut bytes = Vec::with_capacity(16 + records.len() + filters.len() + offsets.len() * 4);
    bytes.put_u32_le(depth);
    bytes.put_u32_le(size(rows.len())?);
    bytes.put_u32_le(size(records.len())?);
    bytes.put_u32_le(size(filters.len())?);
    bytes.extend_from_slice(&records);
    bytes.extend_from_slice(&filters);
    for offset in offsets {
        bytes.put_u32_le(offset);
    }
    Ok(bytes)
}

/// The validated offsets and the page they refer to travel together. The
/// slices retain the page's charge for the lifetime of a cursor or cache hit.
pub(super) struct Directory {
    pub depth: u32,
    pub count: usize,
    records: Bytes,
    filters: Bytes,
    offsets: Bytes,
    limit: u64,
    ordinal: u32,
    pub cacheable: bool,
    point_search: Option<Box<PointSearch>>,
}

pub(super) struct PointRecord<'a> {
    pub sequence: u64,
    pub child: Child,
    pub bloom: &'a [u8],
    pub continues: bool,
}

/// Interior fences borrow the directory. A compressed leaf borrows the
/// reconstructed key in scratch until the next probe.
pub(super) struct PointProbe<'a> {
    pub index: usize,
    pub upper: &'a [u8],
    pub record: PointRecord<'a>,
}

impl PointProbe<'_> {
    pub fn continuation(&self, key: &[u8]) -> Option<u64> {
        (self.upper == key).then_some(self.record.sequence)
    }
}

pub(super) struct RangeRecord<'a> {
    pub start: &'a [u8],
    pub end: &'a [u8],
    pub min: u64,
    pub max: u64,
    pub child: Child,
}

impl RangeRecord<'_> {
    pub fn can_cover(&self, key: &[u8], snapshot: u64, deciding_sequence: u64) -> bool {
        self.end > key && self.min <= snapshot && self.max >= deciding_sequence
    }
}

impl Directory {
    pub fn decoded_len(&self) -> usize {
        16 + self.records.len() + self.filters.len() + self.offsets.len()
    }

    pub fn key_bound(&self) -> usize {
        self.records.len()
    }

    pub fn retained_len(&self) -> usize {
        self.decoded_len() + self.point_search.as_deref().map_or(0, PointSearch::bytes)
    }

    pub fn prepare_point_search(&mut self, memory: &ReadMemory, allowance: usize) {
        self.point_search = PointSearch::build(self, memory, allowance).map(Box::new);
    }

    pub fn parse(page: &Page, limit: u64, points: bool) -> MidgeResult<Self> {
        let mut bytes = page.data();
        if bytes.len() < 16 {
            return Err(invalid("short directory header"));
        }
        let depth = bytes.get_u32_le();
        let count = bytes.get_u32_le() as usize;
        let record_size = bytes.get_u32_le() as usize;
        let filter_size = bytes.get_u32_le() as usize;
        let (records, rest) = bytes
            .split_at_checked(record_size)
            .ok_or_else(|| invalid("record extent"))?;
        let (filters, offsets) = rest
            .split_at_checked(filter_size)
            .ok_or_else(|| invalid("filter extent"))?;
        if depth > MAX_DEPTH
            || count == 0
            || count.checked_mul(4) != Some(offsets.len())
            || ((!points || depth > 0) && filter_size != 0)
        {
            return Err(invalid("directory depth, count or filters"));
        }
        let dir = Self {
            depth,
            count,
            records: page.data.slice_ref(records),
            filters: page.data.slice_ref(filters),
            offsets: page.data.slice_ref(offsets),
            limit,
            ordinal: page.ordinal,
            cacheable: page.cacheable,
            point_search: None,
        };
        if dir.offset(0) != 0 || (0..count).any(|i| dir.offset(i) >= dir.offset(i + 1)) {
            return Err(invalid("directory offset order"));
        }
        Ok(dir)
    }

    fn offset(&self, index: usize) -> usize {
        if index == self.count {
            return self.records.len();
        }
        (&self.offsets[index * 4..]).get_u32_le() as usize
    }

    fn row(&self, index: usize) -> &[u8] {
        &self.records[self.offset(index)..self.offset(index + 1)]
    }

    fn child(&self, row: &mut &[u8]) -> MidgeResult<Child> {
        let handle = BlockHandle::new(row.get_u64_le(), row.get_u64_le());
        checked_end(handle, self.limit)?;
        let ordinal = row.get_u32_le();
        if ordinal >= self.ordinal {
            return Err(invalid("child ordinal out of order"));
        }
        Ok(Child { handle, ordinal })
    }

    pub fn range(&self, index: usize) -> MidgeResult<RangeRecord<'_>> {
        let row = self.row(index);
        let mut pos = 0;
        let start = key(row, &mut pos)?;
        let end = key(row, &mut pos)?;
        let mut fields = &row[pos..];
        if fields.len() != 36 || start >= end {
            return Err(invalid("invalid interval"));
        }
        let min = fields.get_u64_le();
        let max = fields.get_u64_le();
        if min > max {
            return Err(invalid("range sequence bounds"));
        }
        Ok(RangeRecord {
            start,
            end,
            min,
            max,
            child: self.child(&mut fields)?,
        })
    }

    fn point_fence(&self, index: usize) -> MidgeResult<(usize, &[u8], &[u8])> {
        let row = self.row(index);
        let mut pos = 0;
        let shared = if self.depth == 0 {
            take_varint(row, &mut pos)? as usize
        } else {
            0
        };
        if shared != 0 && index.is_multiple_of(RESTART_INTERVAL) {
            return Err(invalid("shared restart fence"));
        }
        let suffix = key(row, &mut pos)?;
        let fields = &row[pos..];
        if fields.len() != if self.depth == 0 { 37 } else { 28 } {
            return Err(invalid("point record extent"));
        }
        Ok((shared, suffix, fields))
    }

    fn extend_fence(&self, index: usize, upper: &mut impl FenceScratch) -> MidgeResult<&[u8]> {
        let (shared, suffix, fields) = self.point_fence(index)?;
        if shared > upper.as_slice().len() {
            return Err(invalid("invalid shared fence"));
        }
        upper.replace_tail(shared, suffix)?;
        Ok(fields)
    }

    fn point_record(&self, fields: &[u8]) -> MidgeResult<PointRecord<'_>> {
        self.point_record_and_filter_offset(fields)
            .map(|(record, _)| record)
    }

    fn point_record_and_filter_offset(
        &self,
        mut fields: &[u8],
    ) -> MidgeResult<(PointRecord<'_>, usize)> {
        let sequence = fields.get_u64_le();
        let child = self.child(&mut fields)?;
        let (bloom, filter_offset, continues) = if self.depth == 0 {
            let filter_offset = fields.get_u32_le() as usize;
            let mut offset = filter_offset;
            let length = fields.get_u32_le() as usize;
            let flags = fields.get_u8();
            if flags > 1 {
                return Err(invalid("unknown boundary flags"));
            }
            (
                take(&self.filters, &mut offset, length)?,
                filter_offset,
                flags != 0,
            )
        } else {
            (&[][..], 0, false)
        };
        Ok((
            PointRecord {
                sequence,
                child,
                bloom,
                continues,
            },
            filter_offset,
        ))
    }

    pub fn point(&self, index: usize, upper: &mut Vec<u8>) -> MidgeResult<PointRecord<'_>> {
        upper.clear();
        if self.depth == 0 {
            for i in index - index % RESTART_INTERVAL..index {
                self.extend_fence(i, upper)?;
            }
        }
        self.next_point(index, upper)
    }

    fn next_point(
        &self,
        index: usize,
        upper: &mut impl FenceScratch,
    ) -> MidgeResult<PointRecord<'_>> {
        self.point_record(self.extend_fence(index, upper)?)
    }

    /// On a compressed leaf, scratch must still hold the preceding fence.
    pub fn next_probe<'a>(
        &'a self,
        index: usize,
        scratch: &'a mut impl FenceScratch,
    ) -> MidgeResult<PointProbe<'a>> {
        let (upper, record) = if self.depth == 0 {
            let record = self.next_point(index, scratch)?;
            (scratch.as_slice(), record)
        } else {
            let (_, upper, fields) = self.point_fence(index)?;
            (upper, self.point_record(fields)?)
        };
        Ok(PointProbe {
            index,
            upper,
            record,
        })
    }

    pub fn seek(&self, target: &[u8], snapshot: u64, scratch: &mut Vec<u8>) -> MidgeResult<usize> {
        Ok(self
            .seek_point(target, snapshot, scratch)?
            .map_or(self.count, |probe| probe.index))
    }

    pub fn seek_point_for_lookup<'a>(
        &'a self,
        target: &[u8],
        snapshot: u64,
        scratch: &'a mut PointFenceScratch<'_>,
    ) -> MidgeResult<Option<PointProbe<'a>>> {
        if self.point_search.is_some() {
            return Ok(self.seek_cached_point(target, snapshot));
        }
        self.seek_point(target, snapshot, scratch)
    }

    pub fn seek_cached_point(&self, target: &[u8], snapshot: u64) -> Option<PointProbe<'_>> {
        self.point_search
            .as_ref()?
            .seek(&self.filters, target, snapshot)
    }

    pub fn probe_cached_leaf(
        &self,
        index: usize,
        key: &[u8],
    ) -> MidgeResult<(Child, Option<bool>)> {
        self.point_search
            .as_ref()
            .expect("checked cached leaf")
            .probe_leaf(&self.filters, index, key)
    }

    pub fn next_point_for_lookup<'a>(
        &'a self,
        index: usize,
        scratch: &'a mut PointFenceScratch<'_>,
    ) -> MidgeResult<PointProbe<'a>> {
        if let Some(search) = &self.point_search {
            return Ok(search.probe(&self.filters, index));
        }
        self.next_probe(index, scratch)
    }

    pub fn point_at_for_lookup<'a>(
        &'a self,
        index: usize,
        scratch: &'a mut PointFenceScratch<'_>,
    ) -> MidgeResult<PointProbe<'a>> {
        if self.point_search.is_none() && self.depth == 0 {
            for i in index - index % RESTART_INTERVAL..index {
                self.extend_fence(i, scratch)?;
            }
        }
        self.next_point_for_lookup(index, scratch)
    }

    /// Find the first (key ascending, sequence descending) fence at or
    /// beyond the target. Search independent fences in place, then decode
    /// at most one intervening interval. Only leaves need scratch.
    pub fn seek_point<'a>(
        &'a self,
        target: &[u8],
        snapshot: u64,
        scratch: &'a mut impl FenceScratch,
    ) -> MidgeResult<Option<PointProbe<'a>>> {
        let before =
            |key: &[u8], sequence: u64| compare_point(key, sequence, target, snapshot).is_lt();
        let stride = if self.depth == 0 { RESTART_INTERVAL } else { 1 };
        let (mut lo, mut hi) = (0, self.count.div_ceil(stride));
        let mut previous = None;
        let mut candidate = None;
        while lo < hi {
            let mid = usize::midpoint(lo, hi);
            let index = mid * stride;
            let (_, key, fields) = self.point_fence(index)?;
            let row = self.point_record(fields)?;
            if before(key, row.sequence) {
                previous = Some((index, key));
                lo = mid + 1;
            } else {
                candidate = Some((index, key, row));
                hi = mid;
            }
        }
        if let Some((start, key)) = previous.filter(|_| self.depth == 0) {
            scratch.replace_tail(0, key)?;
            for index in start + 1..(start + stride).min(self.count) {
                let record = self.next_point(index, scratch)?;
                if !before(scratch.as_slice(), record.sequence) {
                    return Ok(Some(PointProbe {
                        index,
                        upper: scratch.as_slice(),
                        record,
                    }));
                }
            }
        }
        let Some((index, key, record)) = candidate else {
            return Ok(None);
        };
        let upper = if self.depth == 0 {
            scratch.replace_tail(0, key)?;
            scratch.as_slice()
        } else {
            key
        };
        Ok(Some(PointProbe {
            index,
            upper,
            record,
        }))
    }
}

fn compare_point(key: &[u8], sequence: u64, target: &[u8], snapshot: u64) -> Ordering {
    key.cmp(target).then_with(|| snapshot.cmp(&sequence))
}
