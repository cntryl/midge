//! Point leaves prefix-compress their inclusive upper fences. Interior
//! fences and range summaries are independent, so a lookup can binary search
//! without materializing a table-wide key arena.

use super::{checked_end, invalid, size, BlockHandle, Buf, BufMut, Bytes, MidgeResult, Page};
use crate::sst::data_block::RESTART_INTERVAL;
use crate::sst::encoding::{put_varint, take, take_varint};

pub(super) const MAX_DEPTH: u32 = 4;
pub(super) const PARTITION: usize = 32 * 1024;

#[derive(Clone, Copy, Debug)]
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
    pub fn weight(&self) -> usize {
        match self {
            Self::Point { upper, bloom, .. } => 52 + upper.len() + bloom.len(),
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
}

pub(super) struct PointRecord<'a> {
    pub sequence: u64,
    pub child: Child,
    pub bloom: &'a [u8],
    pub continues: bool,
}

pub(super) struct RangeRecord<'a> {
    pub start: &'a [u8],
    pub end: &'a [u8],
    pub min: u64,
    pub max: u64,
    pub child: Child,
}

impl Directory {
    pub fn decoded_len(&self) -> usize {
        16 + self.records.len() + self.filters.len() + self.offsets.len()
    }

    pub fn key_bound(&self) -> usize {
        self.records.len()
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

    pub fn point(&self, index: usize, upper: &mut Vec<u8>) -> MidgeResult<PointRecord<'_>> {
        upper.clear();
        let first = if self.depth == 0 {
            index - index % RESTART_INTERVAL
        } else {
            index
        };
        let mut fields = &[][..];
        for i in first..=index {
            let row = self.row(i);
            let mut pos = 0;
            let shared = if self.depth == 0 {
                take_varint(row, &mut pos)? as usize
            } else {
                0
            };
            if shared > upper.len() {
                return Err(invalid("invalid shared fence"));
            }
            upper.truncate(shared);
            upper.extend_from_slice(key(row, &mut pos)?);
            fields = &row[pos..];
            if fields.len() != if self.depth == 0 { 37 } else { 28 } {
                return Err(invalid("point record extent"));
            }
        }
        let sequence = fields.get_u64_le();
        let child = self.child(&mut fields)?;
        let (bloom, continues) = if self.depth == 0 {
            let mut offset = fields.get_u32_le() as usize;
            let length = fields.get_u32_le() as usize;
            let flags = fields.get_u8();
            if flags > 1 {
                return Err(invalid("unknown boundary flags"));
            }
            (take(&self.filters, &mut offset, length)?, flags != 0)
        } else {
            (&[][..], false)
        };
        Ok(PointRecord {
            sequence,
            child,
            bloom,
            continues,
        })
    }

    pub fn seek(&self, target: &[u8], snapshot: u64, scratch: &mut Vec<u8>) -> MidgeResult<usize> {
        let (mut lo, mut hi) = (0, self.count);
        while lo < hi {
            let mid = usize::midpoint(lo, hi);
            let row = self.point(mid, scratch)?;
            if scratch.as_slice() < target || (scratch == target && row.sequence > snapshot) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(lo)
    }
}
