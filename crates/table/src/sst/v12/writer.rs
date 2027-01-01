use super::directory::{self, Child, Fence, MAX_DEPTH, PARTITION};
use super::{
    invalid, write_frame, BlockHandle, BufMut, CompressionPolicy, Footer, Kind, MidgeError,
    MidgeResult, Point, FOOTER_SIZE,
};
use crate::sst::bloom::{writer::BloomFilterOps, BloomWriter};
use crate::sst::page::PageBuilder;
use crate::sst::types::{encode_range_tombstones, validate_range_tombstone_size};
use cntryl_midge_core::codec::{CompressionAlgo, MAX_DECOMPRESSED_BLOCK_SIZE};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::types::{EntryType, RangeTombstone};
use std::io::Write;

const POINT_LEAF_TARGET: usize = 4 * 1024;

#[derive(Clone)]
pub struct Builder {
    pub table: [u8; 16],
    pub family: u32,
    pub page_bytes: usize,
    pub compression: CompressionPolicy,
}

struct Output<W> {
    sink: W,
    offset: u64,
    ordinal: u32,
    config: Builder,
    charge: Option<ResourceReservation>,
}

impl<W: Write> Output<W> {
    fn frame(&mut self, kind: Kind, data: &[u8]) -> MidgeResult<Child> {
        // Repeated uncached probes pay the decoder setup cost on every
        // small routing page. Keep those pages raw unless a codec is fixed.
        let small_index = kind == Kind::PointIndex && data.len() <= POINT_LEAF_TARGET;
        let mut policy = match &self.config.compression {
            CompressionPolicy::Adaptive { .. } if small_index => &CompressionPolicy::None,
            policy => policy,
        };
        // Oversized singleton pages have a separate codec lifetime. Adaptive
        // encoding may write raw under pressure, but a fixed codec must fit.
        let oversized = kind == Kind::Points && data.len() > self.config.page_bytes;
        let buffers = match policy {
            CompressionPolicy::None | CompressionPolicy::Fixed(CompressionAlgo::None) => 0,
            CompressionPolicy::Fixed(_) => 2,
            CompressionPolicy::Adaptive { .. } => 3,
        };
        let _codec = if let Some(charge) = self.charge.as_ref().filter(|_| oversized) {
            let bytes = data.len().saturating_mul(buffers);
            match charge.reserve_related(bytes, "V12 oversized page codec") {
                Ok(reservation) => Some(reservation),
                Err(MidgeError::ResourceLimit(_))
                    if matches!(policy, CompressionPolicy::Adaptive { .. }) =>
                {
                    policy = &CompressionPolicy::None;
                    None
                }
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        let bytes = write_frame(&mut self.sink, kind, self.ordinal, data, policy)?;
        let child = Child {
            handle: BlockHandle::new(self.offset, bytes as u64),
            ordinal: self.ordinal,
        };
        self.offset = self
            .offset
            .checked_add(child.handle.size)
            .ok_or_else(|| invalid("table size overflow"))?;
        self.ordinal = self
            .ordinal
            .checked_add(1)
            .ok_or_else(|| invalid("ordinal overflow"))?;
        Ok(child)
    }

    fn point_page(
        &mut self,
        block: &mut PageBuilder,
        level: &mut Level,
        continues: bool,
    ) -> MidgeResult<()> {
        block.drain_page(|data, keys, sequence| {
            let mut filter = BloomWriter::for_data_block(keys.len());
            for key in keys.iter() {
                filter.insert(key);
            }
            let upper = keys
                .last()
                .ok_or_else(|| invalid("empty point block"))?
                .to_vec();
            let fence = Fence::Point {
                upper,
                sequence,
                bloom: filter.serialize(),
                continues,
            };
            level.push(fence, self.frame(Kind::Points, data)?)
        })
    }

    fn ranges(&mut self, ranges: &[RangeTombstone], stats: &mut Stats) -> MidgeResult<Level> {
        let mut level = Level::default();
        let mut start = 0;
        let mut used = 4;
        for (i, row) in ranges.iter().enumerate() {
            validate_range_tombstone_size(row.start.len(), row.end.len())?;
            if row.start >= row.end || (i > 0 && row.start < ranges[i - 1].start) {
                return Err(invalid(
                    "range tombstones must be sorted nonempty intervals",
                ));
            }
            let bytes = 16 + row.start.len() + row.end.len();
            if i > start && used + bytes > self.config.page_bytes {
                self.range_page(&ranges[start..i], &mut level)?;
                start = i;
                used = 4;
            }
            used += bytes;
            stats.ranges += 1;
            stats.observe(&row.start, &row.end, row.seq, |_| Ok(None))?;
        }
        if start < ranges.len() {
            self.range_page(&ranges[start..], &mut level)?;
        }
        Ok(level)
    }

    fn range_page(&mut self, rows: &[RangeTombstone], level: &mut Level) -> MidgeResult<()> {
        let first = &rows[0];
        let (mut end, mut min, mut max) = (&first.end, first.seq, first.seq);
        for row in &rows[1..] {
            end = end.max(&row.end);
            min = min.min(row.seq);
            max = max.max(row.seq);
        }
        let fence = Fence::Range {
            start: first.start.clone(),
            end: end.clone(),
            min,
            max,
        };
        level.push(
            fence,
            self.frame(Kind::Ranges, &encode_range_tombstones(rows))?,
        )
    }

    fn partition(&mut self, mut level: Level, kind: Kind) -> MidgeResult<Option<Vec<u8>>> {
        if level.rows.is_empty() {
            return Ok(None);
        }
        for depth in 0..=MAX_DEPTH {
            if level.bytes <= PARTITION || level.rows.len() == 1 {
                return directory::encode(depth, &level.rows).map(Some);
            }
            let target = if depth == 0 && kind == Kind::PointIndex {
                level.point_leaf_target()
            } else {
                PARTITION
            };
            let mut parent = Level::default();
            for rows in level.groups(target) {
                self.partition_page(rows, depth, kind, &mut parent)?;
            }
            if depth == MAX_DEPTH {
                break;
            }
            if parent.rows.len() == level.rows.len() && parent.bytes >= level.bytes {
                return directory::encode(depth + 1, &parent.rows).map(Some);
            }
            level = parent;
        }
        Err(MidgeError::resource_limit(
            ResourceLimitReason::Exhausted,
            "V12 directory depth exceeded".into(),
        ))
    }

    fn partition_page(
        &mut self,
        rows: &[(Fence, Child)],
        depth: u32,
        kind: Kind,
        parent: &mut Level,
    ) -> MidgeResult<()> {
        let fence = match &rows[0].0 {
            Fence::Point { .. } => {
                let Fence::Point {
                    upper, sequence, ..
                } = &rows[rows.len() - 1].0
                else {
                    return Err(invalid("mixed directory"));
                };
                Fence::Point {
                    upper: upper.clone(),
                    sequence: *sequence,
                    bloom: vec![],
                    continues: false,
                }
            }
            Fence::Range {
                start,
                end,
                min,
                max,
            } => {
                let (mut end, mut min, mut max) = (end, *min, *max);
                for (fence, _) in &rows[1..] {
                    let Fence::Range {
                        end: high,
                        min: lo,
                        max: hi,
                        ..
                    } = fence
                    else {
                        return Err(invalid("mixed directory"));
                    };
                    end = end.max(high);
                    min = min.min(*lo);
                    max = max.max(*hi);
                }
                Fence::Range {
                    start: start.clone(),
                    end: end.clone(),
                    min,
                    max,
                }
            }
        };
        parent.push(fence, self.frame(kind, &directory::encode(depth, rows)?)?)
    }
}

#[derive(Default)]
struct Level {
    rows: Vec<(Fence, Child)>,
    bytes: usize,
    retained: Option<ResourceReservation>,
    payload_bytes: usize,
}

impl Level {
    fn for_stream(charge: Option<&ResourceReservation>) -> MidgeResult<Self> {
        Ok(Self {
            retained: charge
                .map(|charge| charge.reserve_related(0, "V12 streamed point directory"))
                .transpose()?,
            ..Self::default()
        })
    }

    // A single oversized fence still occupies one complete leaf.
    fn groups(&self, target: usize) -> impl Iterator<Item = &[(Fence, Child)]> {
        let mut rows = self.rows.as_slice();
        std::iter::from_fn(move || {
            let (first, rest) = rows.split_first()?;
            let mut bytes = first.0.weight();
            let mut count = 1;
            for (fence, _) in rest {
                bytes += fence.weight();
                if bytes > target {
                    break;
                }
                count += 1;
            }
            rows.split_off(..count)
        })
    }

    // Limit the Bloom bytes fetched for a random probe, but never add a
    // directory level to do it. The parent stores each group's last key.
    fn point_leaf_target(&self) -> usize {
        let mut root_bytes = 0;
        for group in self.groups(POINT_LEAF_TARGET) {
            let Fence::Point { upper, .. } = &group[group.len() - 1].0 else {
                return PARTITION;
            };
            root_bytes += Fence::point_weight(upper);
            if root_bytes > PARTITION {
                return PARTITION;
            }
        }
        POINT_LEAF_TARGET
    }

    fn push(&mut self, fence: Fence, child: Child) -> MidgeResult<()> {
        let bytes = self.bytes.saturating_add(fence.weight());
        if bytes > MAX_DECOMPRESSED_BLOCK_SIZE {
            return Err(MidgeError::resource_limit(
                ResourceLimitReason::OverCapacity,
                "V12 index scratch exceeds bound".into(),
            ));
        }
        self.reserve_row(&fence)?;
        self.rows.push((fence, child));
        self.bytes = bytes;
        Ok(())
    }

    fn reserve_row(&mut self, fence: &Fence) -> MidgeResult<()> {
        let Some(charge) = &mut self.retained else {
            return Ok(());
        };
        let payload = match fence {
            Fence::Point { upper, bloom, .. } => upper.capacity().saturating_add(bloom.capacity()),
            Fence::Range { start, end, .. } => start.capacity().saturating_add(end.capacity()),
        };
        let payload_bytes = self.payload_bytes.saturating_add(payload);
        let capacity = self.rows.capacity();
        let row_bytes = size_of::<(Fence, Child)>();
        if self.rows.len() == capacity {
            let next = capacity.saturating_mul(2).max(4);
            // Reserve before growing, including the two allocations that can
            // coexist while the allocator copies the directory entries.
            charge.resize(
                payload_bytes
                    .saturating_add(capacity.saturating_add(next).saturating_mul(row_bytes)),
                "V12 point directory growth",
            )?;
            self.rows.reserve_exact(next - capacity);
        }
        charge.resize(
            payload_bytes.saturating_add(self.rows.capacity().saturating_mul(row_bytes)),
            "V12 retained point directory",
        )?;
        self.payload_bytes = payload_bytes;
        Ok(())
    }
}

/// A key kept from row to row, in one buffer until a longer key needs room.
#[derive(Default)]
pub(super) struct Bound {
    key: Vec<u8>,
    charge: Option<ResourceReservation>,
}

impl Bound {
    /// `reserve` returns the charge for a larger buffer, if the caller does
    /// not cover it already.
    pub(super) fn set(
        &mut self,
        key: &[u8],
        reserve: impl FnOnce(usize) -> MidgeResult<Option<ResourceReservation>>,
    ) -> MidgeResult<()> {
        if key.len() > self.key.capacity() {
            let charge = reserve(key.len())?;
            self.key = Vec::with_capacity(key.len());
            self.charge = charge;
        }
        self.key.clear();
        self.key.extend_from_slice(key);
        Ok(())
    }
}

impl std::ops::Deref for Bound {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.key
    }
}

#[derive(Default)]
pub(super) struct Stats {
    pub(super) points: u64,
    pub(super) ranges: u64,
    lower: Option<Bound>,
    upper: Bound,
    min: u64,
    max: u64,
    pub(super) expiry: Option<u64>,
}

impl Stats {
    pub(super) fn observe(
        &mut self,
        low: &[u8],
        high: &[u8],
        seq: u64,
        reserve: impl Fn(usize) -> MidgeResult<Option<ResourceReservation>>,
    ) -> MidgeResult<()> {
        if self.lower.is_none() {
            self.min = seq;
        }
        self.min = self.min.min(seq);
        self.max = self.max.max(seq);
        if self.lower.as_deref().is_none_or(|old| old > low) {
            self.lower.get_or_insert_default().set(low, &reserve)?;
        }
        if high > &*self.upper {
            self.upper.set(high, &reserve)?;
        }
        Ok(())
    }

    pub(super) fn encoded_bound(&self) -> usize {
        // Fixed fields, followed by two keys with at most five bytes per length.
        49 + 2 * 5 + self.lower.as_deref().map_or(0, <[u8]>::len) + self.upper.len()
    }

    pub(super) fn encode(&self, family: u32, pages: u32) -> MidgeResult<Vec<u8>> {
        let mut out = Vec::with_capacity(self.encoded_bound());
        out.put_u32_le(family);
        out.put_u32_le(pages);
        for value in [
            self.points,
            self.ranges,
            self.min,
            self.max,
            self.expiry.unwrap_or(0),
        ] {
            out.put_u64_le(value);
        }
        out.put_u8(u8::from(self.expiry.is_some()));
        directory::put_key(
            &mut out,
            self.lower
                .as_deref()
                .ok_or_else(|| invalid("empty table"))?,
        )?;
        directory::put_key(&mut out, &self.upper)?;
        Ok(out)
    }
}

/// The spare buffer, emptied, if it fits `len` bytes without holding much more
/// than them; a new one otherwise. The row is charged for what it holds.
fn take_spare(spare: &mut Vec<u8>, len: usize) -> Vec<u8> {
    let mut buffer = std::mem::take(spare);
    if buffer.capacity() < len || buffer.capacity() > len.saturating_mul(2).saturating_add(64) {
        return Vec::new();
    }
    buffer.clear();
    buffer
}

/// Sorted output for flush and compaction. Only a single lookahead row is
/// needed to check equal-sequence conflicts before encoding the previous row.
pub struct Stream<W> {
    output: Output<W>,
    stats: Stats,
    blocks: PageBuilder,
    level: Level,
    pending: Option<(Point, usize)>,
    /// Key and value buffers of the row appended last, for the next borrowed
    /// row. That row's share of the open page covers them.
    spare_key: Vec<u8>,
    spare_value: Vec<u8>,
    failed: bool,
    page_bytes: usize,
    peak_page_bytes: usize,
    max_key_bytes: usize,
}

impl<W: Write> Stream<W> {
    /// Scratch for range pages, their encoding and the range directory.
    #[must_use]
    pub fn range_workspace_bytes(count: usize, key_bytes: usize) -> usize {
        count
            .saturating_mul(128)
            .saturating_add(key_bytes)
            .saturating_mul(8)
    }

    #[must_use]
    pub fn bytes_written(&self) -> u64 {
        self.output.offset
    }

    fn admit(&mut self, extra: usize) -> MidgeResult<()> {
        if let Some(charge) = &mut self.output.charge {
            let target = self
                .peak_page_bytes
                .saturating_add(self.max_key_bytes.saturating_mul(8))
                .saturating_add(extra);
            if target > charge.bytes() {
                charge.resize(target, "V12 output workspace")?;
            }
        }
        Ok(())
    }

    fn admit_point(
        &mut self,
        key_len: usize,
        value_len: usize,
        key_capacity: usize,
        value_capacity: usize,
    ) -> MidgeResult<usize> {
        if self.failed {
            return Err(invalid("interrupted table build"));
        }
        self.failed = true;
        crate::sst::encoding::validate_entry_size(key_len, value_len)?;
        // Charge an oversized value once while it is pending. Its standalone
        // page is allocated only on append, after the source can be released.
        let value_bytes = if value_len > self.output.config.page_bytes {
            value_capacity
        } else {
            value_capacity.saturating_mul(4)
        };
        let bytes = key_capacity
            .saturating_mul(8)
            .saturating_add(value_bytes)
            .saturating_add(256);
        self.max_key_bytes = self.max_key_bytes.max(key_len);
        let pending = self.pending.as_ref().map_or(0, |(_, size)| *size);
        self.peak_page_bytes = self
            .peak_page_bytes
            .max(self.page_bytes.saturating_add(pending));
        self.admit(bytes)?;
        Ok(bytes)
    }

    /// Copy a borrowed physical version under this stream's reservation.
    ///
    /// # Errors
    /// Returns the same ordering, encoding and resource errors as [`Self::push`].
    pub fn push_borrowed(
        &mut self,
        key: &[u8],
        value: Option<&[u8]>,
        sequence: u64,
        op_type: EntryType,
        expiration: Option<u64>,
    ) -> MidgeResult<()> {
        let len = value.map_or(0, <[u8]>::len);
        let mut owned_key = take_spare(&mut self.spare_key, key.len());
        let mut owned_value = take_spare(&mut self.spare_value, len);
        let bytes = self.admit_point(
            key.len(),
            len,
            owned_key.capacity().max(key.len()),
            owned_value.capacity().max(len),
        )?;
        let row = Point {
            key: {
                owned_key.reserve_exact(key.len());
                owned_key.extend_from_slice(key);
                owned_key
            },
            value: value.map(|value| {
                owned_value.reserve_exact(len);
                owned_value.extend_from_slice(value);
                owned_value
            }),
            sequence,
            op_type,
            expiration,
        };
        self.push_admitted(row, bytes)
    }

    /// Supply the next physical version in ascending key, descending sequence order.
    ///
    /// # Errors
    /// Refuses invalid or conflicting data, failed writes and exhausted memory.
    pub fn push(&mut self, row: Point) -> MidgeResult<()> {
        let bytes = self.admit_point(
            row.key.len(),
            row.value.as_ref().map_or(0, Vec::len),
            row.key.capacity(),
            row.value.as_ref().map_or(0, Vec::capacity),
        )?;
        self.push_admitted(row, bytes)
    }

    fn push_admitted(&mut self, row: Point, bytes: usize) -> MidgeResult<()> {
        if (row.op_type == EntryType::Delete) != row.value.is_none() {
            return Err(invalid("point kind disagrees with value"));
        }
        if let Some((old, _)) = &self.pending {
            if old.key == row.key
                && old.sequence == row.sequence
                && (old.value != row.value || old.expiration != row.expiration)
            {
                return Err(invalid("conflicting equal-sequence versions"));
            }
        }
        if let Some((previous, size)) = self.pending.replace((row, bytes)) {
            self.append(previous, size)?;
        }
        self.failed = false;
        Ok(())
    }

    fn append(&mut self, row: Point, size: usize) -> MidgeResult<()> {
        if let Some(value) = row
            .value
            .as_ref()
            .filter(|v| v.len() > self.output.config.page_bytes)
        {
            // The owned row and exactly sized singleton block overlap here.
            // Keep the block covered even after drain_page clears its Vec.
            self.peak_page_bytes = self
                .peak_page_bytes
                .max(self.page_bytes.saturating_add(size));
            let pending = self.pending.as_ref().map_or(0, |(_, size)| *size);
            self.admit(pending.saturating_add(value.len()))?;
        }
        self.stats
            .observe(&row.key, &row.key, row.sequence, |_| Ok(None))?;
        self.stats.points += 1;
        if let Some(expiry) = row.expiration {
            self.stats.expiry = Some(self.stats.expiry.map_or(expiry, |old| old.min(expiry)));
        }
        self.blocks
            .append_row(&row, self.output.config.page_bytes, |block, continues| {
                self.page_bytes = 0;
                self.output.point_page(block, &mut self.level, continues)
            })?;
        self.page_bytes = self.page_bytes.saturating_add(size);
        self.recycle(row);
        Ok(())
    }

    /// An oversized value is released with its row, not kept for the next one.
    fn recycle(&mut self, row: Point) {
        self.spare_key = row.key;
        self.spare_value = row
            .value
            .filter(|value| value.capacity() <= self.output.config.page_bytes)
            .unwrap_or_default();
    }

    /// Complete the point and range indexes and append the footer.
    ///
    /// # Errors
    /// Refuses interrupted builds, invalid ranges and failed output.
    pub fn finish(self, ranges: &[RangeTombstone]) -> MidgeResult<Footer> {
        self.finish_with_sink(ranges).map(|(_, footer)| footer)
    }

    /// Return the same sink for the caller's durability barrier.
    ///
    /// # Errors
    /// Refuses interrupted builds, invalid ranges and failed output.
    pub fn finish_with_sink(mut self, ranges: &[RangeTombstone]) -> MidgeResult<(W, Footer)> {
        if self.failed {
            return Err(invalid("interrupted table build"));
        }
        if let Some((row, size)) = self.pending.take() {
            self.append(row, size)?;
        }
        self.output
            .point_page(&mut self.blocks, &mut self.level, false)?;
        let key_bytes = ranges.iter().fold(0usize, |sum, row| {
            sum.saturating_add(row.start.len())
                .saturating_add(row.end.len())
        });
        // Reuse the data-page allowance for directory encoding. The point
        // directory retains its own reservation until it has been consumed.
        drop(std::mem::take(&mut self.blocks));
        drop(std::mem::take(&mut self.spare_key));
        drop(std::mem::take(&mut self.spare_value));
        if let Some(charge) = &mut self.output.charge {
            let bytes = self
                .max_key_bytes
                .saturating_mul(8)
                .saturating_add(self.level.bytes.saturating_mul(4))
                .saturating_add(Self::range_workspace_bytes(ranges.len(), key_bytes));
            charge.resize(bytes, "V12 directory encoding workspace")?;
        }
        let mut output = self.output;
        let mut stats = self.stats;
        let point_level = self.level;
        let range_level = output.ranges(ranges, &mut stats)?;
        let properties = stats.encode(output.config.family, output.ordinal)?;
        let point_root = output.partition(point_level, Kind::PointIndex)?;
        let range_root = output.partition(range_level, Kind::RangeIndex)?;
        let points = point_root
            .map(|data| output.frame(Kind::PointIndex, &data).map(|c| c.handle))
            .transpose()?;
        let ranges = range_root
            .map(|data| output.frame(Kind::RangeIndex, &data).map(|c| c.handle))
            .transpose()?;
        let properties = output.frame(Kind::Properties, &properties)?.handle;
        let footer = Footer {
            points,
            ranges,
            properties,
            table: output.config.table,
            length: output
                .offset
                .checked_add(FOOTER_SIZE as u64)
                .ok_or_else(|| invalid("file size overflow"))?,
        };
        output
            .sink
            .write_all(&footer.encode()?)
            .map_err(MidgeError::Io)?;
        Ok((output.sink, footer))
    }
}

impl Builder {
    /// Start a bounded incremental build. The sink must be empty and exclusively owned.
    ///
    /// # Errors
    /// Rejects invalid configuration or unavailable memory.
    pub fn stream<W: Write>(&self, sink: W, budget: &ResourceBudget) -> MidgeResult<Stream<W>> {
        self.start(sink, Some(budget.reserve(0, "V12 output workspace")?))
    }

    fn start<W: Write>(
        &self,
        sink: W,
        charge: Option<ResourceReservation>,
    ) -> MidgeResult<Stream<W>> {
        if !(4096..=MAX_DECOMPRESSED_BLOCK_SIZE).contains(&self.page_bytes) || self.table == [0; 16]
        {
            return Err(MidgeError::InvalidArgument(
                "invalid V12 page target or table identity".into(),
            ));
        }
        let level = Level::for_stream(charge.as_ref())?;
        Ok(Stream {
            output: Output {
                sink,
                offset: 0,
                ordinal: 0,
                config: self.clone(),
                charge,
            },
            stats: Stats::default(),
            blocks: PageBuilder::new(),
            level,
            pending: None,
            spare_key: Vec::new(),
            spare_value: Vec::new(),
            failed: false,
            page_bytes: 0,
            peak_page_bytes: 0,
            max_key_bytes: 0,
        })
    }
    /// Write sorted rows to an empty sink without seeking. The caller must
    /// discard the entire candidate if any page or final verification fails.
    ///
    /// # Errors
    /// Returns ordering, size, encoding and output errors.
    pub fn write(
        &self,
        sink: &mut impl Write,
        points: impl IntoIterator<Item = Point>,
        ranges: &[RangeTombstone],
    ) -> MidgeResult<Footer> {
        let mut stream = self.start(sink, None)?;
        for row in points {
            stream.push(row)?;
        }
        stream.finish(ranges)
    }
}
