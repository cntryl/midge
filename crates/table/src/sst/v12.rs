//! Checked V12 format primitives shared by streaming and buffered tables.

use super::read_memory::ReadMemory;
use super::types::BlockHandle;
use bytes::{Buf, BufMut, Bytes};
use cntryl_midge_core::codec::{
    compress_block, decompress_block, decompressed_len_hint, CompressionAlgo, CompressionPolicy,
    MAX_DECOMPRESSED_BLOCK_SIZE,
};
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use std::sync::Arc;

mod directory;
mod reader;
mod writer;

pub use super::page::PendingEntry as Point;
#[cfg(feature = "internal-testing")]
#[doc(hidden)]
pub use super::rows::validate_data_block;
/// Decoder entry points for the fuzz targets.
#[cfg(feature = "internal-testing")]
#[doc(hidden)]
pub use fuzzing::{validate_filter, validate_index, validate_table};
#[cfg(feature = "internal-testing")]
mod fuzzing;
/// The in-page point search, for benchmarks that count its decode work.
#[cfg(feature = "internal-testing")]
#[doc(hidden)]
pub use fuzzing::point_in_page;
pub use reader::{Boundary, IndexEntry, Properties, RawCursor, Reader, SnapshotCursor};
pub use writer::{Builder, Stream};

pub const FRAME_OVERHEAD: usize = 20;
pub const FOOTER_SIZE: usize = 96;
pub const TAIL_BYTES: usize = 64 * 1024;
const MAGIC: &[u8; 8] = b"MDGSST12";
const VERSION: u16 = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    Points = 1,
    Ranges = 2,
    PointIndex = 3,
    RangeIndex = 4,
    Properties = 5,
}

fn invalid(message: &str) -> MidgeError {
    MidgeError::Corruption(format!("SST V12: {message}"))
}

fn unsupported(message: &str) -> MidgeError {
    MidgeError::CompatibilityError(format!("SST V12: {message}"))
}

fn checked_payload(bytes: &[u8], minimum: usize) -> MidgeResult<&[u8]> {
    if bytes.len() < minimum {
        return Err(invalid("truncated frame"));
    }
    let (payload, trailer) = bytes.split_at(bytes.len() - 4);
    if crc32c::crc32c(payload).to_le_bytes() != trailer {
        return Err(invalid("CRC32C mismatch"));
    }
    Ok(payload)
}

fn size(length: usize) -> MidgeResult<u32> {
    u32::try_from(length).map_err(|_| invalid("extent exceeds u32"))
}

/// # Errors
/// Rejects empty or oversized decoded pages and codec failures.
pub fn encode_frame(
    kind: Kind,
    ordinal: u32,
    page: &[u8],
    policy: &CompressionPolicy,
) -> MidgeResult<Vec<u8>> {
    let mut output = Vec::new();
    write_frame(&mut output, kind, ordinal, page, policy)?;
    Ok(output)
}

// A raw payload can go straight from the block buffer to the file. Compute
// the same CRC over the header and payload without joining them in memory.
fn write_frame(
    sink: &mut impl std::io::Write,
    kind: Kind,
    ordinal: u32,
    page: &[u8],
    policy: &CompressionPolicy,
) -> MidgeResult<usize> {
    if !(1..=MAX_DECOMPRESSED_BLOCK_SIZE).contains(&page.len()) {
        return Err(MidgeError::resource_limit(
            ResourceLimitReason::OverCapacity,
            "V12 page outside decoded extent limit".into(),
        ));
    }
    let compressed = match policy {
        CompressionPolicy::None | CompressionPolicy::Fixed(CompressionAlgo::None) => None,
        _ => Some(compress_block(page, policy)?),
    };
    let (payload, codec) = match &compressed {
        Some((bytes, codec)) if bytes.len() < page.len() => (bytes.as_ref(), *codec),
        _ => (page, CompressionAlgo::None),
    };
    let mut header = [0_u8; FRAME_OVERHEAD - 4];
    let mut output = &mut header[..];
    output.put_u32_le(size(payload.len())?);
    output.put_u32_le(size(page.len())?);
    output.put_u8(kind as u8);
    output.put_u8(codec.to_u8());
    output.put_u16_le(0);
    output.put_u32_le(ordinal);
    let checksum = crc32c::crc32c_append(crc32c::crc32c(&header), payload);
    sink.write_all(&header)?;
    sink.write_all(payload)?;
    sink.write_all(&checksum.to_le_bytes())?;
    Ok(payload.len() + FRAME_OVERHEAD)
}

/// The payload cannot outlive its accounting charge.
pub struct Page {
    pub ordinal: u32,
    data: Bytes,
    pub(super) cacheable: bool,
}

struct Decoded {
    data: Bytes,
    _charge: ResourceReservation,
}

impl AsRef<[u8]> for Decoded {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Page {
    #[must_use]
    pub fn data(&self) -> &[u8] {
        &self.data
    }
}

/// The caller owns the charge for the input. Root ordinals are discovered
/// from their frame headers. Every child ordinal comes from its parent.
///
/// # Errors
/// Rejects inconsistent sizes, kind, ordinal, codec, flags and checksums.
/// Refuses decoding if the read budget cannot admit the decoded extent.
pub fn decode_frame(
    bytes: &[u8],
    expected: Kind,
    ordinal: Option<u32>,
    memory: &ReadMemory,
) -> MidgeResult<Arc<Page>> {
    let mut payload = checked_payload(bytes, FRAME_OVERHEAD)?;
    let stored = payload.get_u32_le() as usize;
    let decoded = payload.get_u32_le() as usize;
    let kind = payload.get_u8();
    let codec =
        CompressionAlgo::from_u8(payload.get_u8()).ok_or_else(|| unsupported("unknown codec"))?;
    if payload.get_u16_le() != 0 {
        return Err(unsupported("unknown frame flags"));
    }
    let actual = payload.get_u32_le();
    if kind != expected as u8 || ordinal.is_some_and(|value| value != actual) {
        return Err(invalid("unexpected kind or ordinal"));
    }
    if stored != payload.len()
        || stored == 0
        || stored > decoded
        || decoded > MAX_DECOMPRESSED_BLOCK_SIZE
    {
        return Err(invalid("invalid encoded or decoded extent"));
    }
    let hint = decompressed_len_hint(codec, payload)?;
    if hint.decode_limit != decoded || hint.reservation_limit != decoded {
        return Err(invalid("codec length differs from page header"));
    }
    let charge = memory.reserve(decoded, "SST V12 decoded page")?;
    let cacheable = !memory.is_borrowed(&charge);
    let data = decompress_block(payload, codec)?;
    if data.len() != decoded {
        return Err(invalid("incomplete codec output"));
    }
    Ok(Arc::new(Page {
        data: Bytes::from_owner(Decoded {
            data,
            _charge: charge,
        }),
        ordinal: actual,
        cacheable,
    }))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Footer {
    pub length: u64,
    pub points: Option<BlockHandle>,
    pub ranges: Option<BlockHandle>,
    pub properties: BlockHandle,
    pub table: [u8; 16],
}

fn checked_end(handle: BlockHandle, limit: u64) -> MidgeResult<u64> {
    if handle.size <= FRAME_OVERHEAD as u64
        || handle.size > (MAX_DECOMPRESSED_BLOCK_SIZE + FRAME_OVERHEAD) as u64
    {
        return Err(invalid("invalid frame size"));
    }
    handle
        .offset
        .checked_add(handle.size)
        .filter(|end| *end <= limit)
        .ok_or_else(|| invalid("frame outside table"))
}

impl Footer {
    fn validate(&self) -> MidgeResult<()> {
        if self.table == [0; 16] || (self.points.is_none() && self.ranges.is_none()) {
            return Err(invalid("missing table identity or root"));
        }
        let end = self
            .length
            .checked_sub(FOOTER_SIZE as u64)
            .ok_or_else(|| invalid("short table"))?;
        let mut previous = None;
        for handle in [self.points, self.ranges, Some(self.properties)]
            .into_iter()
            .flatten()
        {
            if previous.is_some_and(|offset| offset != handle.offset) {
                return Err(invalid("noncontiguous or aliased footer handles"));
            }
            previous = Some(checked_end(handle, end)?);
        }
        if previous != Some(end) {
            return Err(invalid("unreferenced bytes before footer"));
        }
        Ok(())
    }

    /// # Errors
    /// Refuses invalid table identities and inconsistent handles.
    pub fn encode(&self) -> MidgeResult<[u8; FOOTER_SIZE]> {
        self.validate()?;
        let mut bytes = [0; FOOTER_SIZE];
        let mut output = &mut bytes[..];
        output.put_u64_le(0);
        output.put_u64_le(self.length);
        for handle in [self.points, self.ranges, Some(self.properties)] {
            let handle = handle.unwrap_or_else(|| BlockHandle::new(0, 0));
            output.put_u64_le(handle.offset);
            output.put_u64_le(handle.size);
        }
        output.put_slice(&self.table);
        output.put_slice(MAGIC);
        output.put_u16_le(VERSION);
        output.put_u16_le(u16::try_from(FOOTER_SIZE).map_err(|_| invalid("footer size"))?);
        let crc = crc32c::crc32c(&bytes[..92]);
        bytes[92..].copy_from_slice(&crc.to_le_bytes());
        Ok(bytes)
    }

    /// # Errors
    /// Refuses a different table, format, exact size or invalid checksum.
    pub fn decode(bytes: &[u8], length: u64, table: [u8; 16]) -> MidgeResult<Self> {
        if bytes.len() != FOOTER_SIZE {
            return Err(invalid("footer extent"));
        }
        let mut payload = checked_payload(bytes, FOOTER_SIZE)?;
        let mut suffix = &bytes[88..92];
        if &bytes[80..88] != MAGIC
            || suffix.get_u16_le() != VERSION
            || usize::from(suffix.get_u16_le()) != FOOTER_SIZE
            || payload.get_u32_le() != 0
        {
            return Err(unsupported("format or required feature"));
        }
        if payload.get_u32_le() != 0 || payload.get_u64_le() != length || bytes[64..80] != table {
            return Err(invalid("reserved field, length or identity"));
        }
        let mut handle = || {
            let extent = BlockHandle::new(payload.get_u64_le(), payload.get_u64_le());
            (extent.offset != 0 || extent.size != 0).then_some(extent)
        };
        let footer = Self {
            length,
            points: handle(),
            ranges: handle(),
            properties: handle().ok_or_else(|| invalid("missing properties"))?,
            table,
        };
        footer.validate()?;
        Ok(footer)
    }
}

#[cfg(test)]
mod tests;
