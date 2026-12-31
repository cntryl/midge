//! Runs single decoders that point lookups use, without building a whole
//! table around them: for fuzz targets and decode benchmarks.

use super::directory::Directory;
use super::{Page, Reader, FOOTER_SIZE};
use crate::sst::bloom::reader::BloomView;
use crate::sst::rows::merge_point_run;
use bytes::Bytes;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_core::io::{FsError, FsResult, ReadFile};
use cntryl_midge_core::types::KeyState;

/// Parse one point or range index page and probe it.
///
/// # Errors
/// Returns the production validator's error for a malformed page.
pub fn validate_index(data: &[u8], points: bool) -> MidgeResult<()> {
    let page = Page {
        ordinal: u32::MAX,
        data: Bytes::copy_from_slice(data),
        cacheable: false,
    };
    let directory = Directory::parse(&page, u64::MAX, points)?;
    let mut scratch = Vec::new();
    for index in 0..directory.count {
        if points {
            directory.point(index, &mut scratch)?;
        } else {
            directory.range(index)?;
        }
    }
    if points {
        for target in [b"".as_slice(), &data[..data.len().min(32)]] {
            let _ = directory.seek_point(target, u64::MAX, &mut scratch)?;
        }
    }
    Ok(())
}

/// Parse a page filter and probe it with `key`.
///
/// # Errors
/// Returns corruption for a malformed filter.
pub fn validate_filter(data: &[u8], key: &[u8]) -> MidgeResult<()> {
    let _ = BloomView::parse(data)?.contains(key);
    Ok(())
}

/// Find `key` at `snapshot` in one decoded data page, returning the state and
/// the entries decoded to reach it.
///
/// # Errors
/// Returns corruption for a malformed page or conflicting versions.
pub fn point_in_page(page: &Bytes, key: &[u8], snapshot: u64) -> MidgeResult<(KeyState, u64)> {
    let mut state = KeyState::Absent;
    let (decoded, _) = merge_point_run(page, key, snapshot, &mut state, None)?;
    Ok((state, decoded))
}

struct Borrowed(Bytes);

impl ReadFile for Borrowed {
    fn len(&self) -> FsResult<u64> {
        Ok(self.0.len() as u64)
    }

    fn read_at(&self, offset: u64, len: u64) -> FsResult<Bytes> {
        let start = usize::try_from(offset).ok();
        let end = offset
            .checked_add(len)
            .and_then(|end| usize::try_from(end).ok())
            .filter(|end| *end <= self.0.len());
        match (start, end) {
            (Some(start), Some(end)) if start <= end => Ok(self.0.slice(start..end)),
            _ => Err(FsError::Corruption("read outside table".into())),
        }
    }
}

/// Open and verify `data` as a whole table. The expected identity is taken
/// from the footer so that mutated inputs reach the checks behind it.
///
/// # Errors
/// Returns the production reader's error for anything but a valid table.
pub fn validate_table(data: &[u8]) -> MidgeResult<()> {
    let identity = data
        .len()
        .checked_sub(FOOTER_SIZE)
        .and_then(|footer| data.get(footer + 64..footer + 80))
        .and_then(|bytes| <[u8; 16]>::try_from(bytes).ok())
        .unwrap_or_default();
    let file = Borrowed(Bytes::copy_from_slice(data));
    let memory = ResourceBudget::new(16 * 1024 * 1024);
    Reader::open(Box::new(file), identity, 0, memory.into())?.verify()
}
