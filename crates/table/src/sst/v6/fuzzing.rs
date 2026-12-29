//! Runs single decoders that point lookups use, without building a whole
//! table around them: for fuzz targets and decode benchmarks.

use super::directory::Directory;
use super::Page;
use crate::sst::bloom::reader::BloomView;
use crate::sst::rows::merge_point_run;
use bytes::Bytes;
use cntryl_midge_core::common::MidgeResult;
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
