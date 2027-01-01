//! SST core types and structures

use cntryl_midge_core::common::ResourceLimitReason;
#[cfg(test)]
use cntryl_midge_core::types::KeyState;
use cntryl_midge_core::types::RangeTombstone;

/// Handle to a block in SST file (offset + size)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockHandle {
    pub offset: u64,
    pub size: u64,
}

impl BlockHandle {
    #[must_use]
    pub fn new(offset: u64, size: u64) -> Self {
        Self { offset, size }
    }
}

/// Apply point-key admission limits to both endpoints and bound the complete
/// singleton range block (count, two lengths, sequence, and endpoint bytes).
pub fn validate_range_tombstone_size(
    start_len: usize,
    end_len: usize,
) -> cntryl_midge_core::common::MidgeResult<()> {
    crate::sst::encoding::validate_entry_size(start_len, 0)?;
    crate::sst::encoding::validate_entry_size(end_len, 0)?;
    let encoded_len = start_len
        .checked_add(end_len)
        .and_then(|size| size.checked_add(20));
    if encoded_len.is_none_or(|size| size > cntryl_midge_core::codec::MAX_DECOMPRESSED_BLOCK_SIZE) {
        return Err(cntryl_midge_core::common::MidgeError::resource_limit(
            ResourceLimitReason::TransactionTooLarge {
                bytes: encoded_len.unwrap_or(usize::MAX),
                limit: cntryl_midge_core::codec::MAX_DECOMPRESSED_BLOCK_SIZE,
            },
            "SST range tombstone exceeds the 64 MiB decoded block limit".to_string(),
        ));
    }
    Ok(())
}

#[must_use]
pub fn encode_range_tombstones(tombstones: &[RangeTombstone]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(
        &u32::try_from(tombstones.len())
            .unwrap_or(u32::MAX)
            .to_le_bytes(),
    );

    for tombstone in tombstones {
        buf.extend_from_slice(
            &u32::try_from(tombstone.start.len())
                .unwrap_or(u32::MAX)
                .to_le_bytes(),
        );
        buf.extend_from_slice(&tombstone.start);
        buf.extend_from_slice(
            &u32::try_from(tombstone.end.len())
                .unwrap_or(u32::MAX)
                .to_le_bytes(),
        );
        buf.extend_from_slice(&tombstone.end);
        buf.extend_from_slice(&tombstone.seq.to_le_bytes());
    }

    buf
}

/// Bytes that decoding `data` allocates: one entry per tombstone and a copy of
/// every bound. The decoder rejects a count that the bytes cannot hold.
pub(crate) fn range_tombstone_memory_bound(data: &[u8]) -> usize {
    let count = data.first_chunk::<4>().map_or(0, |count| {
        usize::try_from(u32::from_le_bytes(*count)).unwrap_or(usize::MAX)
    });
    count
        .min(data.len() / 16)
        .saturating_mul(std::mem::size_of::<RangeTombstone>())
        .saturating_add(data.len())
}

/// One encoded tombstone, borrowed from its block.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RangeTombstoneRef<'a> {
    pub start: &'a [u8],
    pub end: &'a [u8],
    pub seq: u64,
}

impl<'a> From<&'a RangeTombstone> for RangeTombstoneRef<'a> {
    fn from(tombstone: &'a RangeTombstone) -> Self {
        Self {
            start: &tombstone.start,
            end: &tombstone.end,
            seq: tombstone.seq,
        }
    }
}

/// Decode serialized range tombstones.
///
/// # Errors
///
/// Returns `MidgeError::Corruption` when the encoded tombstone block is truncated.
pub fn decode_range_tombstones(
    data: &[u8],
) -> cntryl_midge_core::common::MidgeResult<Vec<RangeTombstone>> {
    let mut tombstones = Vec::with_capacity(range_tombstone_count(data)?);
    visit_range_tombstones(data, |tombstone| {
        tombstones.push(RangeTombstone::new(
            tombstone.start.to_vec(),
            tombstone.end.to_vec(),
            tombstone.seq,
        ));
    })?;
    Ok(tombstones)
}

/// The declared entry count, refused when the block cannot hold that many.
fn range_tombstone_count(data: &[u8]) -> cntryl_midge_core::common::MidgeResult<usize> {
    if data.len() < 4 {
        return Err(cntryl_midge_core::common::MidgeError::Corruption(
            "Range tombstone block too short".into(),
        ));
    }
    let count = usize::try_from(read_range_tombstone_u32(
        data,
        &mut 0,
        "Range tombstone count truncated",
    )?)
    .map_err(|_| {
        cntryl_midge_core::common::MidgeError::Corruption("Range tombstone count overflow".into())
    })?;
    if count > (data.len() - 4) / 16 {
        return Err(cntryl_midge_core::common::MidgeError::Corruption(
            "Range tombstone count exceeds remaining bytes".into(),
        ));
    }
    Ok(count)
}

/// Validate and visit every tombstone without copying its bounds. A caller
/// must discard what it collected when this returns an error.
pub(crate) fn visit_range_tombstones<'a>(
    data: &'a [u8],
    mut visit: impl FnMut(RangeTombstoneRef<'a>),
) -> cntryl_midge_core::common::MidgeResult<()> {
    let count = range_tombstone_count(data)?;
    let mut offset = 4;
    for _ in 0..count {
        let start = read_range_tombstone_bound(
            data,
            &mut offset,
            "Range tombstone start length truncated",
            "Range tombstone start bytes truncated",
        )?;
        let end = read_range_tombstone_bound(
            data,
            &mut offset,
            "Range tombstone end length truncated",
            "Range tombstone end bytes truncated",
        )?;
        let seq =
            read_range_tombstone_u64(data, &mut offset, "Range tombstone sequence truncated")?;
        visit(RangeTombstoneRef { start, end, seq });
    }
    Ok(())
}

fn read_range_tombstone_bound<'a>(
    data: &'a [u8],
    offset: &mut usize,
    length_message: &str,
    bytes_message: &str,
) -> cntryl_midge_core::common::MidgeResult<&'a [u8]> {
    let len =
        usize::try_from(read_range_tombstone_u32(data, offset, length_message)?).map_err(|_| {
            cntryl_midge_core::common::MidgeError::Corruption(format!(
                "{length_message}: length overflow"
            ))
        })?;
    read_range_tombstone_slice(data, offset, len, bytes_message)
}

fn read_range_tombstone_slice<'a>(
    data: &'a [u8],
    offset: &mut usize,
    len: usize,
    message: &str,
) -> cntryl_midge_core::common::MidgeResult<&'a [u8]> {
    let end = offset.checked_add(len).ok_or_else(|| {
        cntryl_midge_core::common::MidgeError::Corruption(format!("{message}: offset overflow"))
    })?;
    if end > data.len() {
        return Err(cntryl_midge_core::common::MidgeError::Corruption(
            message.into(),
        ));
    }
    let slice = &data[*offset..end];
    *offset = end;
    Ok(slice)
}

fn read_range_tombstone_u32(
    data: &[u8],
    offset: &mut usize,
    message: &str,
) -> cntryl_midge_core::common::MidgeResult<u32> {
    let bytes = read_range_tombstone_slice(data, offset, 4, message)?;
    Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

fn read_range_tombstone_u64(
    data: &[u8],
    offset: &mut usize,
    message: &str,
) -> cntryl_midge_core::common::MidgeResult<u64> {
    let bytes = read_range_tombstone_slice(data, offset, 8, message)?;
    Ok(u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use cntryl_midge_core::types::EntryType;

    // =========== BlockHandle Tests ===========

    #[test]
    fn should_create_block_handle_with_zero_offset() {
        // Arrange
        // (no setup)

        // Act
        let handle = BlockHandle::new(0, 100);

        // Assert
        assert_eq!(handle.offset, 0);
        assert_eq!(handle.size, 100);
    }

    #[test]
    fn should_create_block_handle_with_large_offset() {
        // Arrange
        // (no setup)

        // Act
        let handle = BlockHandle::new(u64::MAX - 1000, 500);

        // Assert
        assert_eq!(handle.offset, u64::MAX - 1000);
        assert_eq!(handle.size, 500);
    }

    #[test]
    fn should_create_block_handle_with_max_size() {
        // Arrange
        // (no setup)

        // Act
        let handle = BlockHandle::new(1000, u64::MAX);

        // Assert
        assert_eq!(handle.size, u64::MAX);
    }

    #[test]
    fn should_block_handle_equality() {
        // Arrange
        let h1 = BlockHandle::new(100, 200);
        let h2 = BlockHandle::new(100, 200);

        // Act
        // (none)

        // Assert
        assert_eq!(h1, h2);
    }

    #[test]
    fn should_block_handle_inequality_on_offset() {
        // Arrange
        let h1 = BlockHandle::new(100, 200);
        let h2 = BlockHandle::new(101, 200);

        // Act
        // (none)

        // Assert
        assert_ne!(h1, h2);
    }

    #[test]
    fn should_block_handle_inequality_on_size() {
        // Arrange
        let h1 = BlockHandle::new(100, 200);
        let h2 = BlockHandle::new(100, 201);

        // Act
        // (none)

        // Assert
        assert_ne!(h1, h2);
    }

    #[test]
    fn should_block_handle_clone() {
        // Arrange
        let h1 = BlockHandle::new(100, 200);

        // Act
        let h2 = h1;

        // Assert
        assert_eq!(h1, h2);
    }

    // =========== RangeTombstone Tests ===========

    #[test]
    fn should_create_range_tombstone() {
        // Arrange
        // (no setup)

        // Act
        let rt = RangeTombstone::new(b"start".to_vec(), b"end".to_vec(), 100);

        // Assert
        assert_eq!(rt.start, b"start");
        assert_eq!(rt.end, b"end");
        assert_eq!(rt.seq, 100);
    }

    #[test]
    fn should_range_tombstone_cover_key_within_range() {
        // Arrange
        let rt = RangeTombstone::new(b"a".to_vec(), b"z".to_vec(), 10);

        // Act
        // Assert
        assert!(rt.covers(b"m"));
    }

    #[test]
    fn should_range_tombstone_cover_start_boundary() {
        // Arrange
        let rt = RangeTombstone::new(b"a".to_vec(), b"z".to_vec(), 10);

        // Act
        // (none)

        // Assert - Start is inclusive
        assert!(rt.covers(b"a"));
    }

    #[test]
    fn should_range_tombstone_not_cover_end_boundary() {
        // Arrange
        let rt = RangeTombstone::new(b"a".to_vec(), b"z".to_vec(), 10);

        // Act
        // (none)

        // Assert - End is exclusive
        assert!(!rt.covers(b"z"));
    }

    #[test]
    fn should_range_tombstone_not_cover_key_below_start() {
        // Arrange
        let rt = RangeTombstone::new(b"a".to_vec(), b"z".to_vec(), 10);

        // Act
        // (none)

        // Assert
        assert!(!rt.covers(b"0"));
    }

    #[test]
    fn should_range_tombstone_not_cover_key_above_end() {
        // Arrange
        let rt = RangeTombstone::new(b"a".to_vec(), b"z".to_vec(), 10);

        // Act
        // (none)

        // Assert
        assert!(!rt.covers(b"zz"));
    }

    #[test]
    fn should_range_tombstone_with_empty_range() {
        // Arrange
        let rt = RangeTombstone::new(b"a".to_vec(), b"a".to_vec(), 10);

        // Act
        // (none)

        // Assert - [a, a) is empty
        assert!(!rt.covers(b"a"));
    }

    #[test]
    fn should_range_tombstone_with_binary_keys() {
        // Arrange
        let rt = RangeTombstone::new(vec![0u8, 100u8], vec![255u8], 5);

        // Act
        // (none)

        // Assert
        assert!(rt.covers(&[0u8, 200u8]));
        assert!(!rt.covers(&[255u8]));
    }

    #[test]
    fn should_range_tombstone_single_key_range() {
        // Arrange
        let rt = RangeTombstone::new(b"key".to_vec(), b"kez".to_vec(), 1);

        // Act
        // (none)

        // Assert
        assert!(rt.covers(b"key"));
        assert!(rt.covers(b"key_data"));
        assert!(!rt.covers(b"kez"));
    }

    #[test]
    fn should_range_tombstone_clone() {
        // Arrange
        let rt1 = RangeTombstone::new(b"a".to_vec(), b"z".to_vec(), 10);

        // Act
        let rt2 = rt1.clone();

        // Assert
        assert_eq!(rt1.start, rt2.start);
        assert_eq!(rt1.end, rt2.end);
        assert_eq!(rt1.seq, rt2.seq);
    }

    #[test]
    fn should_reject_declared_range_tombstone_count_larger_than_remaining_bytes() {
        // Arrange
        let encoded = u32::MAX.to_le_bytes();

        // Act
        let result = decode_range_tombstones(&encoded);

        // Assert
        assert!(matches!(
            result,
            Err(cntryl_midge_core::common::MidgeError::Corruption(_))
        ));
    }

    #[test]
    fn should_reject_a_range_tombstone_block_when_it_is_truncated_at_any_byte() {
        // Arrange
        let encoded = encode_range_tombstones(&[
            RangeTombstone::new(b"a".to_vec(), b"c".to_vec(), 1),
            RangeTombstone::new(b"m".to_vec(), b"z".to_vec(), 2),
        ]);

        // Act
        let results: Vec<_> = (0..encoded.len())
            .map(|len| visit_range_tombstones(&encoded[..len], |_| {}))
            .collect();

        // Assert
        for result in results {
            assert!(matches!(
                result,
                Err(cntryl_midge_core::common::MidgeError::Corruption(_))
            ));
        }
    }

    // =========== KeyState Tests ===========

    #[test]
    fn should_create_key_state_absent() {
        // Arrange
        // (no setup)

        // Act
        let state = KeyState::Absent;

        // Assert
        assert!(matches!(state, KeyState::Absent), "expected Absent state");
    }

    #[test]
    fn should_create_key_state_tombstone() {
        // Arrange
        // (no setup)

        // Act
        let state = KeyState::Tombstone(100);

        // Assert
        assert!(
            matches!(state, KeyState::Tombstone(100)),
            "expected Tombstone(100)"
        );
    }

    #[test]
    fn should_create_key_state_value() {
        // Arrange
        // (no setup)

        // Act
        let state = KeyState::Value(Bytes::from("val"), 100, Some(500), EntryType::Put);

        // Assert
        assert!(
            matches!(state, KeyState::Value(_, 100, Some(500), EntryType::Put)),
            "expected Value state with correct fields"
        );
    }

    #[test]
    fn should_format_key_state_absent() {
        // Arrange
        let state = KeyState::Absent;

        // Act
        let formatted = format!("{state}");

        // Assert
        assert_eq!(formatted, "Absent");
    }

    #[test]
    fn should_format_key_state_tombstone() {
        // Arrange
        let state = KeyState::Tombstone(42);

        // Act
        let formatted = format!("{state}");

        // Assert
        assert!(formatted.contains("Tombstone"));
        assert!(formatted.contains("42"));
    }

    #[test]
    fn should_format_key_state_value() {
        // Arrange
        let state = KeyState::Value(Bytes::from("val"), 100, Some(500), EntryType::Put);

        // Act
        let formatted = format!("{state}");

        // Assert
        assert!(formatted.contains("Value"));
        assert!(formatted.contains("100"));
    }

    #[test]
    fn should_key_state_clone() {
        // Arrange
        let state1 = KeyState::Value(Bytes::from("val"), 100, Some(500), EntryType::Put);

        // Act
        let state2 = state1.clone();

        // Assert
        assert_eq!(state1.clone(), state2, "cloned state should be equal");
    }

    #[test]
    fn should_key_state_value_with_zero_expiration() {
        // Arrange
        // (no setup)

        // Act
        let state = KeyState::Value(Bytes::from("val"), 1, Some(0), EntryType::Put);

        // Assert
        assert!(
            matches!(state, KeyState::Value(_, _, Some(0), _)),
            "expected Value state with zero expiration"
        );
    }

    #[test]
    fn should_key_state_value_with_max_sequence() {
        // Arrange
        // (no setup)

        // Act
        let state = KeyState::Value(Bytes::from("val"), u64::MAX, None, EntryType::Put);

        // Assert
        assert!(
            matches!(state, KeyState::Value(_, u64::MAX, None, _)),
            "expected Value state with max sequence"
        );
    }

    #[test]
    fn should_key_state_tombstone_with_zero_sequence() {
        // Arrange
        // (no setup)

        // Act
        let state = KeyState::Tombstone(0);

        // Assert
        assert!(
            matches!(state, KeyState::Tombstone(0)),
            "expected Tombstone(0)"
        );
    }
}
