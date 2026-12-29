use cntryl_midge_core::common::{MidgeError, MidgeResult};

pub const WAL_FRAME_HEADER_LEN: usize = 8;
pub const WAL_MAX_RECORD_LEN: usize = 64 * 1024 * 1024;
/// Largest uncompressed VALUE a WAL record may carry. Replay decompresses
/// VALUE with this ceiling, so the writer must never accept more even when
/// compression shrinks the frame below [`WAL_MAX_RECORD_LEN`].
pub const WAL_MAX_VALUE_LEN: usize = cntryl_midge_core::codec::MAX_DECOMPRESSED_BLOCK_SIZE;

/// Compute the encoded WAL frame length for a payload.
///
/// # Errors
///
/// Returns `MidgeError::InvalidArgument` when `payload_len` exceeds the WAL limits.
pub fn encoded_frame_len(payload_len: usize) -> MidgeResult<usize> {
    if payload_len > WAL_MAX_RECORD_LEN {
        return Err(MidgeError::InvalidArgument(format!(
            "WAL record length exceeds max frame size ({WAL_MAX_RECORD_LEN} bytes)"
        )));
    }
    if payload_len > u32::MAX as usize {
        return Err(MidgeError::InvalidArgument(
            "WAL record length exceeds u32::MAX".into(),
        ));
    }
    Ok(WAL_FRAME_HEADER_LEN + payload_len)
}

/// The header of the frame holding `payload`: its length, then its CRC32C,
/// little-endian. The one frame layout every frame writer and the segment
/// digest share.
///
/// # Errors
///
/// Returns `MidgeError::InvalidArgument` when the payload exceeds the WAL limits.
pub(crate) fn frame_header(payload: &[u8]) -> MidgeResult<[u8; WAL_FRAME_HEADER_LEN]> {
    encoded_frame_len(payload.len())?;
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| MidgeError::InvalidArgument("WAL record length exceeds u32::MAX".into()))?;
    let mut header = [0; WAL_FRAME_HEADER_LEN];
    header[..4].copy_from_slice(&payload_len.to_le_bytes());
    header[4..].copy_from_slice(&crc32c::crc32c(payload).to_le_bytes());
    Ok(header)
}

/// Append a length-prefixed WAL frame to `dst`.
///
/// # Errors
///
/// Returns `MidgeError::InvalidArgument` when the payload exceeds the WAL limits.
pub fn append_frame(dst: &mut Vec<u8>, payload: &[u8]) -> MidgeResult<()> {
    let header = frame_header(payload)?;
    dst.reserve(header.len() + payload.len());
    dst.extend_from_slice(&header);
    dst.extend_from_slice(payload);
    Ok(())
}

/// Append a WAL frame whose payload is produced directly into `dst`.
///
/// This preserves the same frame layout as [`append_frame`] while avoiding an
/// intermediate payload allocation on write hot paths.
///
/// # Errors
///
/// Returns `MidgeError::InvalidArgument` when the encoded payload exceeds WAL
/// limits, or returns any error produced by `encode_payload`.
pub fn append_frame_encoded(
    dst: &mut Vec<u8>,
    encode_payload: impl FnOnce(&mut Vec<u8>) -> MidgeResult<()>,
) -> MidgeResult<()> {
    let frame_start = dst.len();
    dst.extend_from_slice(&[0; WAL_FRAME_HEADER_LEN]);
    let payload_start = dst.len();

    if let Err(error) = encode_payload(dst) {
        dst.truncate(frame_start);
        return Err(error);
    }

    match frame_header(&dst[payload_start..]) {
        Ok(header) => {
            dst[frame_start..payload_start].copy_from_slice(&header);
            Ok(())
        }
        Err(error) => {
            dst.truncate(frame_start);
            Err(error)
        }
    }
}

/// Decode the fixed-size WAL frame header.
///
/// # Errors
///
/// Returns `MidgeError::Corruption` when the header is malformed or declares
/// an oversized payload.
pub fn decode_frame_header(header: &[u8]) -> MidgeResult<(usize, u32)> {
    if header.len() != WAL_FRAME_HEADER_LEN {
        return Err(MidgeError::Corruption(format!(
            "bad WAL frame header length: expected {}, got {}",
            WAL_FRAME_HEADER_LEN,
            header.len()
        )));
    }

    let mut len_buf = [0u8; 4];
    len_buf.copy_from_slice(&header[..4]);
    let payload_len = u32::from_le_bytes(len_buf) as usize;
    if payload_len > WAL_MAX_RECORD_LEN {
        return Err(MidgeError::Corruption(format!(
            "WAL record too large (len={payload_len}, max={WAL_MAX_RECORD_LEN})"
        )));
    }

    let mut crc_buf = [0u8; 4];
    crc_buf.copy_from_slice(&header[4..8]);
    let expected_crc = u32::from_le_bytes(crc_buf);

    Ok((payload_len, expected_crc))
}

/// Verify the CRC32C of a WAL frame payload.
///
/// # Errors
///
/// Returns `MidgeError::Corruption` when the CRC does not match.
pub fn verify_frame_crc(payload: &[u8], expected_crc: u32) -> MidgeResult<()> {
    let actual_crc = crc32c::crc32c(payload);
    if actual_crc != expected_crc {
        return Err(MidgeError::Corruption(format!(
            "WAL frame CRC mismatch: expected {expected_crc:#010x}, got {actual_crc:#010x}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn should_reject_frame_header_given_declared_length_one_byte_over_wal_max_record_len() {
        // Arrange
        let declared_len = u32::try_from(WAL_MAX_RECORD_LEN + 1)
            .expect("WAL maximum plus one fits the encoded length field");
        let mut header = [0_u8; WAL_FRAME_HEADER_LEN];
        header[..4].copy_from_slice(&declared_len.to_le_bytes());

        // Act
        let result = decode_frame_header(&header);

        // Assert
        assert!(matches!(result, Err(MidgeError::Corruption(_))));
    }

    proptest! {
        #[test]
        fn should_roundtrip_arbitrary_payloads(payload in proptest::collection::vec(any::<u8>(), 0..8192)) {
            // Arrange
            let mut buf = Vec::new();

            // Act
            append_frame(&mut buf, &payload)?;

            // Assert
            prop_assert_eq!(buf.len(), WAL_FRAME_HEADER_LEN + payload.len());

            let (payload_len, expected_crc) = decode_frame_header(&buf[..WAL_FRAME_HEADER_LEN])?;
            prop_assert_eq!(payload_len, payload.len());
            prop_assert_eq!(&buf[WAL_FRAME_HEADER_LEN..], payload.as_slice());
            verify_frame_crc(&buf[WAL_FRAME_HEADER_LEN..], expected_crc)?;
        }

        #[test]
        fn should_match_append_frame_when_payload_is_encoded_in_place(
            prefix in proptest::collection::vec(any::<u8>(), 0..64),
            payload in proptest::collection::vec(any::<u8>(), 0..8192)
        ) {
            // Arrange
            let mut expected = prefix.clone();
            append_frame(&mut expected, &payload)?;
            let mut actual = prefix;

            // Act
            append_frame_encoded(&mut actual, |dst| {
                dst.extend_from_slice(&payload);
                Ok(())
            })?;

            // Assert
            prop_assert_eq!(actual, expected);
        }

        #[test]
        fn should_detect_crc_mismatch_after_payload_corruption(
            payload in proptest::collection::vec(any::<u8>(), 1..4096),
            flip_index in 0usize..4096
        ) {
            // Arrange
            let mut buf = Vec::new();
            append_frame(&mut buf, &payload)?;
            let (payload_len, expected_crc) = decode_frame_header(&buf[..WAL_FRAME_HEADER_LEN])?;
            prop_assert_eq!(payload_len, payload.len());

            let payload_start = WAL_FRAME_HEADER_LEN;
            let idx = payload_start + (flip_index % payload.len());
            buf[idx] ^= 0x5a;

            // Act
            let err = verify_frame_crc(&buf[payload_start..], expected_crc).unwrap_err();

            // Assert
            prop_assert!(matches!(err, MidgeError::Corruption(_)));
        }
    }
}
