//! Bounded WAL frame reads, including strict truncated-tail classification.

use super::super::{NextWalFrame, ReplayFailure, ReplayedWalFrame};
use super::StreamingReplayLimits;
use crate::wal::{encoding, frame};
use cntryl_midge_core::codec::{decompressed_len_hint, CompressionAlgo};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::FsPath;

pub(super) fn source<'a>(
    file: &'a dyn cntryl_midge_core::io::ReadFile,
    path: &'a FsPath,
    limits: StreamingReplayLimits,
) -> frame::FileFrames<'a> {
    let read_ahead = if file.has_read_ahead() {
        0
    } else {
        limits.max_frame_bytes.min(1024 * 1024)
    };
    frame::FileFrames::with_read_ahead(file, path, read_ahead)
}

pub(super) fn next_frame(
    source: &frame::FileFrames<'_>,
    path: &FsPath,
    pos: u64,
    limits: StreamingReplayLimits,
    read_ns: &mut u128,
) -> Result<NextWalFrame, ReplayFailure> {
    let before_read_ns = source.read_ns();
    let step = frame::next_frame(
        source,
        &path,
        pos,
        frame::FrameLimits {
            max_frame_bytes: Some(limits.max_frame_bytes),
            // Scan a zero-filled tail in bounded chunks; a whole-frame chunk
            // would allocate up to the WAL record limit per scan.
            zero_tail_scan_bytes: Some(limits.max_frame_bytes.min(1024 * 1024)),
        },
    );
    *read_ns = read_ns.saturating_add(source.read_ns().saturating_sub(before_read_ns));
    match step? {
        frame::FrameStep::Eof => Ok(NextWalFrame::Eof),
        frame::FrameStep::Frame { frame, next_pos }
            if crate::wal::format::segment::is_footer_payload(frame.payload()) =>
        {
            Ok(NextWalFrame::Footer { frame, next_pos })
        }
        frame::FrameStep::Frame { frame, next_pos } => {
            // Streaming replay buffers records, so reject one whose decoded
            // size would exceed the pending-transaction budget before
            // decoding it.
            let view = encoding::decode_view(frame.payload())?;
            preflight_decoded_record(&view, limits.max_pending_txn_bytes)?;
            Ok(NextWalFrame::Frame(ReplayedWalFrame {
                record: view.into_owned_from(frame.payload_bytes())?,
                verified: frame,
                next_pos,
            }))
        }
    }
}

fn preflight_decoded_record(view: &encoding::WalRecordView<'_>, limit: usize) -> MidgeResult<()> {
    let decoded = decoded_record_bound(view)?;
    if decoded > limit {
        return Err(MidgeError::ResourceLimit(format!(
            "Decoded WAL record needs {decoded} bytes, exceeding {limit}-byte replay transaction limit"
        )));
    }
    Ok(())
}

pub(super) fn decoded_record_bound(view: &encoding::WalRecordView<'_>) -> MidgeResult<usize> {
    let value_bytes = view.value.map_or(Ok(0), |value| {
        decoded_value_len_for_preflight(value, view.compression)
    })?;
    Ok(size_of::<crate::wal::WalRecord>()
        .saturating_add(view.key.len())
        .saturating_add(view.range_end.map_or(0, <[u8]>::len))
        .saturating_add(value_bytes))
}

fn decoded_value_len_for_preflight(value: &[u8], compression: Option<u8>) -> MidgeResult<usize> {
    match compression {
        None => Ok(value.len()),
        Some(code) => {
            let algo = CompressionAlgo::from_u8(code).ok_or_else(|| {
                MidgeError::Corruption(format!("Unknown WAL compression code {code}"))
            })?;
            Ok(decompressed_len_hint(algo, value)?.decode_limit)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::decoded_value_len_for_preflight;
    use cntryl_midge_core::codec::{
        compress_block, compress_wal_value, decompress_wal_value, CompressionAlgo,
        CompressionPolicy,
    };

    #[test]
    fn should_agree_with_shared_wal_codec_on_known_compressed_value_lengths() {
        // Arrange
        let values = [vec![b'r'; 512], b"structured wal value ".repeat(256)];

        for value in values {
            let (lz4, lz4_tag) = compress_wal_value(&value);
            let (zstd, zstd_algo) =
                compress_block(&value, &CompressionPolicy::Fixed(CompressionAlgo::Zstd3))
                    .expect("compress zstd test value");

            // Act
            let lz4_preflight =
                decoded_value_len_for_preflight(&lz4, lz4_tag).expect("preflight lz4 test value");
            let zstd_preflight = decoded_value_len_for_preflight(&zstd, Some(zstd_algo.to_u8()))
                .expect("preflight zstd test value");
            let lz4_decoded = decompress_wal_value(&lz4, lz4_tag).expect("decode lz4 test value");
            let zstd_decoded = decompress_wal_value(&zstd, Some(zstd_algo.to_u8()))
                .expect("decode zstd test value");

            // Assert
            assert_eq!(lz4_preflight, lz4_decoded.len());
            assert_eq!(zstd_preflight, zstd_decoded.len());
            assert_eq!(lz4_decoded.as_ref(), value.as_slice());
            assert_eq!(zstd_decoded.as_ref(), value.as_slice());
        }
    }
}
