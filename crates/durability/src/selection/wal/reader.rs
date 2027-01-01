use super::{
    invalid, records::Chunks, Header, Link, Prefix, Progress, Root, Summary, Transaction, HEADER,
};
use crate::wal::{
    encoding::TxnBatchRecord,
    frame::{decode_frame_header, verify_frame_crc, WAL_FRAME_HEADER_LEN, WAL_MAX_RECORD_LEN},
};
use bytes::Bytes;
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use sha2::{Digest, Sha256};
use std::io::{Read, Seek};

/// Independently checked WAL evidence. A raw operation says nothing about
/// current visibility, later overwrites, expiry, or a subsequent family drop.
#[derive(Debug)]
pub struct RawRecord {
    pub database: super::Identity,
    pub selected: Prefix,
    pub transaction: Transaction,
    pub record: TxnBatchRecord,
}

/// A damaged suffix is omitted from its first transaction boundary. A digest
/// mismatch alone cannot locate a bad byte, even with valid transaction frames.
#[derive(Debug)]
#[must_use]
pub struct SalvageReport {
    pub omitted: std::ops::Range<u64>,
    pub damage: Option<MidgeError>,
}

struct Frames<'a, R> {
    source: &'a mut R,
    remaining: u64,
    hash: Sha256,
}

impl<R: Read> Frames<'_, R> {
    fn take(&mut self, buf: &mut [u8]) -> MidgeResult<()> {
        self.remaining = self
            .remaining
            .checked_sub(buf.len() as u64)
            .ok_or_else(|| invalid("frame exceeds selected WAL prefix"))?;
        self.source.read_exact(buf).map_err(|e| match e.kind() {
            std::io::ErrorKind::UnexpectedEof => invalid("truncated selected WAL"),
            _ => MidgeError::Io(e),
        })?;
        self.hash.update(&*buf);
        Ok(())
    }

    fn next(&mut self, limit: usize, workspace: usize) -> MidgeResult<Bytes> {
        let mut header = [0; WAL_FRAME_HEADER_LEN];
        self.take(&mut header)?;
        let (length, crc) = decode_frame_header(&header)?;
        if length == 0 || length > limit || length as u64 > self.remaining {
            return Err(invalid("invalid WAL frame extent"));
        }
        if length > workspace {
            return Err(MidgeError::resource_limit(
                ResourceLimitReason::OverCapacity,
                "selected WAL frame exceeds the recovery decoder limit".into(),
            ));
        }
        let mut payload = vec![0; length];
        self.take(&mut payload)?;
        verify_frame_crc(&payload, crc)?;
        Ok(Bytes::from(payload))
    }

    fn transaction(
        &mut self,
        progress: &mut Progress,
        max_frame_bytes: usize,
        mut visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
    ) -> MidgeResult<()> {
        let mut frame = self.next(WAL_MAX_RECORD_LEN, max_frame_bytes)?;
        let txn = Chunks::transaction(&frame)?;
        let mut chunks = Chunks::new(txn, progress.admit(txn)?);
        loop {
            chunks.decode(
                frame,
                max_frame_bytes,
                || self.next(super::records::TRAILER, max_frame_bytes),
                &mut visit,
            )?;
            if chunks.complete() {
                break;
            }
            frame = self.next(WAL_MAX_RECORD_LEN, max_frame_bytes)?;
        }
        progress.commit(txn);
        Ok(())
    }
}

fn open<'a, R: Read>(
    source: &'a mut R,
    root: &Root,
    prefix: Prefix,
    previous: Option<Link>,
) -> MidgeResult<Frames<'a, R>> {
    let mut frames = Frames {
        source,
        remaining: prefix.end,
        hash: Sha256::new(),
    };
    Header::decode(&frames.next(HEADER, HEADER)?)?.validate(root, prefix.segment, previous)?;
    Ok(frames)
}

fn scan<R: Read + Seek>(
    source: &mut R,
    root: &Root,
    prefix: Prefix,
    previous: Option<Link>,
    visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
) -> MidgeResult<Summary> {
    source.rewind().map_err(MidgeError::Io)?;
    scan_stream(source, root, prefix, previous, WAL_MAX_RECORD_LEN, visit)
}

pub(in crate::selection) fn scan_stream<R: Read>(
    source: &mut R,
    root: &Root,
    prefix: Prefix,
    previous: Option<Link>,
    max_frame_bytes: usize,
    mut visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
) -> MidgeResult<Summary> {
    let mut frames = open(source, root, prefix, previous)?;
    let mut progress = Progress::new(previous, root.sequence_limit);
    while frames.remaining > 0 {
        frames.transaction(&mut progress, max_frame_bytes, &mut visit)?;
    }
    if frames.hash.finalize()[..] != prefix.digest {
        return Err(invalid("WAL selection digest mismatch"));
    }
    Ok(progress.summary(prefix))
}

impl Root {
    /// Export complete raw transactions from a pinned, read-only view. Stop at
    /// the first broken transaction. Do not search for a later synchronizing
    /// marker or interpret any operation as a live row. Discard the export if
    /// the input changes or the second pass fails.
    ///
    /// # Errors
    /// Fails on an invalid selection or header, I/O errors or export failures.
    pub fn salvage_active(
        &self,
        source: &mut (impl Read + Seek),
        previous: Option<Link>,
        export: impl FnMut(RawRecord) -> MidgeResult<()>,
    ) -> MidgeResult<SalvageReport> {
        self.validate()?;
        let selected = self.active.ok_or_else(|| invalid("no active WAL"))?;
        self.salvage_prefix(source, selected, previous, export)
    }

    pub(in crate::selection) fn salvage_prefix(
        &self,
        source: &mut (impl Read + Seek),
        selected: Prefix,
        previous: Option<Link>,
        mut export: impl FnMut(RawRecord) -> MidgeResult<()>,
    ) -> MidgeResult<SalvageReport> {
        source.rewind().map_err(MidgeError::Io)?;
        let mut frames = open(source, self, selected, previous)?;
        let mut progress = Progress::new(previous, self.sequence_limit);
        let (verified, damage) = loop {
            let end = selected.end - frames.remaining;
            let before = frames.hash.clone();
            if frames.remaining == 0 {
                if before.finalize()[..] != selected.digest {
                    // All transaction frames pass individually, so there is
                    // no trustworthy boundary before the unexpected bytes.
                    return Ok(SalvageReport {
                        omitted: 0..selected.end,
                        damage: Some(invalid("WAL selection digest mismatch")),
                    });
                }
                break (selected, None);
            }
            match frames.transaction(&mut progress, WAL_MAX_RECORD_LEN, |_, _| Ok(())) {
                Ok(()) => {}
                Err(error @ MidgeError::Corruption(_)) => {
                    break (
                        Prefix {
                            end,
                            digest: before.finalize().into(),
                            ..selected
                        },
                        Some(error),
                    );
                }
                Err(error) => return Err(error),
            }
        };
        scan(source, self, verified, previous, |transaction, record| {
            export(RawRecord {
                database: self.database,
                selected,
                transaction,
                record,
            })
        })?;
        Ok(SalvageReport {
            omitted: verified.end..selected.end,
            damage,
        })
    }

    /// Verify the entire selected prefix before replaying it from the same
    /// pinned file. The caller holds the immutable read view across both passes
    /// and discards staged recovery state on any error.
    ///
    /// # Errors
    /// Rejects damaged or incomplete transactions, changed history, a missing
    /// active segment and I/O or application failures.
    pub fn replay_active(
        &self,
        source: &mut (impl Read + Seek),
        previous: Option<Link>,
        visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
    ) -> MidgeResult<Summary> {
        self.validate()?;
        let prefix = self.active.ok_or_else(|| invalid("no active WAL"))?;
        scan(source, self, prefix, previous, |_, _| Ok(()))?;
        scan(source, self, prefix, previous, visit)
    }
}
