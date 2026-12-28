use super::{
    invalid, records::Chunks, Header, Link, Prefix, Progress, Root, Summary, Transaction, HEADER,
};
use crate::wal::{
    encoding::TxnBatchRecord,
    frame::{decode_frame_header, verify_frame_crc, WAL_FRAME_HEADER_LEN, WAL_MAX_RECORD_LEN},
};
use bytes::Bytes;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use sha2::{Digest, Sha256};
use std::io::{Read, Seek};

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

    fn next(&mut self, limit: usize) -> MidgeResult<Bytes> {
        let mut header = [0; WAL_FRAME_HEADER_LEN];
        self.take(&mut header)?;
        let (length, crc) = decode_frame_header(&header)?;
        if length == 0 || length > limit || length as u64 > self.remaining {
            return Err(invalid("invalid WAL frame extent"));
        }
        let mut payload = vec![0; length];
        self.take(&mut payload)?;
        verify_frame_crc(&payload, crc)?;
        Ok(Bytes::from(payload))
    }
}

fn scan<R: Read + Seek>(
    source: &mut R,
    root: &Root,
    prefix: Prefix,
    previous: Option<Link>,
    mut visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
) -> MidgeResult<Summary> {
    source.rewind().map_err(MidgeError::Io)?;
    let mut frames = Frames {
        source,
        remaining: prefix.end,
        hash: Sha256::new(),
    };
    Header::decode(&frames.next(HEADER)?)?.validate(root, prefix.segment, previous)?;
    let mut progress = Progress::new(previous, root.sequence_limit);
    while frames.remaining > 0 {
        let first = frames.next(WAL_MAX_RECORD_LEN)?;
        let txn = Chunks::transaction(&first)?;
        let mut chunks = Chunks::new(txn, progress.admit(txn)?);
        chunks.decode(first, &mut visit)?;
        while !chunks.complete() {
            chunks.decode(frames.next(WAL_MAX_RECORD_LEN)?, &mut visit)?;
        }
        progress.commit(txn);
    }
    if frames.hash.finalize()[..] != prefix.digest {
        return Err(invalid("WAL selection digest mismatch"));
    }
    Ok(progress.summary(prefix))
}

impl Root {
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
