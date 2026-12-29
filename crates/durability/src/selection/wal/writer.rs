use super::{invalid, records::Chunks, Header, Link, Prefix, Progress, Root, Summary, Transaction};
use crate::wal::{encoding::TxnBatchRecord, frame::append_frame};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use sha2::{Digest, Sha256};
use std::io::Write;

/// The caller supplies a newly created unshared segment and owns all syncs.
/// A failed append poisons this handle. The preceding published prefix remains
/// readable and the caller must rotate before submitting more transactions.
pub struct SegmentWriter<W> {
    dst: W,
    segment: u64,
    end: u64,
    hash: Sha256,
    progress: Progress,
    failed: bool,
}

impl SegmentWriter<cntryl_midge_core::io::stream::FileWriter> {
    /// The journal holds the writer lease through both append and rollback.
    /// Preserve every prior flushed group, including any buffered commits.
    /// Neither a successful rollback nor a failed one unpoisons the writer.
    pub(in crate::selection) fn append_and_flush(
        &mut self,
        append: impl FnOnce(&mut Self) -> MidgeResult<()>,
    ) -> MidgeResult<()> {
        let start = self.end;
        if let Err(error) = append(self).and_then(|()| self.flush()) {
            self.failed = true;
            self.dst
                .rollback_append(start)
                .and_then(|()| self.dst.sync(cntryl_midge_core::io::Durability::Durable))
                .map_err(|rollback| {
                    MidgeError::RecoveryFailed(format!(
                        "WAL append failed ({error}), rollback failed ({rollback})"
                    ))
                })?;
            return Err(error);
        }
        Ok(())
    }
}

impl<W: Write> SegmentWriter<W> {
    pub(in crate::selection) fn is_empty(&self) -> bool {
        !self.failed && self.progress.maxima.is_empty()
    }

    pub(in crate::selection) fn last_sequence(&self) -> u64 {
        self.progress.last
    }

    pub(in crate::selection) fn append_unit(
        &mut self,
        unit: &crate::wal::sequenced::SequencedWalUnit,
        frame: &mut Vec<u8>,
    ) -> MidgeResult<()> {
        if self.failed {
            return Err(invalid("interrupted WAL append"));
        }
        self.failed = true;
        let txn = Transaction::from(unit);
        let mut state = Chunks::new(txn, self.progress.admit(txn)?);
        frame.clear();
        state.encode_views(
            crate::wal::encoding::txn_batch_views(&unit.operations),
            frame,
        )?;
        if !state.complete() {
            return Err(invalid("unfinished WAL transaction"));
        }
        self.write_frame(frame)?;
        self.progress.commit(txn);
        self.failed = false;
        Ok(())
    }
    pub(in crate::selection) fn extend_limit(&mut self, selected: &Root) {
        self.progress.limit = selected.sequence_limit;
    }

    /// Start a segment using the limits of a durable reservation.
    ///
    /// # Errors
    /// Refuses out-of-range IDs, invalid links or header write failures.
    pub fn start(
        dst: W,
        reservation: &Root,
        segment: u64,
        previous: Option<Link>,
    ) -> MidgeResult<Self> {
        reservation.validate()?;
        let header = Header::new(reservation, segment, previous);
        header.validate(reservation, segment, previous)?;
        let mut writer = Self {
            dst,
            segment,
            end: 0,
            hash: Sha256::new(),
            progress: Progress::new(previous, reservation.sequence_limit),
            failed: false,
        };
        let mut frame = Vec::new();
        append_frame(&mut frame, &header.encode())?;
        writer.write_frame(&frame)?;
        Ok(writer)
    }

    fn write_frame(&mut self, frame: &[u8]) -> MidgeResult<()> {
        let end = self
            .end
            .checked_add(frame.len() as u64)
            .ok_or_else(|| invalid("WAL offset overflow"))?;
        if self.end != 0 {
            cntryl_midge_core::failpoints::fail_point!(
                "midge::wal::partial_write_then_no_space",
                |_| {
                    self.dst
                        .write_all(&frame[..frame.len() / 2])
                        .map_err(MidgeError::Io)?;
                    self.dst.flush().map_err(MidgeError::Io)?;
                    Err(MidgeError::NoSpace("after partial WAL frame write".into()))
                }
            );
        }
        self.dst.write_all(frame).map_err(MidgeError::Io)?;
        self.end = end;
        self.hash.update(frame);
        Ok(())
    }

    /// Append an entire resident batch or pull spilled chunks one at a time.
    ///
    /// # Errors
    /// Refuses invalid rows, partial transactions, unreserved sequences and
    /// any further use after an interrupted append.
    pub fn append<C: AsRef<[TxnBatchRecord]>>(
        &mut self,
        txn: Transaction,
        chunks: impl IntoIterator<Item = MidgeResult<C>>,
    ) -> MidgeResult<()> {
        if self.failed {
            return Err(invalid("interrupted WAL append"));
        }
        self.failed = true;
        let mut state = Chunks::new(txn, self.progress.admit(txn)?);
        let mut frame = Vec::new();
        for chunk in chunks {
            let chunk = chunk?;
            frame.clear();
            state.encode(chunk.as_ref(), &mut frame)?;
            // TX12 stores its commit digest in the final chunk. Expose the
            // preceding chunks to crash tests before that frame is written.
            #[cfg(feature = "failpoints")]
            if state.complete() {
                const BEFORE_COMMIT: &str =
                    "midge::wal::spilled_txn_after_ops_append_before_commit";
                if fail::list().iter().any(|(name, _)| name == BEFORE_COMMIT) {
                    self.dst.flush().map_err(MidgeError::Io)?;
                    cntryl_midge_core::failpoints::fail_point!(BEFORE_COMMIT);
                }
            }
            self.write_frame(&frame)?;
        }
        if !state.complete() {
            return Err(invalid("unfinished WAL transaction"));
        }
        self.progress.commit(txn);
        self.failed = false;
        Ok(())
    }

    /// Drain user-space buffers without a durability barrier.
    ///
    /// # Errors
    /// Fences the segment on any write failure.
    pub fn flush(&mut self) -> MidgeResult<()> {
        if self.failed {
            return Err(invalid("interrupted WAL append"));
        }
        self.failed = true;
        self.dst.flush().map_err(MidgeError::Io)?;
        self.failed = false;
        Ok(())
    }

    /// Snapshot the incremental digest. Publication requires a separate sync.
    ///
    /// # Errors
    /// Fails if an append was interrupted.
    pub fn prefix(&self) -> MidgeResult<Prefix> {
        if self.failed {
            return Err(invalid("interrupted WAL append"));
        }
        Ok(Prefix {
            segment: self.segment,
            end: self.end,
            digest: self.hash.clone().finalize().into(),
        })
    }

    /// Flush buffered writes so the caller can sync the underlying file before
    /// selecting the returned prefix. Fence the handle on any failure.
    ///
    /// # Errors
    /// Returns the sink or sync error. No proof is returned on failure.
    pub fn sync(&mut self, barrier: impl FnOnce(&mut W) -> MidgeResult<()>) -> MidgeResult<Prefix> {
        let prefix = self.prefix()?;
        self.failed = true;
        self.dst.flush().map_err(MidgeError::Io)?;
        barrier(&mut self.dst)?;
        self.failed = false;
        Ok(prefix)
    }

    pub(in crate::selection) fn summary(&self) -> MidgeResult<Summary> {
        Ok(self.progress.clone().summary(self.prefix()?))
    }

    /// Consume the writer at a transaction boundary and return the underlying
    /// sink, immutable extent and family evidence for the history entry.
    ///
    /// # Errors
    /// Fails if an append was interrupted or flushing the sink failed.
    pub fn seal(mut self) -> MidgeResult<(W, Prefix, Summary)> {
        let prefix = self.prefix()?;
        self.dst.flush().map_err(MidgeError::Io)?;
        Ok((self.dst, prefix, self.progress.summary(prefix)))
    }
}
