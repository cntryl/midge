//! Engine transaction groups are validated before their first physical write.
//! A receipt names the precise prefix that the worker may select after sync.
use super::{
    invalid, successor, Identity, Journal, MidgeResult, OverlappedSync, Root, Transaction,
};
use crate::selection::{wal, Prefix};
use crate::wal::{
    append_completion::{WalAppendCompletion, WalAppendPrefix},
    sequenced::SequencedWalUnit,
    spill::{Chunks, SpillGroup},
    traits::{WalSyncCompletion, WalSyncPrefix},
};
use std::time::Instant;

const RETAINED_FRAME_BYTES: usize = 1024 * 1024;

pub struct AppendedGroup {
    database: Identity,
    owner: Identity,
    prefix: Prefix,
    completion: WalAppendCompletion,
}

impl AppendedGroup {
    #[must_use]
    pub fn completion(&self) -> WalAppendCompletion {
        self.completion
    }
}

impl Journal {
    /// Append the engine's prepared transactions without a durability barrier.
    /// The worker holds the writer-effect fence across the entire group.
    ///
    /// # Errors
    /// Rejects mismatched sequence assignments, ownership, family, size and I/O failures.
    pub fn append_sequenced(
        &mut self,
        expected: WalAppendPrefix,
        units: &[SequencedWalUnit],
    ) -> MidgeResult<AppendedGroup> {
        self.ready()?;
        let started = Instant::now();
        let root = &self.selector.selected;
        let start = self.log.prefix()?;
        if expected.writer_epoch != root.epoch
            || expected.segment_id != start.segment
            || units
                .first()
                .is_none_or(|unit| unit.begin_sequence != expected.first_sequence)
            || units
                .last()
                .is_none_or(|unit| unit.commit_sequence != expected.last_sequence)
        {
            return Err(invalid("WAL group does not match its ticket"));
        }
        let mut previous = self.log.last_sequence();
        let mut frame_bytes = 0;
        for unit in units {
            let txn = Transaction::from(unit);
            self.admit(txn)?;
            if txn.begin <= previous {
                return Err(invalid("overlapping WAL group"));
            }
            frame_bytes = frame_bytes.max(wal::check_unit(txn, unit)?);
            previous = txn.commit;
        }
        let mut last_record_offset = start.end;
        let mut frame = std::mem::take(&mut self.frame);
        frame.clear();
        frame.reserve(frame_bytes);
        let appended = self.append_under_lease(|log| {
            for unit in units {
                last_record_offset = log.prefix()?.end;
                log.append_unit(unit, &mut frame)?;
            }
            Ok(())
        });
        // A larger frame is rare and not worth holding on to.
        if frame.capacity() <= RETAINED_FRAME_BYTES {
            self.frame = frame;
        }
        appended?;
        self.receipt(expected, start, last_record_offset, started)
    }

    pub(super) fn append_spill(
        &mut self,
        spill: SpillGroup,
        chunks: Chunks,
    ) -> MidgeResult<AppendedGroup> {
        let started = Instant::now();
        let prefix = spill.prefix;
        let start = self.log.prefix()?;
        if prefix.writer_epoch != self.selector.selected.epoch || prefix.segment_id != start.segment
        {
            return Err(invalid("spill does not match its writer"));
        }
        let txn = Transaction {
            id: spill.txn_id,
            family: spill.family,
            begin: prefix.first_sequence,
            commit: prefix.last_sequence,
        };
        self.append(txn, chunks)?;
        self.receipt(prefix, start, start.end, started)
    }

    fn receipt(
        &self,
        expected: WalAppendPrefix,
        start: Prefix,
        last_record_offset: u64,
        started: Instant,
    ) -> MidgeResult<AppendedGroup> {
        let prefix = self.log.prefix()?;
        let root = &self.selector.selected;
        Ok(AppendedGroup {
            database: root.database,
            owner: root.owner,
            prefix,
            completion: WalAppendCompletion {
                prefix: expected,
                start_offset: start.end,
                last_record_offset,
                end_offset: prefix.end,
                elapsed: started.elapsed(),
            },
        })
    }

    /// Sync the file, then select exactly the admitted prefix. Sync generations
    /// and append IDs are independent. The barrier starts after the previous
    /// selection and can cover multiple appends, including buffered ones.
    ///
    /// # Errors
    /// Refuses stale, foreign and mismatched tickets. A failed barrier fences
    /// the writer and withholds its completion.
    pub fn sync_sequenced(
        &mut self,
        group: &AppendedGroup,
        ticket: WalSyncPrefix,
        publication: Identity,
    ) -> MidgeResult<WalSyncCompletion> {
        let started = Instant::now();
        let candidate = self.sync_candidate(group, ticket, publication)?;
        self.sync_selection(candidate, ticket.last_sequence)?;
        let completed_at = Instant::now();
        Ok(WalSyncCompletion {
            prefix: ticket,
            elapsed: completed_at.saturating_duration_since(started),
            completed_at,
        })
    }

    /// `sync_sequenced` with the barrier and selection left to the caller.
    pub(super) fn begin_sync(
        &mut self,
        group: &AppendedGroup,
        ticket: WalSyncPrefix,
        publication: Identity,
    ) -> MidgeResult<OverlappedSync> {
        let candidate = self.sync_candidate(group, ticket, publication)?;
        self.begin_overlap(candidate, ticket.last_sequence)
    }

    /// The ROOT that selects exactly the prefix `ticket` names.
    fn sync_candidate(
        &self,
        group: &AppendedGroup,
        ticket: WalSyncPrefix,
        publication: Identity,
    ) -> MidgeResult<Root> {
        self.ready()?;
        let current = &self.selector.selected;
        let append = group.completion.prefix;
        let active = current
            .active
            .ok_or_else(|| invalid("missing active WAL"))?;
        if group.database != current.database
            || group.owner != current.owner
            || ticket.writer_epoch != current.epoch
            || ticket.writer_epoch != append.writer_epoch
            || ticket.barrier_id == 0
            || ticket.segment_id != active.segment
            || ticket.segment_id != append.segment_id
            || ticket.first_sequence != self.selected_through.saturating_add(1)
            || ticket.first_sequence > append.first_sequence
            || ticket.last_sequence != append.last_sequence
            || ticket.end_offset != group.prefix.end
            || ticket.end_offset <= active.end
            || ticket.end_offset > self.log.prefix()?.end
        {
            return Err(invalid("WAL sync does not match the admitted prefix"));
        }
        let mut candidate = successor(current, publication)?;
        candidate.active = Some(group.prefix);
        Ok(candidate)
    }
}
