//! A flush must prove the exact frozen rows, including shadowed versions.
//! The journal also checks the selected WAL before advancing a family cut.
use super::{invalid, Fingerprint, MidgeResult, ReadFs, TableId, VerifiedTable};
use crate::selection::{wal::Transaction, Catalog};
use crate::wal::{encoding::TxnBatchRecord, types::WalOpRole};
use cntryl_midge_core::common::{
    resource_budget::{ResourceBudget, ResourceReservation},
    OperationDeadline,
};
use cntryl_midge_core::io::Fs;
use cntryl_midge_core::types::{KeyState, RangeTombstone, VersionContent};
use cntryl_midge_storage::cloud::CloudStorage;
use cntryl_midge_table::memtable::SkipListMemtable;
use sha2::{Digest, Sha256};
use std::cmp::Ordering;
use std::sync::Arc;

/// Output decodes made by the current thread.
#[cfg(test)]
pub(in crate::selection) mod decodes {
    thread_local!(pub(in crate::selection) static COUNT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) });
}

mod index;
mod partition;
pub(in crate::selection) use index::FlushRows;
#[cfg(test)]
pub(in crate::selection) use index::POINT_WORK;
pub(in crate::selection) use partition::PartitionedFlush;

/// This proof is deliberately in-memory. A decoded manifest entry alone
/// cannot authorize a new flush. The owner keeps its memtable frozen until
/// the publication attempt ends.
pub struct FrozenFlush<'a> {
    table: VerifiedTable,
    extra: Vec<VerifiedTable>,
    through: u64,
    source: Source<'a>,
    points: Fingerprint,
    budget: ResourceBudget,
    ranges: Vec<RangeTombstone>,
    range_charge: ResourceReservation,
}

/// A finished build: the verified table and the frozen source it was decoded
/// and compared with. Only [`FrozenFlush::retain`] creates it, so a retried
/// publication need not decode the output again. Publication still hashes the
/// file and checks the selected WAL.
#[derive(Clone)]
pub struct BuiltFlush {
    table: VerifiedTable,
    source: Arc<SkipListMemtable>,
    points: Fingerprint,
    ranges: usize,
}

impl BuiltFlush {
    #[must_use]
    pub fn table(&self) -> &VerifiedTable {
        &self.table
    }

    #[must_use]
    pub fn source(&self) -> &Arc<SkipListMemtable> {
        &self.source
    }
}

enum Source<'a> {
    Borrowed(&'a SkipListMemtable),
    Held(Arc<SkipListMemtable>),
}

impl Source<'_> {
    fn get(&self) -> &SkipListMemtable {
        match self {
            Self::Borrowed(source) => source,
            Self::Held(source) => source,
        }
    }
}

fn point(hash: &mut Sha256, key: &[u8], seq: u64, value: Option<&[u8]>, expiry: Option<u64>) {
    hash.update(seq.to_le_bytes());
    hash.update((key.len() as u64).to_le_bytes());
    hash.update(key);
    hash.update([u8::from(value.is_some()), u8::from(expiry.is_some())]);
    hash.update(expiry.unwrap_or(0).to_le_bytes());
    let data = value.unwrap_or_default();
    hash.update((data.len() as u64).to_le_bytes());
    hash.update(data);
}

fn frozen_points(source: &SkipListMemtable, budget: &ResourceBudget) -> MidgeResult<Fingerprint> {
    let mut hash = Sha256::new();
    source.visit_frozen_versions(budget, |key, value, seq, expiry, _| {
        point(&mut hash, key, seq, value, expiry);
        Ok(())
    })?;
    Ok(hash.finalize().into())
}

fn compare_range(a: &RangeTombstone, start: &[u8], seq: u64, end: &[u8]) -> Ordering {
    a.start
        .as_slice()
        .cmp(start)
        .then_with(|| seq.cmp(&a.seq))
        .then_with(|| a.end.as_slice().cmp(end))
}

fn frozen_ranges(
    source: &SkipListMemtable,
    budget: &ResourceBudget,
) -> MidgeResult<(Vec<RangeTombstone>, ResourceReservation)> {
    let mut ranges = Vec::new();
    let mut charge = budget.reserve(0, "frozen flush ranges")?;
    source.visit_frozen_ranges(|range| {
        let bytes = std::mem::size_of::<RangeTombstone>()
            .saturating_mul(2)
            .saturating_add(range.start.len())
            .saturating_add(range.end.len());
        charge.resize(charge.bytes().saturating_add(bytes), "frozen flush ranges")?;
        ranges.push(range.clone());
        Ok(())
    })?;
    ranges.sort_unstable_by(|a, b| compare_range(a, &b.start, b.seq, &b.end));
    Ok((ranges, charge))
}

impl TableId {
    /// Prove the output against a complete immutable family in one checked
    /// table walk. The source and writer use the same sorted version order.
    ///
    /// # Errors
    /// Rejects missing or extra rows, changed metadata, a cut before the
    /// newest row, invalid files and exhausted memory.
    pub fn verify_flush<'a>(
        self,
        fs: &dyn ReadFs,
        source: &'a SkipListMemtable,
        through: u64,
        budget: &ResourceBudget,
    ) -> MidgeResult<FrozenFlush<'a>> {
        let expected = frozen_points(source, budget)?;
        let (ranges, charge) = frozen_ranges(source, budget)?;
        let table = self.verify_flush_rows(fs, through, expected, &ranges, budget)?;
        Ok(FrozenFlush {
            table,
            extra: Vec::new(),
            through,
            source: Source::Borrowed(source),
            points: expected,
            budget: budget.clone(),
            ranges,
            range_charge: charge,
        })
    }

    fn verify_flush_rows(
        self,
        fs: &dyn ReadFs,
        through: u64,
        expected: Fingerprint,
        ranges: &[RangeTombstone],
        budget: &ResourceBudget,
    ) -> MidgeResult<VerifiedTable> {
        #[cfg(test)]
        decodes::COUNT.set(decodes::COUNT.get() + 1);
        let mut remaining = ranges.iter();
        let mut actual = Sha256::new();
        let (table, _) = self.verify_with(fs, budget.clone().into(), |reader| {
            reader.verify_with(
                |key, state| {
                    let seq = match state {
                        KeyState::Tombstone(seq) | KeyState::Value(_, seq, ..) => *seq,
                        KeyState::Absent => return Err(invalid("absent flush row")),
                    };
                    let content = VersionContent::from_state(state)
                        .ok_or_else(|| invalid("absent flush row"))?;
                    point(&mut actual, key, seq, content.value, content.expiration);
                    Ok(())
                },
                |range| {
                    if remaining.next() != Some(range) {
                        return Err(invalid("flush range differs from frozen source"));
                    }
                    Ok(())
                },
            )
        })?;
        if expected != Fingerprint::from(actual.finalize())
            || remaining.next().is_some()
            || table.max_sequence > through
        {
            return Err(invalid("flush differs from frozen source or cut"));
        }
        Ok(table)
    }
}

impl FrozenFlush<'static> {
    /// Bind a finished build to a publication cut, without reading its table.
    pub(in crate::selection) fn resume(
        built: &BuiltFlush,
        through: u64,
        budget: &ResourceBudget,
    ) -> MidgeResult<Self> {
        let (ranges, charge) = frozen_ranges(&built.source, budget)?;
        if ranges.len() != built.ranges || built.table.max_sequence > through {
            return Err(invalid("flush differs from frozen source or cut"));
        }
        Ok(Self {
            table: built.table.clone(),
            extra: Vec::new(),
            through,
            source: Source::Held(built.source.clone()),
            points: built.points,
            budget: budget.clone(),
            ranges,
            range_charge: charge,
        })
    }
}

impl FrozenFlush<'_> {
    /// Keep the finished build for publication, after checking the source.
    ///
    /// # Errors
    /// Rejects another source, a changed source and partitioned output.
    pub fn retain(self, source: Arc<SkipListMemtable>) -> MidgeResult<BuiltFlush> {
        if !std::ptr::eq(self.source.get(), source.as_ref()) {
            return Err(invalid("wrong frozen flush source"));
        }
        let (points, ranges) = (self.points, self.ranges.len());
        Ok(BuiltFlush {
            table: self.into_verified()?,
            source,
            points,
            ranges,
        })
    }

    pub(in crate::selection) fn verified(&self) -> &VerifiedTable {
        &self.table
    }

    pub(in crate::selection) fn max_sequence(&self) -> u64 {
        self.tables()
            .map(|table| table.max_sequence)
            .max()
            .unwrap_or(0)
    }

    pub(in crate::selection) fn through(&self) -> u64 {
        self.through
    }

    #[must_use]
    pub fn id(&self) -> TableId {
        self.table.id()
    }

    // Hold the same frozen source and its range reservation across the
    // worker boundary. The owner still checks the WAL and rechecks the
    // frozen fingerprint before proposing a new frontier.
    pub(in crate::selection) fn upload(
        self,
        source: Arc<SkipListMemtable>,
        local: &dyn Fs,
        cloud: &Arc<CloudStorage>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<FrozenFlush<'static>> {
        if !std::ptr::eq(self.source.get(), source.as_ref()) {
            return Err(invalid("wrong frozen cloud flush source"));
        }
        let table = self
            .table
            .upload_and_bind(local, cloud, deadline, &self.budget)?;
        Ok(FrozenFlush {
            table,
            extra: self.extra,
            through: self.through,
            source: Source::Held(source),
            points: self.points,
            budget: self.budget,
            ranges: self.ranges,
            range_charge: self.range_charge,
        })
    }

    /// Bind this exact checked output to the immutable uploaded generation.
    ///
    /// # Errors
    /// Rejects a changed object or an unproven provider identity.
    pub fn bind_remote(
        mut self,
        cloud: &Arc<CloudStorage>,
        deadline: &OperationDeadline,
        budget: &ResourceBudget,
    ) -> MidgeResult<Self> {
        self.table = self
            .table
            .bind_remote(cloud, deadline, &budget.clone().into())?;
        Ok(self)
    }

    pub(in crate::selection) fn check(
        &self,
        catalog: &Catalog,
        txn: Transaction,
        row: &TxnBatchRecord,
    ) -> MidgeResult<()> {
        if txn.family != self.table.id.family
            || txn.begin > self.through
            || !catalog.needs_replay(txn)?
        {
            return Ok(());
        }
        if txn.commit > self.through {
            return Err(invalid("flush splits selected transaction"));
        }
        let covered = match row.op.role() {
            WalOpRole::ValueWrite => matches!(
                self.source.get().get_raw_key_state_at(&row.key, row.seq),
                KeyState::Value(value, seq, expiry, _) if seq == row.seq
                    && row.value.as_ref() == Some(&value) && expiry == row.expiration
            ),
            WalOpRole::PointDelete => matches!(
                self.source.get().get_raw_key_state_at(&row.key, row.seq),
                KeyState::Tombstone(seq) if seq == row.seq
            ),
            WalOpRole::RangeDelete => row.range_end.as_ref().is_some_and(|end| {
                self.ranges
                    .binary_search_by(|range| compare_range(range, &row.key, row.seq, end))
                    .is_ok()
            }),
            _ => false,
        };
        if !covered {
            return Err(invalid("frozen flush omits a selected WAL row"));
        }
        Ok(())
    }

    pub(in crate::selection) fn verify_destination(
        &mut self,
        cloud: &Arc<CloudStorage>,
        deadline: &OperationDeadline,
        memory: &ResourceBudget,
    ) -> MidgeResult<()> {
        self.table.verify_destination(cloud, deadline, memory)
    }

    /// Transfer the verified table without transferring its borrowed source.
    ///
    /// # Errors
    /// Rejects a changed source or insufficient memory for revalidation.
    pub fn into_verified(self) -> MidgeResult<VerifiedTable> {
        if !self.extra.is_empty() {
            return Err(invalid("partitioned flush requires all outputs"));
        }
        self.recheck_source()?;
        Ok(self.table)
    }

    pub(in crate::selection) fn tables(&self) -> impl Iterator<Item = &VerifiedTable> {
        std::iter::once(&self.table).chain(&self.extra)
    }

    pub(in crate::selection) fn into_tables(
        self,
    ) -> MidgeResult<impl Iterator<Item = VerifiedTable>> {
        self.recheck_source()?;
        Ok(std::iter::once(self.table).chain(self.extra))
    }

    fn recheck_source(&self) -> MidgeResult<()> {
        // A shared memtable reference permits interior mutation. Recheck after
        // WAL membership so a late insert cannot stand in for a missing row.
        if frozen_points(self.source.get(), &self.budget)? != self.points {
            return Err(invalid("frozen points changed during flush"));
        }
        let mut count = 0;
        self.source.get().visit_frozen_ranges(|_| {
            count += 1;
            Ok(())
        })?;
        if count != self.ranges.len() {
            return Err(invalid("frozen ranges changed during flush"));
        }
        Ok(())
    }
}
