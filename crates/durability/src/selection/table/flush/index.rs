use super::{invalid, Catalog, FrozenFlush, MidgeResult, ResourceReservation, Transaction};
use crate::wal::{encoding::TxnBatchRecord, types::WalOpRole};
use bytes::Bytes;
use cntryl_midge_core::common::ResourceLimitReason;
use std::collections::{HashMap, HashSet};

#[cfg(test)]
thread_local! {
    pub(in crate::selection) static POINT_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

struct Point {
    value: Option<Bytes>,
    expiration: Option<u64>,
}

type PointKey = (u64, Bytes);
type RangeKey<'a> = (u64, &'a [u8], &'a [u8]);

/// The WAL visits rows in transaction order, while frozen versions are
/// stored by key with the newest first. Index the exact rows once instead
/// of restarting the version walk for every WAL row.
pub(in crate::selection) struct FlushRows<'a> {
    family: u32,
    through: u64,
    points: HashMap<PointKey, Point>,
    ranges: HashSet<RangeKey<'a>>,
    _points_charge: ResourceReservation,
    _ranges_charge: ResourceReservation,
}

// Charge for both table allocations during growth as well as empty buckets
// and hash control bytes. The index only copies reference-counted handles.
fn capacity_bytes<T>(entries: usize) -> usize {
    entries.saturating_mul(4 * (size_of::<T>() + 1))
}

impl<'a> FlushRows<'a> {
    pub(in crate::selection) fn new(flush: &'a FrozenFlush<'_>) -> MidgeResult<Self> {
        let budget = &flush.budget;
        let mut points = HashMap::new();
        let mut points_charge = budget.reserve(0, "flush point index")?;
        flush.source.get().visit_frozen_version_handles(
            budget,
            |key, value, sequence, expiration, _| {
                #[cfg(test)]
                POINT_WORK.set(POINT_WORK.get() + 1);
                if points.len() == points.capacity() {
                    let additional = points.len().max(1);
                    points_charge.resize(
                        capacity_bytes::<(PointKey, Point)>(
                            points.len().saturating_add(additional),
                        ),
                        "flush point index",
                    )?;
                    points.try_reserve(additional).map_err(|error| {
                        cntryl_midge_core::common::MidgeError::resource_limit(
                            ResourceLimitReason::Memory,
                            error.to_string(),
                        )
                    })?;
                }
                points.insert(
                    (sequence, key.clone()),
                    Point {
                        value: value.cloned(),
                        expiration,
                    },
                );
                Ok(())
            },
        )?;
        let ranges_charge = budget.reserve(
            capacity_bytes::<RangeKey<'_>>(flush.ranges.len()),
            "flush range index",
        )?;
        let ranges = flush
            .ranges
            .iter()
            .map(|range| (range.seq, range.start.as_slice(), range.end.as_slice()))
            .collect();
        Ok(Self {
            family: flush.table.id.family,
            through: flush.through,
            points,
            ranges,
            _points_charge: points_charge,
            _ranges_charge: ranges_charge,
        })
    }

    pub(in crate::selection) fn check(
        &self,
        catalog: &Catalog,
        txn: Transaction,
        row: &TxnBatchRecord,
    ) -> MidgeResult<()> {
        if txn.family != self.family || txn.begin > self.through || !catalog.needs_replay(txn)? {
            return Ok(());
        }
        if txn.commit > self.through {
            return Err(invalid("flush splits selected transaction"));
        }
        let covered = match row.op.role() {
            WalOpRole::ValueWrite => {
                #[cfg(test)]
                POINT_WORK.set(POINT_WORK.get() + 1);
                self.points
                    .get(&(row.seq, row.key.clone()))
                    .is_some_and(|point| {
                        point.value.is_some()
                            && point.value == row.value
                            && point.expiration == row.expiration
                    })
            }
            WalOpRole::PointDelete => self
                .points
                .get(&(row.seq, row.key.clone()))
                .is_some_and(|point| point.value.is_none()),
            WalOpRole::RangeDelete => row.range_end.as_ref().is_some_and(|end| {
                self.ranges
                    .contains(&(row.seq, row.key.as_ref(), end.as_ref()))
            }),
            _ => false,
        };
        if covered {
            Ok(())
        } else {
            Err(invalid("frozen flush omits a selected WAL row"))
        }
    }
}
