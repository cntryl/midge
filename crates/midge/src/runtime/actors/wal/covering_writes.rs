//! Writes that validation must see before they reach a memtable: the newest
//! point write per key, and the range deletes in the order they were made.
//! A lookup costs one map probe per point, not a walk over every earlier write.

use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::ops::Bound;

pub(super) struct CoveringWrites<K, V> {
    points: BTreeMap<u32, BTreeMap<K, (u64, V)>>,
    ranges: Vec<RangeDelete<K>>,
}

impl<K, V> Default for CoveringWrites<K, V> {
    fn default() -> Self {
        Self {
            points: BTreeMap::new(),
            ranges: Vec::new(),
        }
    }
}

struct RangeDelete<K> {
    cf_id: u32,
    start: K,
    end: K,
    order: u64,
}

/// The newest write covering a key.
pub(super) enum Latest<'a, V> {
    Point { order: u64, value: &'a V },
    Range { order: u64 },
}

impl<V> Latest<'_, V> {
    pub(super) fn order(&self) -> u64 {
        match self {
            Self::Point { order, .. } | Self::Range { order } => *order,
        }
    }
}

impl<K: Ord + Borrow<[u8]>, V> CoveringWrites<K, V> {
    /// Record a point write. `order` rises with every recorded write.
    pub(super) fn point(&mut self, cf_id: u32, key: K, order: u64, value: V) {
        self.points
            .entry(cf_id)
            .or_default()
            .insert(key, (order, value));
    }

    pub(super) fn range(&mut self, cf_id: u32, start: K, end: K, order: u64) {
        self.ranges.push(RangeDelete {
            cf_id,
            start,
            end,
            order,
        });
    }

    pub(super) fn latest(&self, cf_id: u32, key: &[u8]) -> Option<Latest<'_, V>> {
        #[cfg(test)]
        visits::note();
        let point = self.points.get(&cf_id).and_then(|points| points.get(key));
        let range = self.ranges.iter().rev().find(|range| {
            #[cfg(test)]
            visits::note();
            range.cf_id == cf_id && range.start.borrow() <= key && key < range.end.borrow()
        });
        match (point, range) {
            (Some((order, _)), Some(range)) if range.order > *order => {
                Some(Latest::Range { order: range.order })
            }
            (Some((order, value)), _) => Some(Latest::Point {
                order: *order,
                value,
            }),
            (None, range) => range.map(|range| Latest::Range { order: range.order }),
        }
    }

    /// The order of the newest write touching `[start, end)`.
    pub(super) fn latest_in_range(&self, cf_id: u32, start: &[u8], end: &[u8]) -> Option<u64> {
        let points = self
            .points
            .get(&cf_id)
            .filter(|_| start < end)
            .into_iter()
            .flat_map(|points| {
                points.range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
            })
            .map(|(_, (order, _))| *order);
        let ranges = self
            .ranges
            .iter()
            .filter(|range| {
                range.cf_id == cf_id && start < range.end.borrow() && range.start.borrow() < end
            })
            .map(|range| range.order);
        points.chain(ranges).max()
    }
}

#[cfg(test)]
pub(super) mod visits {
    thread_local!(static VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) });

    pub(super) fn note() {
        VISITS.set(VISITS.get() + 1);
    }

    /// Recorded writes examined by lookups on this thread.
    pub(in super::super) fn take() -> usize {
        VISITS.replace(0)
    }
}
