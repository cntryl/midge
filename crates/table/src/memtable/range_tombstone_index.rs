//! Range tombstones fragmented into disjoint key intervals for point lookups
//! (#921).
//!
//! A point read needs the newest range tombstone visible at its snapshot that
//! covers one key. Scanning every tombstone costs `O(T)` per source; this index
//! splits the tombstones at every start and end bound into disjoint fragments,
//! each carrying the sequences of the tombstones that cover it, so a lookup is
//! a binary search over fragments plus a binary search over sequences.
//!
//! Heavily nested tombstones would make the fragments repeat the same sequences
//! many times over. The index refuses to build past a bounded multiple of the
//! tombstone count so its memory stays `O(T)`; callers then fall back to the
//! linear scan.

use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_core::types::RangeTombstone;

/// Half-open key interval and the sequences of every tombstone covering it,
/// newest first.
struct Fragment {
    start: Vec<u8>,
    end: Vec<u8>,
    seqs: Vec<u64>,
}

pub(crate) struct FragmentedRangeTombstones {
    fragments: Vec<Fragment>,
}

impl FragmentedRangeTombstones {
    /// Fragments beyond this many sequence entries per tombstone mean the
    /// tombstones nest so deeply that the index would cost more memory than
    /// the linear scan saves in time.
    const MAX_SEQ_ENTRIES_PER_TOMBSTONE: usize = 8;
    /// Small tombstone sets may fragment freely.
    const MIN_SEQ_ENTRY_ALLOWANCE: usize = 4096;

    /// Build the index, or `None` when the tombstones nest too deeply for the
    /// memory bound.
    pub(crate) fn build(tombstones: &[RangeTombstone]) -> Option<Self> {
        Fragmenter::new(tombstones).build(0)
    }

    /// Build the index after charging its workspace and its exact size
    /// through `reserve`. The returned charge covers the index.
    pub(crate) fn build_charged<R>(
        tombstones: &[RangeTombstone],
        reserve: impl Fn(usize) -> MidgeResult<R>,
    ) -> MidgeResult<Option<(Self, R)>> {
        let _workspace = reserve(Fragmenter::workspace_bytes(tombstones.len()))?;
        let fragmenter = Fragmenter::new(tombstones);
        let Some((fragments, bytes)) = fragmenter.measure() else {
            return Ok(None);
        };
        let charge = reserve(bytes)?;
        Ok(fragmenter.build(fragments).map(|index| (index, charge)))
    }

    /// An upper bound on what `build_charged` reserves. Every bound can end
    /// one fragment and start the next.
    pub(crate) fn memory_bound(tombstones: &[RangeTombstone]) -> usize {
        let entries = tombstones
            .len()
            .saturating_mul(Self::MAX_SEQ_ENTRIES_PER_TOMBSTONE)
            .max(Self::MIN_SEQ_ENTRY_ALLOWANCE);
        tombstones.iter().fold(
            Fragmenter::workspace_bytes(tombstones.len())
                .saturating_add(entries.saturating_mul(std::mem::size_of::<u64>())),
            |total, tombstone| {
                total.saturating_add(
                    std::mem::size_of::<Fragment>()
                        .saturating_add(tombstone.start.len())
                        .saturating_add(tombstone.end.len())
                        .saturating_mul(2),
                )
            },
        )
    }

    /// The highest sequence visible at `snapshot_seq` among the tombstones
    /// covering `key`.
    pub(crate) fn max_covering_seq(&self, key: &[u8], snapshot_seq: u64) -> Option<u64> {
        let index = self
            .fragments
            .partition_point(|fragment| fragment.start.as_slice() <= key);
        let fragment = &self.fragments[index.checked_sub(1)?];
        if key >= fragment.end.as_slice() {
            return None;
        }
        let first_visible = fragment
            .seqs
            .partition_point(|&seq| snapshot_seq != u64::MAX && seq > snapshot_seq);
        fragment.seqs.get(first_visible).copied()
    }

    /// Heap bytes held by the index, for the owner's accounting.
    pub(crate) fn memory_usage(&self) -> usize {
        self.fragments.iter().fold(
            self.fragments
                .len()
                .saturating_mul(std::mem::size_of::<Fragment>()),
            |total, fragment| {
                total
                    .saturating_add(fragment.start.capacity())
                    .saturating_add(fragment.end.capacity())
                    .saturating_add(
                        fragment
                            .seqs
                            .capacity()
                            .saturating_mul(std::mem::size_of::<u64>()),
                    )
            },
        )
    }

    #[cfg(test)]
    pub(crate) fn fragment_count(&self) -> usize {
        self.fragments.len()
    }
}

/// The tombstones in start order and the bounds that split them.
struct Fragmenter<'a> {
    by_start: Vec<&'a RangeTombstone>,
    bounds: Vec<&'a [u8]>,
}

impl<'a> Fragmenter<'a> {
    fn new(tombstones: &'a [RangeTombstone]) -> Self {
        let mut by_start: Vec<&RangeTombstone> = Vec::with_capacity(tombstones.len());
        by_start.extend(
            tombstones
                .iter()
                .filter(|tombstone| tombstone.start < tombstone.end),
        );
        by_start.sort_by(|left, right| left.start.cmp(&right.start));

        let mut bounds: Vec<&[u8]> = Vec::with_capacity(by_start.len() * 2);
        for tombstone in &by_start {
            bounds.push(&tombstone.start);
            bounds.push(&tombstone.end);
        }
        bounds.sort_unstable();
        bounds.dedup();
        Self { by_start, bounds }
    }

    /// Temporary memory for `count` tombstones: their references, the buffer
    /// that sorts them, two bounds each, and the growing set of active ones.
    fn workspace_bytes(count: usize) -> usize {
        let references = 5 * std::mem::size_of::<&RangeTombstone>();
        let bounds = 2 * std::mem::size_of::<&[u8]>();
        count.saturating_mul(references + bounds)
    }

    /// Visit every fragment in key order with the tombstones that cover it.
    /// Returns false once they nest too deeply for the memory bound.
    fn visit(&self, mut fragment: impl FnMut(&[u8], &[u8], &[&RangeTombstone])) -> bool {
        let allowance = (self.by_start.len()
            * FragmentedRangeTombstones::MAX_SEQ_ENTRIES_PER_TOMBSTONE)
            .max(FragmentedRangeTombstones::MIN_SEQ_ENTRY_ALLOWANCE);
        let mut seq_entries = 0usize;
        let mut next = 0usize;
        // Tombstones whose start is at or before the fragment and whose end is
        // past it. Ends are bounds, so an active tombstone covers the whole
        // fragment.
        let mut active: Vec<&RangeTombstone> = Vec::new();
        for window in self.bounds.windows(2) {
            let (lo, hi) = (window[0], window[1]);
            while let Some(tombstone) = self
                .by_start
                .get(next)
                .filter(|tombstone| tombstone.start.as_slice() <= lo)
            {
                active.push(tombstone);
                next += 1;
            }
            active.retain(|tombstone| tombstone.end.as_slice() > lo);
            if active.is_empty() {
                continue;
            }
            seq_entries += active.len();
            if seq_entries > allowance {
                return false;
            }
            fragment(lo, hi, &active);
        }
        true
    }

    /// The number of fragments and the heap bytes of the index.
    fn measure(&self) -> Option<(usize, usize)> {
        let mut fragments = 0_usize;
        let mut bytes = 0_usize;
        self.visit(|lo, hi, active| {
            fragments += 1;
            bytes = bytes
                .saturating_add(std::mem::size_of::<Fragment>())
                .saturating_add(lo.len())
                .saturating_add(hi.len())
                .saturating_add(active.len() * std::mem::size_of::<u64>());
        })
        .then_some((fragments, bytes))
    }

    fn build(&self, capacity: usize) -> Option<FragmentedRangeTombstones> {
        let mut fragments = Vec::with_capacity(capacity);
        self.visit(|lo, hi, active| {
            let mut seqs: Vec<u64> = active.iter().map(|tombstone| tombstone.seq).collect();
            seqs.sort_unstable_by(|left, right| right.cmp(left));
            fragments.push(Fragment {
                start: lo.to_vec(),
                end: hi.to_vec(),
                seqs,
            });
        })
        .then_some(FragmentedRangeTombstones { fragments })
    }
}

#[cfg(test)]
mod tests {
    use super::FragmentedRangeTombstones;
    use crate::memtable::max_covering_seq;
    use cntryl_midge_core::types::RangeTombstone;

    fn tombstone(start: u8, end: u8, seq: u64) -> RangeTombstone {
        RangeTombstone::new(vec![start], vec![end], seq)
    }

    #[test]
    fn should_return_newest_visible_cover_given_nested_and_adjacent_ranges_when_queried() {
        // Arrange: [a,m)@10 nests [c,f)@20; [m,z)@5 is adjacent.
        let tombstones = [
            tombstone(b'a', b'm', 10),
            tombstone(b'c', b'f', 20),
            tombstone(b'm', b'z', 5),
        ];
        let index = FragmentedRangeTombstones::build(&tombstones).expect("bounded index");

        // Act
        let nested_newest = index.max_covering_seq(b"d", u64::MAX);

        // Assert
        assert_eq!(nested_newest, Some(20));
        assert_eq!(index.max_covering_seq(b"d", 15), Some(10));
        assert_eq!(index.max_covering_seq(b"d", 9), None);
        assert_eq!(index.max_covering_seq(b"b", u64::MAX), Some(10));
        assert_eq!(index.max_covering_seq(b"m", u64::MAX), Some(5));
        assert_eq!(index.max_covering_seq(b"z", u64::MAX), None);
        assert_eq!(index.max_covering_seq(b"0", u64::MAX), None);
        assert_eq!(index.fragment_count(), 4);
    }

    #[test]
    fn should_refuse_to_build_given_deeply_nested_ranges_when_memory_bound_is_exceeded() {
        // Arrange: 5,000 staggered ranges each overlapping thousands of others.
        let tombstones: Vec<RangeTombstone> = (0..5_000_u64)
            .map(|i| {
                RangeTombstone::new(
                    format!("{i:08}").into_bytes(),
                    format!("{:08}", i + 4_000).into_bytes(),
                    i + 1,
                )
            })
            .collect();

        // Act
        let index = FragmentedRangeTombstones::build(&tombstones);

        // Assert
        assert!(index.is_none());
    }

    #[test]
    fn should_reserve_the_exact_index_size_when_memory_is_charged() {
        // Arrange: disjoint ranges, and ranges that share bounds and nest.
        let disjoint = (0..100_u32).map(|i| (i * 10, i * 10 + 5));
        let nested = (0..30_u32).map(|i| (2_000 + i / 2, 2_200 - i / 3));
        let tombstones: Vec<RangeTombstone> = disjoint
            .chain(nested)
            .zip(1_u64..)
            .map(|((start, end), seq)| {
                RangeTombstone::new(start.to_be_bytes().into(), end.to_be_bytes().into(), seq)
            })
            .collect();
        let reserved = std::cell::Cell::new(0_usize);

        // Act
        let (index, charge) = FragmentedRangeTombstones::build_charged(&tombstones, |bytes| {
            reserved.set(reserved.get() + bytes);
            Ok(bytes)
        })
        .unwrap()
        .expect("bounded index");

        // Assert
        assert_eq!(charge, index.memory_usage());
        assert!(reserved.get() <= FragmentedRangeTombstones::memory_bound(&tombstones));
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(256))]
        #[test]
        fn should_match_linear_scan_given_random_ranges_when_queried(
            specs in proptest::collection::vec((0_u8..16, 0_u8..16, 1_u64..8), 0..12),
            key in 0_u8..16,
            snapshot in proptest::option::of(1_u64..8),
        ) {
            // Arrange: inverted and empty ranges are included; they cover nothing.
            let tombstones: Vec<RangeTombstone> = specs
                .iter()
                .map(|&(start, end, seq)| tombstone(start, end, seq))
                .collect();
            let snapshot_seq = snapshot.unwrap_or(u64::MAX);
            let expected = max_covering_seq(&tombstones, &[key], snapshot_seq);

            // Act
            let index = FragmentedRangeTombstones::build(&tombstones).expect("small sets always build");

            // Assert
            proptest::prop_assert_eq!(index.max_covering_seq(&[key], snapshot_seq), expected);
        }
    }
}
