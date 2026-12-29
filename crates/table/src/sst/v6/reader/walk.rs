//! Streaming scans and publication verification share the same traversal.
//! One contiguous extent per tree level is enough to prove physical coverage.

use super::{
    decode_range_tombstones, invalid, range_tombstone_memory_bound, sequence, BlockHandle,
    BloomView, Bytes, Directory, KeyState, Kind, MidgeError, MidgeResult, Page, Reader,
    ResourceReservation, FOOTER_SIZE,
};
use crate::sst::fs::reader_io::visit_point_page;
use crate::sst::v6::{writer::Stats, Decoded};
use cntryl_midge_core::types::{resolve_same_sequence, RangeTombstone, VersionContent};
use std::collections::BTreeMap;

fn retain_bound(reader: &Reader<'_>, key: &[u8]) -> MidgeResult<Bytes> {
    let charge = reader.reserve_walk(key.len(), "V6 verification bound")?;
    Ok(Bytes::from_owner(Decoded {
        data: Bytes::copy_from_slice(key),
        _charge: charge,
    }))
}

#[derive(Default)]
struct Run {
    start: u64,
    end: u64,
    first: u32,
    count: u32,
}

#[derive(Default)]
struct Proof {
    runs: BTreeMap<(u8, u32), Run>,
    stats: Stats,
    pages: u32,
    previous: Option<(Bytes, KeyState)>,
    duplicate_expected: bool,
    last_start: Option<Bytes>,
}

impl Proof {
    fn record(
        &mut self,
        kind: Kind,
        depth: u32,
        handle: BlockHandle,
        page: &Page,
    ) -> MidgeResult<()> {
        let run = self.runs.entry((kind as u8, depth)).or_insert_with(|| Run {
            start: handle.offset,
            end: handle.offset,
            first: page.ordinal,
            count: 0,
        });
        if run.end != handle.offset || run.first.checked_add(run.count) != Some(page.ordinal) {
            return Err(invalid("physical gap or duplicate frame"));
        }
        run.count = run
            .count
            .checked_add(1)
            .ok_or_else(|| invalid("page count"))?;
        run.end = handle.offset + handle.size;
        if matches!(kind, Kind::Points | Kind::Ranges) {
            self.pages = self
                .pages
                .checked_add(1)
                .ok_or_else(|| invalid("data page count"))?;
        }
        Ok(())
    }

    fn finish(self, end: u64) -> MidgeResult<()> {
        if self.duplicate_expected {
            return Err(invalid("missing equal-sequence continuation"));
        }
        let mut runs = self.runs.into_values().collect::<Vec<_>>();
        runs.sort_unstable_by_key(|run| run.start);
        let mut offset = 0;
        let mut ordinal = 0_u32;
        for run in runs {
            if offset != run.start || ordinal != run.first {
                return Err(invalid(
                    "unreferenced bytes or overlapping directory levels",
                ));
            }
            ordinal = ordinal
                .checked_add(run.count)
                .ok_or_else(|| invalid("ordinal overflow"))?;
            offset = run.end;
        }
        if offset != end {
            return Err(invalid("unreferenced final frame"));
        }
        Ok(())
    }

    fn point(
        &mut self,
        key: Bytes,
        state: KeyState,
        first: bool,
        reader: &Reader<'_>,
    ) -> MidgeResult<()> {
        let seq = sequence(&state);
        if let Some((old, value)) = &self.previous {
            let same = old == &key && sequence(value) == seq;
            if old > &key
                || (old == &key && sequence(value) < seq)
                || (first && same != self.duplicate_expected)
            {
                return Err(invalid("point ordering or continuation"));
            }
            if same {
                resolve_same_sequence(
                    VersionContent::from_state(value).ok_or_else(|| invalid("absent row"))?,
                    VersionContent::from_state(&state).ok_or_else(|| invalid("absent row"))?,
                )
                .map_err(|_| invalid("conflicting duplicate"))?;
            }
        }
        self.stats.points += 1;
        self.stats
            .observe(&key, &key, seq, |bound| retain_bound(reader, bound))?;
        if let KeyState::Value(_, _, Some(expires), _) = state {
            self.stats.expiry = Some(self.stats.expiry.map_or(expires, |old| old.min(expires)));
        }
        self.previous = Some((key, state));
        Ok(())
    }

    fn range(&mut self, row: &RangeTombstone, reader: &Reader<'_>) -> MidgeResult<()> {
        if row.start >= row.end
            || self
                .last_start
                .as_deref()
                .is_some_and(|old| old > row.start.as_slice())
        {
            return Err(invalid("unordered or empty range"));
        }
        self.last_start = Some(retain_bound(reader, &row.start)?);
        self.stats.observe(&row.start, &row.end, row.seq, |bound| {
            retain_bound(reader, bound)
        })?;
        self.stats.ranges += 1;
        Ok(())
    }
}

fn order(count: usize, reverse: bool) -> impl Iterator<Item = usize> {
    (0..count).map(move |i| if reverse { count - 1 - i } else { i })
}

type VisitPoint<'a> = dyn FnMut(&[u8], KeyState) -> MidgeResult<bool> + 'a;
type VisitRange<'a> = dyn FnMut(&RangeTombstone) -> MidgeResult<bool> + 'a;

struct PointWalk<'a> {
    reverse: bool,
    visit: &'a mut VisitPoint<'a>,
    proof: Option<&'a mut Proof>,
}

struct RangeWalk<'a> {
    reverse: bool,
    visit: &'a mut VisitRange<'a>,
    proof: Option<&'a mut Proof>,
}

#[derive(Default)]
struct Bounds {
    first: Option<Bytes>,
    end: Bytes,
    min: u64,
    max: u64,
}

impl Bounds {
    fn add(
        &mut self,
        first: &[u8],
        end: &[u8],
        min: u64,
        max: u64,
        reader: &Reader<'_>,
    ) -> MidgeResult<()> {
        if self.first.is_none() {
            self.first = Some(retain_bound(reader, first)?);
            self.min = min;
        }
        if self.end.as_ref() < end {
            self.end = retain_bound(reader, end)?;
        }
        self.min = self.min.min(min);
        self.max = self.max.max(max);
        Ok(())
    }
}

impl Reader<'_> {
    // Retrying a whole walk would deliver already visited rows twice.
    fn reserve_walk(&self, bytes: usize, label: &'static str) -> MidgeResult<ResourceReservation> {
        let result = self.memory.reserve(bytes, label);
        if matches!(result, Err(MidgeError::ResourceLimit(_))) && self.evict_cache() {
            return self.memory.reserve(bytes, label);
        }
        result
    }

    /// Visit physical point versions, including deletions, in either direction.
    /// Returning false cancels the walk before the next row is fetched.
    ///
    /// # Errors
    /// Propagates read, budget, integrity and consumer errors.
    pub fn visit_points(
        &self,
        reverse: bool,
        mut visit: impl FnMut(&[u8], KeyState) -> MidgeResult<bool>,
    ) -> MidgeResult<()> {
        if let Some(handle) = self.footer.points {
            self.walk_points(
                handle,
                None,
                None,
                &mut PointWalk {
                    reverse,
                    visit: &mut visit,
                    proof: None,
                },
            )?;
        }
        Ok(())
    }

    /// Visit unfragmented range tombstones in physical or reverse order.
    ///
    /// # Errors
    /// Propagates read, budget, integrity and consumer errors.
    pub fn visit_ranges(
        &self,
        reverse: bool,
        mut visit: impl FnMut(&RangeTombstone) -> MidgeResult<bool>,
    ) -> MidgeResult<()> {
        if let Some(handle) = self.footer.ranges {
            self.walk_ranges(
                handle,
                None,
                None,
                &mut RangeWalk {
                    reverse,
                    visit: &mut visit,
                    proof: None,
                },
                &mut Bounds::default(),
            )?;
        }
        Ok(())
    }

    /// Check every page, routing summary and filter before publication.
    ///
    /// # Errors
    /// Fails on incomplete coverage, content disagreement or any read error.
    pub fn verify(&self) -> MidgeResult<()> {
        self.verify_with(|_, _| Ok(()), |_| Ok(()))
    }

    /// Observe raw entries during the checked publication walk. A visitor's
    /// results are usable only after the entire verification succeeds.
    ///
    /// # Errors
    /// Propagates structural, integrity, I/O and visitor failures.
    pub fn verify_with(
        &self,
        mut point: impl FnMut(&[u8], &KeyState) -> MidgeResult<()>,
        mut range: impl FnMut(&RangeTombstone) -> MidgeResult<()>,
    ) -> MidgeResult<()> {
        let mut proof = Proof::default();
        if let Some(handle) = self.footer.points {
            self.walk_points(
                handle,
                None,
                None,
                &mut PointWalk {
                    reverse: false,
                    visit: &mut |key, state| point(key, &state).map(|()| true),
                    proof: Some(&mut proof),
                },
            )?;
            // The last value pins its entire data page. No range comparison
            // can refer back to this point version.
            proof.previous = None;
        }
        if let Some(handle) = self.footer.ranges {
            self.walk_ranges(
                handle,
                None,
                None,
                &mut RangeWalk {
                    reverse: false,
                    visit: &mut |row| range(row).map(|()| true),
                    proof: Some(&mut proof),
                },
                &mut Bounds::default(),
            )?;
            proof.last_start = None;
        }
        let properties = self.frame(self.footer.properties, Kind::Properties, None)?;
        proof.record(Kind::Properties, 0, self.footer.properties, &properties)?;
        let _encoded = self.reserve_walk(proof.stats.encoded_bound(), "V6 verified properties")?;
        if properties.data() != proof.stats.encode(self.family, proof.pages)? {
            return Err(invalid("properties differ from table contents"));
        }
        proof.finish(self.footer.length - FOOTER_SIZE as u64)
    }

    fn walk_points(
        &self,
        handle: BlockHandle,
        ordinal: Option<u32>,
        expected: Option<u32>,
        walk: &mut PointWalk<'_>,
    ) -> MidgeResult<bool> {
        let page = self.frame(handle, Kind::PointIndex, ordinal)?;
        let dir = Directory::parse(&page, handle.offset, true)?;
        if expected.is_some_and(|depth| depth != dir.depth) {
            return Err(invalid("wrong point depth"));
        }
        if let Some(proof) = walk.proof.as_deref_mut() {
            proof.record(Kind::PointIndex, dir.depth, handle, &page)?;
        }
        let _scratch = self.reserve_walk(dir.key_bound(), "V6 scan fence")?;
        let mut upper = Vec::with_capacity(dir.key_bound());
        for i in order(dir.count, walk.reverse) {
            let record = dir.point(i, &mut upper)?;
            let child = record.child;
            if dir.depth != 0 {
                if !self.walk_points(
                    child.handle,
                    Some(child.ordinal),
                    Some(dir.depth - 1),
                    walk,
                )? {
                    return Ok(false);
                }
            } else {
                let data = self.frame(child.handle, Kind::Points, Some(child.ordinal))?;
                if let Some(proof) = walk.proof.as_deref_mut() {
                    proof.record(Kind::Points, 0, child.handle, &data)?;
                }
                let filter = (!record.bloom.is_empty())
                    .then(|| BloomView::parse(record.bloom))
                    .transpose()?;
                let mut first = true;
                let complete = visit_point_page(
                    &data.data,
                    walk.reverse,
                    self.memory.clone(),
                    |key, state| {
                        if let Some(proof) = walk.proof.as_deref_mut() {
                            if filter
                                .as_ref()
                                .is_some_and(|b| b.contains(&key).definitely_not_present())
                            {
                                return Err(invalid("Bloom filter misses a stored key"));
                            }
                            proof.point(key.clone(), state.clone(), first, self)?;
                        }
                        first = false;
                        (walk.visit)(&key, state)
                    },
                )?;
                if !complete {
                    return Ok(false);
                }
                if first {
                    return Err(invalid("empty point page"));
                }
                if let Some(proof) = walk.proof.as_deref_mut() {
                    proof.duplicate_expected = record.continues;
                }
            }
            if let Some(proof) = walk.proof.as_deref() {
                let (last, state) = proof
                    .previous
                    .as_ref()
                    .ok_or_else(|| invalid("empty subtree"))?;
                if last.as_ref() != upper || sequence(state) != record.sequence {
                    return Err(invalid("point fence differs from child"));
                }
            }
        }
        Ok(true)
    }

    fn walk_ranges(
        &self,
        handle: BlockHandle,
        ordinal: Option<u32>,
        expected: Option<u32>,
        walk: &mut RangeWalk<'_>,
        bounds: &mut Bounds,
    ) -> MidgeResult<bool> {
        let page = self.frame(handle, Kind::RangeIndex, ordinal)?;
        let dir = Directory::parse(&page, handle.offset, false)?;
        if expected.is_some_and(|depth| depth != dir.depth) {
            return Err(invalid("wrong range depth"));
        }
        if let Some(proof) = walk.proof.as_deref_mut() {
            proof.record(Kind::RangeIndex, dir.depth, handle, &page)?;
        }
        for i in order(dir.count, walk.reverse) {
            let record = dir.range(i)?;
            let child = record.child;
            let mut summary = Bounds::default();
            if dir.depth != 0 {
                if !self.walk_ranges(
                    child.handle,
                    Some(child.ordinal),
                    Some(dir.depth - 1),
                    walk,
                    &mut summary,
                )? {
                    return Ok(false);
                }
            } else {
                let data = self.frame(child.handle, Kind::Ranges, Some(child.ordinal))?;
                if let Some(proof) = walk.proof.as_deref_mut() {
                    proof.record(Kind::Ranges, 0, child.handle, &data)?;
                }
                let _charge =
                    self.reserve_walk(range_tombstone_memory_bound(data.data()), "V6 scan ranges")?;
                let ranges = decode_range_tombstones(data.data())?;
                for index in order(ranges.len(), walk.reverse) {
                    let row = &ranges[index];
                    if let Some(proof) = walk.proof.as_deref_mut() {
                        proof.range(row, self)?;
                        summary.add(&row.start, &row.end, row.seq, row.seq, self)?;
                    }
                    if !(walk.visit)(row)? {
                        return Ok(false);
                    }
                }
            }
            if walk.proof.is_some() {
                if summary.first.as_deref() != Some(record.start)
                    || summary.end != record.end
                    || summary.min != record.min
                    || summary.max != record.max
                {
                    return Err(invalid("range summary differs from child"));
                }
                bounds.add(record.start, record.end, record.min, record.max, self)?;
            }
        }
        Ok(true)
    }
}
