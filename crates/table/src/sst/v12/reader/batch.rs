use super::{
    decode_range_tombstones, invalid, merge_cover, range_tombstone_memory_bound, sequence,
};
use super::{
    BlockHandle, Bytes, Child, Directory, KeyState, Kind, MidgeError, MidgeResult, Reader,
};
use crate::sst::data_block::DataBlockLayout;
use crate::sst::rows::merge_point_run_in_layout;
use cntryl_midge_core::common::ResourceLimitReason;
use std::sync::Arc;

mod frames;
mod route;
use frames::BatchFrames;
use route::{Directories, Route};

struct Lookup<'a> {
    key: &'a [u8],
    point: KeyState,
    cover: Option<u64>,
    blocks: u64,
    route: Route,
}

#[derive(Clone, Copy)]
struct Request {
    child: Child,
    slot: usize,
    terminal: bool,
}

impl Request {
    fn order(self) -> (u64, u64, u32) {
        child_order(self.child)
    }
}

fn child_order(child: Child) -> (u64, u64, u32) {
    (child.handle.offset, child.handle.size, child.ordinal)
}

impl Reader<'_> {
    /// Look up points and covering deletions for one group of keys. Calls
    /// `visit` in input order once the whole table lookup succeeds. Returns
    /// `false` on local memory pressure so the caller can release its own
    /// grouping state before retrying scalar reads.
    ///
    /// # Errors
    /// Propagates read, integrity and equal-sequence conflict errors.
    pub fn try_batch_raw_states(
        &self,
        keys: &[&[u8]],
        snapshot: u64,
        mut visit: impl FnMut(usize, KeyState, Option<u64>, u64) -> MidgeResult<()>,
    ) -> MidgeResult<bool> {
        if keys.is_empty() {
            return Ok(true);
        }
        let bytes = keys
            .len()
            .saturating_mul(size_of::<Lookup<'_>>() + size_of::<Request>());
        let Ok(_scratch) = self.memory.reserve_spare(bytes, "V12 batch routes") else {
            return Ok(false);
        };
        let lookups = match self.batch_lookup(keys, snapshot) {
            Ok(lookups) => lookups,
            // Transport errors are mapped by ReadFile and do not use this
            // variant. Only local admission can trigger a scalar retry.
            Err(MidgeError::ResourceLimit(_)) => return Ok(false),
            Err(error) => return Err(error),
        };
        for (index, lookup) in lookups.into_iter().enumerate() {
            visit(index, lookup.point, lookup.cover, lookup.blocks)?;
        }
        Ok(true)
    }

    fn batch_lookup<'k>(&self, keys: &[&'k [u8]], snapshot: u64) -> MidgeResult<Vec<Lookup<'k>>> {
        let mut lookups = Vec::new();
        let mut requests = Vec::new();
        lookups
            .try_reserve_exact(keys.len())
            .map_err(|_| route_allocation_error())?;
        requests
            .try_reserve_exact(keys.len())
            .map_err(|_| route_allocation_error())?;
        lookups.extend(keys.iter().map(|key| Lookup {
            key,
            point: KeyState::Absent,
            cover: None,
            blocks: 0,
            route: Route::default(),
        }));
        for (root, index_kind, data_kind) in [
            (self.footer.points, Kind::PointIndex, Kind::Points),
            (self.footer.ranges, Kind::RangeIndex, Kind::Ranges),
        ] {
            if let Some(root) = root {
                let directories = Directories::new(self, index_kind)?;
                self.batch_tree(
                    root,
                    data_kind,
                    snapshot,
                    directories,
                    &mut lookups,
                    &mut requests,
                )?;
            }
        }
        Ok(lookups)
    }

    fn batch_tree(
        &self,
        root: BlockHandle,
        kind: Kind,
        snapshot: u64,
        mut directories: Directories<'_, '_>,
        lookups: &mut [Lookup<'_>],
        requests: &mut Vec<Request>,
    ) -> MidgeResult<()> {
        let root = self.root_directory(root, directories.kind)?;
        let mut frames = BatchFrames::new(self, kind);
        for (slot, lookup) in lookups.iter_mut().enumerate() {
            lookup.route.push(Arc::clone(&root), &mut lookup.blocks);
            if let Some(request) = directories.advance(lookup, slot, snapshot, &mut frames)? {
                requests.push(request);
            }
        }
        requests.sort_unstable_by_key(|request| std::cmp::Reverse(request.order()));
        while let Some(first) = requests.last().copied() {
            let child = first.child;
            let start = requests.partition_point(|request| request.order() > first.order());
            let data = frames.load(child, &requests[..start])?;
            let end = child.handle.offset + child.handle.size;
            frames.release_through(end);
            self.apply_batch_page(
                &data,
                kind,
                snapshot,
                &requests[start..],
                lookups,
                &mut frames,
            )?;
            drop(data);
            while let Some(request) = requests.pop_if(|request| request.child == child) {
                let lookup = &mut lookups[request.slot];
                if let Some(next) =
                    directories.advance(lookup, request.slot, snapshot, &mut frames)?
                {
                    if next.child.handle.offset < end {
                        return Err(invalid("batch data frame order"));
                    }
                    let index = requests.partition_point(|request| request.order() > next.order());
                    requests.insert(index, next);
                }
            }
        }
        Ok(())
    }

    fn apply_batch_page(
        &self,
        data: &Bytes,
        kind: Kind,
        snapshot: u64,
        requests: &[Request],
        lookups: &mut [Lookup<'_>],
        frames: &mut BatchFrames<'_, '_>,
    ) -> MidgeResult<()> {
        if kind == Kind::Points {
            let layout = DataBlockLayout::read(data)?;
            for request in requests {
                let lookup = &mut lookups[request.slot];
                let (point, done) = frames.with_window_relief(|| {
                    let mut point = lookup.point.clone();
                    let (_, done) = merge_point_run_in_layout(
                        data,
                        &layout,
                        lookup.key,
                        snapshot,
                        &mut point,
                        Some(&self.memory),
                    )?;
                    Ok((point, done))
                })?;
                lookup.point = point;
                if done || request.terminal {
                    lookup.route.clear();
                }
            }
        } else {
            let bytes = range_tombstone_memory_bound(data);
            let _charge =
                frames.with_window_relief(|| self.reserve_walk(bytes, "V12 range page"))?;
            let ranges = decode_range_tombstones(data)?;
            for request in requests {
                let lookup = &mut lookups[request.slot];
                let point = sequence(&lookup.point);
                for range in &ranges {
                    merge_cover(range.into(), lookup.key, snapshot, point, &mut lookup.cover);
                }
            }
        }
        Ok(())
    }
}

fn route_allocation_error() -> MidgeError {
    MidgeError::resource_limit(
        ResourceLimitReason::ReadMemory,
        "V12 batch route allocation".into(),
    )
}
