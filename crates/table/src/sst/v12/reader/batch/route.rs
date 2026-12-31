use super::{child_order, route_allocation_error, Arc, Child, Directory, KeyState, Kind, Lookup};
use super::{invalid, sequence, BatchFrames, MidgeResult, Reader, Request};
use crate::sst::v12::directory::{PointFenceScratch, MAX_DEPTH};
use crate::sst::v12::{reader::bloom_rejection, ResourceReservation};

pub(super) struct Directories<'r, 'f> {
    reader: &'r Reader<'f>,
    pub kind: Kind,
    // Only the current tree's parsed directories live here. Different
    // routes can borrow a directory even with the persistent caches off.
    children: Vec<(Child, Arc<Directory>)>,
    charge: ResourceReservation,
}

impl<'r, 'f> Directories<'r, 'f> {
    pub fn new(reader: &'r Reader<'f>, kind: Kind) -> MidgeResult<Self> {
        Ok(Self {
            reader,
            kind,
            children: Vec::new(),
            charge: reader.memory.reserve_spare(0, "V12 batch directories")?,
        })
    }

    fn child(&mut self, child: Child, depth: u32) -> MidgeResult<Arc<Directory>> {
        let dir = match self
            .children
            .binary_search_by_key(&child_order(child), |(child, _)| child_order(*child))
        {
            Ok(slot) => Arc::clone(&self.children[slot].1),
            Err(slot) => {
                self.reserve_child()?;
                let dir = self.reader.directory_child(child, self.kind)?;
                self.children.insert(slot, (child, Arc::clone(&dir)));
                dir
            }
        };
        if dir.depth + 1 != depth {
            return Err(invalid("batch tree depth"));
        }
        Ok(dir)
    }

    fn reserve_child(&mut self) -> MidgeResult<()> {
        let old = self.children.capacity();
        if self.children.len() == old {
            let bytes = size_of::<(Child, Arc<Directory>)>();
            let capacity = old.saturating_mul(2).max(8);
            self.charge.resize(
                old.saturating_add(capacity).saturating_mul(bytes),
                "V12 batch directories",
            )?;
            self.children
                .try_reserve_exact(capacity - old)
                .map_err(|_| route_allocation_error())?;
            self.charge
                .resize(capacity * bytes, "V12 batch directories")?;
        }
        Ok(())
    }

    pub fn advance(
        &mut self,
        lookup: &mut Lookup<'_>,
        slot: usize,
        snapshot: u64,
        frames: &mut BatchFrames<'_, '_>,
    ) -> MidgeResult<Option<Request>> {
        while let Some(level) = lookup.route.last() {
            let step = if self.kind == Kind::PointIndex {
                frames.with_window_relief(|| {
                    level.point(self.reader, lookup.key, snapshot, &lookup.point)
                })?
            } else {
                level.range(
                    lookup.key,
                    snapshot,
                    lookup.cover.unwrap_or(sequence(&lookup.point)),
                )?
            };
            match step {
                Step::Stop => lookup.route.clear(),
                Step::Pop => lookup.route.pop(),
                Step::Descend(child) => {
                    let dir = frames.with_window_relief(|| self.child(child, level.dir.depth))?;
                    lookup.route.push(dir, &mut lookup.blocks);
                }
                Step::Fetch(child, terminal) => {
                    lookup.blocks += 1;
                    return Ok(Some(Request {
                        child,
                        slot,
                        terminal,
                    }));
                }
            }
        }
        Ok(None)
    }
}

#[derive(Default)]
pub(super) struct Route {
    path: [Option<Level>; MAX_DEPTH as usize + 1],
    len: usize,
}

impl Route {
    pub fn push(&mut self, dir: Arc<Directory>, blocks: &mut u64) {
        self.path[self.len] = Some(Level {
            dir,
            next: None,
            continue_at: None,
        });
        self.len += 1;
        *blocks += 1;
    }

    fn pop(&mut self) {
        self.len -= 1;
        self.path[self.len] = None;
    }

    fn last(&mut self) -> Option<&mut Level> {
        self.len
            .checked_sub(1)
            .and_then(|last| self.path[last].as_mut())
    }

    pub fn clear(&mut self) {
        while self.len != 0 {
            self.pop();
        }
    }
}

struct Level {
    dir: Arc<Directory>,
    next: Option<usize>,
    continue_at: Option<u64>,
}

enum Step {
    Stop,
    Pop,
    Descend(Child),
    Fetch(Child, bool),
}

impl Level {
    fn point(
        &mut self,
        reader: &Reader<'_>,
        key: &[u8],
        snapshot: u64,
        best: &KeyState,
    ) -> MidgeResult<Step> {
        let mut scratch = PointFenceScratch::new(&reader.memory, self.dir.key_bound());
        let probe = if let Some(next) = self.next {
            if self.continue_at.is_none_or(|seq| sequence(best) > seq) {
                return Ok(Step::Stop);
            }
            if next == self.dir.count {
                return Ok(Step::Pop);
            }
            self.dir.point_at_for_lookup(next, &mut scratch)?
        } else {
            let Some(probe) = self
                .dir
                .seek_point_for_lookup(key, snapshot, &mut scratch)?
            else {
                return Ok(Step::Pop);
            };
            probe
        };
        self.next = Some(probe.index + 1);
        self.continue_at = probe.continuation(key);
        let row = probe.record;
        if self.dir.depth != 0 {
            return Ok(Step::Descend(row.child));
        }
        if reader.record_point_bloom(bloom_rejection(row.bloom, key)?) {
            return Ok(Step::Stop);
        }
        Ok(Step::Fetch(row.child, !row.continues))
    }

    fn range(&mut self, key: &[u8], snapshot: u64, best: u64) -> MidgeResult<Step> {
        for index in self.next.unwrap_or(0)..self.dir.count {
            let row = self.dir.range(index)?;
            if row.start > key {
                break;
            }
            if row.can_cover(key, snapshot, best) {
                self.next = Some(index + 1);
                return Ok(if self.dir.depth == 0 {
                    Step::Fetch(row.child, false)
                } else {
                    Step::Descend(row.child)
                });
            }
        }
        Ok(Step::Pop)
    }
}
