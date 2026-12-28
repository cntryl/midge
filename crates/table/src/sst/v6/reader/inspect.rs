//! Inspection reads the same checked directory records used by point lookups.
//! The visitor borrows one fence at a time and may stop before the next I/O.
use super::{invalid, BlockHandle, Bytes, Child, Directory, Kind, MidgeResult, Page, Reader};
use std::sync::Arc;

#[derive(Debug)]
pub struct Properties {
    pub table: [u8; 16],
    pub family: u32,
    pub file_bytes: u64,
    pub data_pages: u32,
    pub points: u64,
    pub ranges: u64,
    pub min_sequence: u64,
    pub max_sequence: u64,
    pub earliest_expiry: Option<u64>,
    pub lower: Bytes,
    pub upper: Bytes,
}

#[derive(Clone, Copy, Debug)]
pub enum Boundary<'a> {
    Point {
        upper: &'a [u8],
        sequence: u64,
        continues: bool,
        filter_bytes: usize,
    },
    Range {
        start: &'a [u8],
        end: &'a [u8],
        min_sequence: u64,
        max_sequence: u64,
    },
}

pub struct IndexEntry<'a> {
    pub boundary: Boundary<'a>,
    child: Child,
    kind: Kind,
    table: [u8; 16],
    family: u32,
}

impl IndexEntry<'_> {
    #[must_use]
    pub fn ordinal(&self) -> u32 {
        self.child.ordinal
    }

    #[must_use]
    pub fn handle(&self) -> BlockHandle {
        self.child.handle
    }
}

impl Reader<'_> {
    /// Return the stored summary. The bounds pin the charged properties page.
    ///
    /// # Errors
    /// Rejects invalid properties, read failures or insufficient memory.
    pub fn properties(&self) -> MidgeResult<Properties> {
        let page = self.frame(self.footer.properties, Kind::Properties, None)?;
        self.parse_properties(&page)
    }

    /// Walk point and range leaves without decoding their data pages.
    ///
    /// # Errors
    /// Propagates invalid directory, I/O, budget and consumer failures.
    pub fn visit_index(
        &self,
        mut visit: impl FnMut(IndexEntry<'_>) -> MidgeResult<bool>,
    ) -> MidgeResult<()> {
        for (handle, kind) in [
            (self.footer.points, Kind::PointIndex),
            (self.footer.ranges, Kind::RangeIndex),
        ] {
            if let Some(handle) = handle {
                if !self.inspect(handle, kind, None, None, &mut visit)? {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Read one indexed data block and verify its kind, ordinal and checksum.
    ///
    /// # Errors
    /// Refuses foreign table entries or a failed page read.
    pub fn read_indexed(&self, entry: &IndexEntry<'_>) -> MidgeResult<Arc<Page>> {
        if entry.table != self.footer.table || entry.family != self.family {
            return Err(invalid("foreign index entry"));
        }
        self.child(entry.child, entry.kind)
    }

    fn inspect(
        &self,
        handle: BlockHandle,
        kind: Kind,
        ordinal: Option<u32>,
        depth: Option<u32>,
        visit: &mut impl FnMut(IndexEntry<'_>) -> MidgeResult<bool>,
    ) -> MidgeResult<bool> {
        let page = self.frame(handle, kind, ordinal)?;
        let points = kind == Kind::PointIndex;
        let dir = Directory::parse(page.data(), handle.offset, page.ordinal, points)?;
        if depth.is_some_and(|expected| expected != dir.depth) {
            return Err(invalid("incorrect inspection depth"));
        }
        let scratch = if points { dir.key_bound() } else { 0 };
        let _charge = self.memory.reserve(scratch, "V6 index fence")?;
        let mut upper = Vec::with_capacity(scratch);
        for i in 0..dir.count {
            let (child, boundary) = if points {
                let row = dir.point(i, &mut upper)?;
                (
                    row.child,
                    Boundary::Point {
                        upper: &upper,
                        sequence: row.sequence,
                        continues: row.continues,
                        filter_bytes: row.bloom.len(),
                    },
                )
            } else {
                let row = dir.range(i)?;
                (
                    row.child,
                    Boundary::Range {
                        start: row.start,
                        end: row.end,
                        min_sequence: row.min,
                        max_sequence: row.max,
                    },
                )
            };
            let more = if dir.depth == 0 {
                visit(IndexEntry {
                    child,
                    boundary,
                    kind: if points { Kind::Points } else { Kind::Ranges },
                    table: self.footer.table,
                    family: self.family,
                })?
            } else {
                self.inspect(
                    child.handle,
                    kind,
                    Some(child.ordinal),
                    Some(dir.depth - 1),
                    visit,
                )?
            };
            if !more {
                return Ok(false);
            }
        }
        Ok(true)
    }
}
