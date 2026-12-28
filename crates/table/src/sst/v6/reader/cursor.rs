//! A raw merge walks one path through the point index at a time. Keep the
//! directory pages pinned and reconstruct fences in a single reusable buffer.
use super::{
    invalid, BlockHandle, Child, Directory, Kind, MidgeError, MidgeResult, Page, Reader,
    ResourceReservation,
};
use crate::sst::fs::reader_io::RawRows;
use crate::sst::traits::RawSstVersion;
use crate::sst::v6::directory::MAX_DEPTH;
use std::sync::Arc;

struct Branch {
    page: Arc<Page>,
    offset: u64,
    next: usize,
}

impl Branch {
    fn directory(&self) -> MidgeResult<Directory<'_>> {
        Directory::parse(self.page.data(), self.offset, self.page.ordinal, true)
    }
}

pub struct RawCursor<'a> {
    reader: Reader<'a>,
    start: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    path: Vec<Branch>,
    fence: Vec<u8>,
    fence_charge: ResourceReservation,
    _bounds: ResourceReservation,
    block: Option<Arc<Page>>,
    rows: RawRows,
    failed: Option<MidgeError>,
}

impl<'a> Reader<'a> {
    /// Stream physical versions in compaction order over `[start, end)`.
    /// The reader's memory budget covers the path, scratch and yielded row.
    ///
    /// # Errors
    /// Refuses a corrupt index, failed read or insufficient memory.
    pub fn raw_version_cursor(
        self,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
    ) -> MidgeResult<RawCursor<'a>> {
        let capacity = MAX_DEPTH as usize + 1;
        let bytes = std::mem::size_of::<Branch>() * capacity
            + start.as_ref().map_or(0, Vec::capacity)
            + end.as_ref().map_or(0, Vec::capacity);
        let bounds = self
            .memory
            .reserve(bytes, "V6 raw cursor path and bounds")?;
        let fence_charge = self.memory.reserve(0, "V6 raw cursor fence")?;
        let root = self.footer.points;
        let mut cursor = RawCursor {
            reader: self.without_cache(),
            start,
            end,
            path: Vec::with_capacity(capacity),
            fence: Vec::new(),
            fence_charge,
            _bounds: bounds,
            block: None,
            rows: RawRows::default(),
            failed: None,
        };
        if let Some(handle) = root {
            if !matches!((&cursor.start, &cursor.end), (Some(a),Some(b)) if a >= b) {
                cursor.push(handle, None, None)?;
            }
        }
        Ok(cursor)
    }
}

impl RawCursor<'_> {
    fn push(
        &mut self,
        handle: BlockHandle,
        ordinal: Option<u32>,
        depth: Option<u32>,
    ) -> MidgeResult<()> {
        let page = self.reader.frame(handle, Kind::PointIndex, ordinal)?;
        let mut branch = Branch {
            page,
            offset: handle.offset,
            next: 0,
        };
        let dir = branch.directory()?;
        if depth.is_some_and(|expected| dir.depth != expected) {
            return Err(invalid("wrong point depth"));
        }
        if dir.key_bound() > self.fence.capacity() {
            self.fence_charge
                .resize(dir.key_bound(), "V6 raw cursor fence")?;
            self.fence = Vec::with_capacity(dir.key_bound());
        }
        if let Some(start) = &self.start {
            branch.next = dir.seek(start, u64::MAX, &mut self.fence)?;
        }
        self.path.push(branch);
        Ok(())
    }

    fn next_leaf(&mut self) -> MidgeResult<Option<Child>> {
        while let Some(branch) = self.path.last_mut() {
            let dir = branch.directory()?;
            if branch.next == dir.count {
                self.path.pop();
                continue;
            }
            let child = dir.point(branch.next, &mut self.fence)?.child;
            let depth = dir.depth;
            branch.next += 1;
            if depth == 0 {
                return Ok(Some(child));
            }
            self.push(child.handle, Some(child.ordinal), Some(depth - 1))?;
        }
        Ok(None)
    }

    fn advance(&mut self) -> MidgeResult<Option<RawSstVersion>> {
        loop {
            if let Some(page) = &self.block {
                if let Some(row) = self.rows.next(
                    &page.data,
                    Some(&self.reader.memory),
                    self.start.as_deref(),
                    None,
                )? {
                    if self.end.as_ref().is_some_and(|end| &row.key >= end) {
                        self.path.clear();
                        self.block = None;
                        self.rows = RawRows::default();
                        return Ok(None);
                    }
                    return Ok(Some(row));
                }
            }
            self.rows = RawRows::default();
            self.block = None;
            let Some(child) = self.next_leaf()? else {
                return Ok(None);
            };
            self.block = Some(self.reader.child(child, Kind::Points)?);
        }
    }
}

impl Iterator for RawCursor<'_> {
    type Item = MidgeResult<RawSstVersion>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(error) = &self.failed {
            return Some(Err(error.replay()));
        }
        match self.advance() {
            Ok(row) => row.map(Ok),
            Err(error) => {
                self.path.clear();
                self.block = None;
                self.rows = RawRows::default();
                self.failed = Some(error.replay());
                Some(Err(error))
            }
        }
    }
}
