//! Follow the range directory in physical start order, retaining only one
//! decoded page and the previous start needed to check cross-page ordering.
use super::super::{
    decode_range_tombstones, invalid, range_tombstone_memory_bound, Directory, Kind, MidgeError,
    MidgeResult, Reader, ResourceReservation,
};
use crate::sst::v12::directory::MAX_DEPTH;
use cntryl_midge_core::types::RangeTombstone;
use std::sync::Arc;

struct Branch {
    directory: Directory,
    next: usize,
}

pub(super) struct RangeCursor {
    reader: Arc<Reader<'static>>,
    path: Vec<Branch>,
    _path_charge: ResourceReservation,
    rows: std::vec::IntoIter<RangeTombstone>,
    page_charge: Option<ResourceReservation>,
    previous: Vec<u8>,
    previous_charge: ResourceReservation,
    failed: Option<MidgeError>,
}

impl RangeCursor {
    pub(super) fn new(reader: Arc<Reader<'static>>) -> MidgeResult<Self> {
        let capacity = MAX_DEPTH as usize + 1;
        let path_charge = reader.memory.reserve(
            std::mem::size_of::<Branch>() * capacity,
            "V12 range cursor path",
        )?;
        let previous_charge = reader.memory.reserve(0, "V12 previous range start")?;
        let mut path = Vec::with_capacity(capacity);
        if let Some(handle) = reader.footer.ranges {
            let page = reader.frame(handle, Kind::RangeIndex, None)?;
            path.push(Branch {
                directory: Directory::parse(&page, handle.offset, false)?,
                next: 0,
            });
        }
        Ok(Self {
            reader,
            path,
            _path_charge: path_charge,
            rows: Vec::new().into_iter(),
            page_charge: None,
            previous: Vec::new(),
            previous_charge,
            failed: None,
        })
    }

    fn load_page(&mut self) -> MidgeResult<bool> {
        self.rows = Vec::new().into_iter();
        self.page_charge = None;
        while let Some(branch) = self.path.last_mut() {
            if branch.next == branch.directory.count {
                self.path.pop();
                continue;
            }
            let child = branch.directory.range(branch.next)?.child;
            branch.next += 1;
            let depth = branch.directory.depth;
            if depth != 0 {
                let page = self.reader.read_child(child, Kind::RangeIndex)?;
                let directory = Directory::parse(&page, child.handle.offset, false)?;
                if directory.depth + 1 != depth {
                    return Err(invalid("wrong range depth"));
                }
                self.path.push(Branch { directory, next: 0 });
                continue;
            }
            let page = self.reader.read_child(child, Kind::Ranges)?;
            let charge = self.reader.memory.reserve(
                range_tombstone_memory_bound(page.data()),
                "V12 compaction range page",
            )?;
            self.rows = decode_range_tombstones(page.data())?.into_iter();
            if self.rows.len() == 0 {
                return Err(invalid("empty range page"));
            }
            self.page_charge = Some(charge);
            return Ok(true);
        }
        Ok(false)
    }

    fn advance(&mut self) -> MidgeResult<Option<RangeTombstone>> {
        if self.rows.len() == 0 && !self.load_page()? {
            return Ok(None);
        }
        let row = self.rows.next().ok_or_else(|| invalid("missing range"))?;
        if row.start >= row.end || row.start < self.previous {
            return Err(invalid("unordered or empty range"));
        }
        if row.start.len() > self.previous.capacity() {
            self.previous_charge
                .resize(row.start.len(), "V12 previous range start")?;
            self.previous = Vec::with_capacity(row.start.len());
        }
        self.previous.clear();
        self.previous.extend_from_slice(&row.start);
        Ok(Some(row))
    }
}

impl Iterator for RangeCursor {
    type Item = MidgeResult<RangeTombstone>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(error) = &self.failed {
            return Some(Err(error.replay()));
        }
        match self.advance() {
            Ok(row) => row.map(Ok),
            Err(error) => {
                self.path.clear();
                self.rows = Vec::new().into_iter();
                self.page_charge = None;
                self.failed = Some(error.replay());
                Some(Err(error))
            }
        }
    }
}
