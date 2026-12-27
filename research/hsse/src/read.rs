use crate::engine::{Entry, Location, Record, Snapshot};
use crate::{Error, Key, Result, Row, Trainer};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::io::Cursor;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Router {
    Directory,
    Optical,
}

type Records = Arc<Vec<Record>>;

pub(crate) struct Cache {
    limit: usize,
    used: usize,
    order: VecDeque<u64>,
    strips: HashMap<u64, (Records, usize)>,
}

impl Cache {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            used: 0,
            order: VecDeque::new(),
            strips: HashMap::new(),
        }
    }

    pub fn clear(&mut self) {
        self.used = 0;
        self.order.clear();
        self.strips.clear();
    }

    fn insert(&mut self, id: u64, data: &Records) {
        let bytes = 128
            + data.capacity() * size_of::<Record>()
            + data
                .iter()
                .map(|r| r.key.capacity() + r.value.as_ref().map_or(0, |v| v.len()))
                .sum::<usize>();
        if bytes > self.limit {
            return;
        }
        while self.used > self.limit - bytes {
            let evict = self.order.pop_front().expect("cached strip");
            self.used -= self.strips.remove(&evict).unwrap().1;
        }
        self.used += bytes;
        self.order.push_back(id);
        self.strips.insert(id, (data.clone(), bytes));
    }
}

impl Snapshot {
    /// # Errors
    /// Propagates any error from the page reader.
    pub fn query<T>(
        &self,
        router: Router,
        read: impl FnOnce(&mut Query<'_>) -> Result<T>,
    ) -> Result<T> {
        read(&mut Query::new(self, router))
    }

    /// A failed page contributes nothing, even when some of its lookups succeeded.
    ///
    /// # Errors
    /// Propagates a read error or rejects a page that exceeds the training budget.
    pub fn train<T>(
        &self,
        trainer: &mut Trainer,
        read: impl FnOnce(&mut Query<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut query = Query::new(self, Router::Directory);
        query.touched = Some(BTreeSet::new());
        let result = read(&mut query)?;
        trainer.observe(query.touched.take().ok_or(Error::Corrupt)?)?;
        Ok(result)
    }

    fn fetch(&self, id: u64) -> Result<Records> {
        let mut shared = self.shared.lock().unwrap();
        if let Some((records, _)) = shared.cache.strips.get(&id) {
            return Ok(records.clone());
        }
        let strip = self.view.strips.get(&id).ok_or(Error::Corrupt)?;
        let file = self
            .view
            .files
            .get(&strip.object.id)
            .ok_or(Error::Corrupt)?;
        let bytes = shared
            .store
            .range(file, strip.object, strip.offset, strip.len)?;
        let (body, footer) = bytes.split_at(bytes.len().checked_sub(4).ok_or(Error::Corrupt)?);
        if footer != strip.checksum.to_le_bytes() || crc32c::crc32c(body) != strip.checksum {
            return Err(Error::Corrupt);
        }
        let mut input = Cursor::new(body);
        let mut records = Vec::with_capacity(strip.records);
        for _ in 0..strip.records {
            let record: Record = rmp_serde::from_read(&mut input)?;
            if record.seq < strip.first_seq
                || record.seq > strip.last_seq
                || record.seq > self.view.sequence
                || record.key < strip.low
                || record.key > strip.high
            {
                return Err(Error::Corrupt);
            }
            records.push(record);
        }
        if input.position() != body.len() as u64 {
            return Err(Error::Corrupt);
        }
        let data = Arc::new(records);
        shared.cache.insert(id, &data);
        Ok(data)
    }
}

/// Exact moments over the covering strip IDs. With positive count, zero
/// variance proves that every contribution belongs to the same strip.
#[derive(Default)]
struct Coverage {
    count: u128,
    sum: u128,
    squares: u128,
}

impl Coverage {
    fn add(&mut self, id: u64) -> Option<()> {
        let id = u128::from(id);
        self.count = self.count.checked_add(1)?;
        self.sum = self.sum.checked_add(id)?;
        self.squares = self.squares.checked_add(id.checked_mul(id)?)?;
        Some(())
    }

    fn route(&self) -> Option<Route> {
        if self.count == 0 {
            return Some(Route::Empty);
        }
        if self.count.checked_mul(self.squares)? == self.sum.checked_mul(self.sum)? {
            return Some(Route::Single(u64::try_from(self.sum / self.count).ok()?));
        }
        None
    }
}

enum Route {
    Empty,
    Single(u64),
}

pub struct Query<'a> {
    snapshot: &'a Snapshot,
    router: Router,
    page: HashMap<u64, Records>,
    touched: Option<BTreeSet<Key>>,
}

impl<'a> Query<'a> {
    pub(crate) fn new(snapshot: &'a Snapshot, router: Router) -> Self {
        Self {
            snapshot,
            router,
            page: HashMap::new(),
            touched: None,
        }
    }

    fn strip(&mut self, id: u64) -> Result<&[Record]> {
        if let std::collections::hash_map::Entry::Vacant(entry) = self.page.entry(id) {
            entry.insert(self.snapshot.fetch(id)?);
        }
        Ok(&self.page[&id])
    }

    pub(crate) fn record(&mut self, key: &[u8], loc: Location) -> Result<&Record> {
        let record = self.strip(loc.strip)?.get(loc.slot).ok_or(Error::Corrupt)?;
        if record.key != key || record.seq != loc.seq {
            return Err(Error::Corrupt);
        }
        Ok(record)
    }

    fn route(&self, entries: &[(&Key, &Entry)]) -> Option<Route> {
        if self.router == Router::Directory {
            return None;
        }
        let mut coverage = Coverage::default();
        for &(key, entry) in entries {
            if entry.versions.len() != 1
                || entry.copy.is_some() && entry.valid_copy().is_none()
                || self
                    .snapshot
                    .view
                    .ranges
                    .iter()
                    .any(|range| range.covers(key))
            {
                return None;
            }
            coverage.add(entry.valid_copy().unwrap_or_else(|| entry.current()).strip)?;
        }
        coverage.route()
    }

    fn resolve(&mut self, key: &[u8], entry: &Entry, direct: bool) -> Result<Option<Vec<u8>>> {
        if let Some(touched) = &mut self.touched {
            touched.insert(key.to_vec());
        }
        let now = self.snapshot.now;
        let deleted = !direct
            && self
                .snapshot
                .view
                .ranges
                .iter()
                .any(|range| range.seq >= entry.current().seq && range.covers(key));
        let mut loc = entry.current();
        if direct {
            loc = entry.valid_copy().unwrap_or(loc);
        } else {
            // Verify all overlapping versions before selecting the newest.
            for &old in &entry.versions[..entry.versions.len() - 1] {
                self.record(key, old)?;
            }
        }
        let record = self.record(key, loc)?;
        if deleted || record.expires.is_some_and(|expires| expires <= now) {
            return Ok(None);
        }
        Ok(record.value.as_ref().map(|v| v.to_vec()))
    }

    /// # Errors
    /// Returns a storage error if a required strip cannot be read or verified.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let Some((key, entry)) = self.snapshot.view.directory.get_key_value(key) else {
            return Ok(None);
        };
        let direct = matches!(self.route(&[(key, entry)]), Some(Route::Single(_)));
        self.resolve(key, entry, direct)
    }

    /// Inclusive lower, exclusive upper. The limit applies after visibility.
    ///
    /// # Errors
    /// Rejects reversed bounds and propagates failed strip reads.
    pub fn scan(&mut self, start: &[u8], end: &[u8], limit: usize) -> Result<Vec<Row>> {
        if start > end {
            return Err(Error::Invalid("reversed scan"));
        }
        let entries: Vec<_> = self
            .snapshot
            .view
            .directory
            .range::<[u8], _>((
                std::ops::Bound::Included(start),
                std::ops::Bound::Excluded(end),
            ))
            .collect();
        let route = self.route(&entries);
        if limit == 0 || matches!(route, Some(Route::Empty)) {
            return Ok(Vec::new());
        }
        let fast = if let Some(Route::Single(id)) = route {
            self.strip(id)?;
            true
        } else {
            false
        };
        let mut rows = Vec::new();
        for (key, entry) in entries {
            if let Some(value) = self.resolve(key, entry, fast)? {
                rows.push((key.clone(), value));
                if rows.len() == limit {
                    break;
                }
            }
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_fall_back_when_strip_sums_overflow_or_different_sets_share_a_mean() {
        // Arrange
        let mut coverage = Coverage::default();
        assert!(matches!(coverage.route(), Some(Route::Empty)));

        // Act
        coverage.add(3).unwrap();
        coverage.add(3).unwrap();
        assert!(matches!(coverage.route(), Some(Route::Single(3))));
        coverage.add(1).unwrap();
        coverage.add(5).unwrap();

        // Assert
        assert!(coverage.route().is_none());
        let mut large = Coverage::default();
        large.add(u64::MAX).unwrap();
        assert!(large.add(u64::MAX).is_none());
    }
}
