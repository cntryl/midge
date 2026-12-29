//! Path-named V6 tables for tests that drive the compaction executor without a
//! catalog. Production compaction reads selected tables through `TableFactory`,
//! which only opens the names a catalog selected.
use bytes::Bytes;
use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_core::io::{Durability, Fs, FsError, FsResult, ReadFile};
use cntryl_midge_core::types::{EntryType, RangeTombstone};
use cntryl_midge_table::memtable::size_bound;
use cntryl_midge_table::sst::fs::fs_relative_sst_path;
use cntryl_midge_table::sst::traits::{CompactionCursors, DynSstWriter, SstFactory, SstReaderExt};
use cntryl_midge_table::sst::v6::{Builder, Reader, Stream};
use std::path::Path;
use std::sync::Arc;

const TABLE: [u8; 16] = [7; 16];
const FAMILY: u32 = 0;

#[derive(Clone)]
pub(crate) struct V6Factory {
    fs: Arc<dyn Fs>,
    page_bytes: usize,
    compression: CompressionPolicy,
}

struct Bytes6(Bytes);

impl ReadFile for Bytes6 {
    fn read_at(&self, offset: u64, len: u64) -> FsResult<Bytes> {
        let start = usize::try_from(offset)
            .unwrap_or(usize::MAX)
            .min(self.0.len());
        let end = start
            .saturating_add(usize::try_from(len).unwrap_or(usize::MAX))
            .min(self.0.len());
        Ok(self.0.slice(start..end))
    }

    fn len(&self) -> FsResult<u64> {
        Ok(self.0.len() as u64)
    }
}

impl V6Factory {
    pub(crate) fn new(fs: Arc<dyn Fs>, page_bytes: usize) -> Self {
        Self {
            fs,
            page_bytes,
            compression: CompressionPolicy::None,
        }
    }

    pub(crate) fn with_compression_policy(mut self, compression: CompressionPolicy) -> Self {
        self.compression = compression;
        self
    }

    fn reader(&self, path: &Path, budget: ResourceBudget) -> MidgeResult<Reader<'static>> {
        let path = fs_relative_sst_path(&self.fs, path)?;
        let file = self.fs.open_read(&path).map_err(FsError::into_midge)?;
        let len = file.len().map_err(FsError::into_midge)?;
        let bytes = file.read_at(0, len).map_err(FsError::into_midge)?;
        Reader::open(Box::new(Bytes6(bytes)), TABLE, FAMILY, budget.into())
    }
}

/// Logical bounds and size of one finished table.
pub(crate) struct Summary {
    pub(crate) size_bytes: u64,
    pub(crate) smallest_key: Vec<u8>,
    pub(crate) largest_key: Vec<u8>,
}

pub(crate) fn summarize(fs: Arc<dyn Fs>, name: &str) -> MidgeResult<Summary> {
    let reader =
        V6Factory::new(fs, 4096).reader(Path::new(name), ResourceBudget::new(usize::MAX))?;
    let properties = reader.properties()?;
    Ok(Summary {
        size_bytes: properties.file_bytes,
        smallest_key: properties.lower.to_vec(),
        largest_key: properties.upper.to_vec(),
    })
}

struct Writer {
    fs: Arc<dyn Fs>,
    stream: Stream<Vec<u8>>,
    ranges: Vec<RangeTombstone>,
    range_charge: ResourceReservation,
    bound: usize,
    estimated: usize,
}

impl Writer {
    fn finish(mut self) -> MidgeResult<(Arc<dyn Fs>, Vec<u8>)> {
        self.ranges.sort_unstable_by(|a, b| {
            a.start
                .cmp(&b.start)
                .then_with(|| b.seq.cmp(&a.seq))
                .then_with(|| a.end.cmp(&b.end))
        });
        let (bytes, _) = self.stream.finish_with_sink(&self.ranges)?;
        Ok((self.fs, bytes))
    }
}

impl DynSstWriter for Writer {
    fn estimated_size_bytes(&self) -> usize {
        self.estimated
    }

    fn range_workspace_bytes(&self, count: usize, key_bytes: usize) -> usize {
        size_bound::ranges_bytes(count, key_bytes)
            .saturating_add(Stream::<Vec<u8>>::range_workspace_bytes(count, key_bytes))
    }

    fn encoded_size_upper_bound(&self) -> Option<usize> {
        Some(self.bound)
    }

    fn encoded_size_upper_bound_after_sorted_entry(
        &self,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Option<usize> {
        Some(self.bound.saturating_add(size_bound::point_bytes(
            key.len(),
            value.map_or(0, <[u8]>::len),
        )))
    }

    fn additional_range_tombstone_size_upper_bound(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Option<usize> {
        Some(size_bound::range_bytes(start.len(), end.len()))
    }

    fn add_with_meta(
        &mut self,
        key: &[u8],
        value: Option<&[u8]>,
        seq: u64,
        op_type: EntryType,
        expiration: Option<u64>,
    ) -> MidgeResult<()> {
        self.add_sorted_with_meta(key, value, seq, op_type, expiration)
    }

    fn add_sorted_with_meta(
        &mut self,
        key: &[u8],
        value: Option<&[u8]>,
        seq: u64,
        op_type: EntryType,
        expiration: Option<u64>,
    ) -> MidgeResult<()> {
        let len = value.map_or(0, <[u8]>::len);
        self.stream
            .push_borrowed(key, value, seq, op_type, expiration)?;
        self.bound = self
            .bound
            .saturating_add(size_bound::point_bytes(key.len(), len));
        self.estimated = self.estimated.saturating_add(32 + key.len() + len);
        Ok(())
    }

    fn add_range_tombstone(&mut self, start: &[u8], end: &[u8], seq: u64) -> MidgeResult<()> {
        let bytes = size_bound::range_bytes(start.len(), end.len());
        self.range_charge.resize(
            self.range_charge.bytes().saturating_add(bytes),
            "test table ranges",
        )?;
        self.ranges
            .push(RangeTombstone::new(start.to_vec(), end.to_vec(), seq));
        self.bound = self.bound.saturating_add(bytes);
        self.estimated = self.estimated.saturating_add(16 + start.len() + end.len());
        Ok(())
    }

    fn finish_to_path(self: Box<Self>, path: &Path) -> MidgeResult<()> {
        let (fs, bytes) = self.finish()?;
        let path = fs_relative_sst_path(&fs, path)?;
        if let Some((parent, _)) = path.0.rsplit_once('/') {
            fs.create_dir_all(&cntryl_midge_core::io::FsPath::new(parent))
                .map_err(FsError::into_midge)?;
        }
        let mut file = fs
            .open(
                &path,
                cntryl_midge_core::io::OpenOptions {
                    mode: cntryl_midge_core::io::OpenMode::ReadWrite,
                    create: true,
                    create_new: false,
                    truncate: true,
                },
            )
            .map_err(FsError::into_midge)?;
        file.write_at(0, Bytes::from(bytes))
            .and_then(|()| file.sync(Durability::Durable))
            .map_err(FsError::into_midge)
    }

    fn finish_bytes(self: Box<Self>) -> MidgeResult<Vec<u8>> {
        self.finish().map(|(_, bytes)| bytes)
    }
}

impl SstFactory for V6Factory {
    fn fork_for_worker(&self) -> Option<Arc<dyn SstFactory>> {
        Some(Arc::new(self.clone()))
    }

    fn output_fs(&self) -> Arc<dyn Fs> {
        self.fs.clone()
    }

    fn compaction_scratch_cleanup_verified(&self) -> bool {
        true
    }

    fn create(&self) -> MidgeResult<Box<dyn DynSstWriter>> {
        self.create_for_compaction(ResourceBudget::new(usize::MAX))
    }

    fn create_for_compaction(&self, budget: ResourceBudget) -> MidgeResult<Box<dyn DynSstWriter>> {
        let range_charge = budget.reserve(0, "test table ranges")?;
        let stream = Builder {
            table: TABLE,
            family: FAMILY,
            page_bytes: self.page_bytes,
            compression: self.compression.clone(),
        }
        .stream(Vec::new(), &budget)?;
        Ok(Box::new(Writer {
            fs: self.fs.clone(),
            stream,
            ranges: Vec::new(),
            range_charge,
            bound: size_bound::FIXED_SST_BYTES,
            estimated: 0,
        }))
    }

    fn open_for_compaction(
        &self,
        path: &Path,
        budget: ResourceBudget,
    ) -> MidgeResult<Box<dyn SstReaderExt>> {
        self.reader(path, budget)?.into_compaction()
    }

    fn open_compaction_cursors(
        &self,
        path: &Path,
        budget: ResourceBudget,
    ) -> MidgeResult<CompactionCursors> {
        self.reader(path, budget)?.compaction_cursors()
    }

    fn open(&self, path: &Path) -> MidgeResult<Box<dyn SstReaderExt>> {
        self.open_for_compaction(path, ResourceBudget::new(usize::MAX))
    }
}
