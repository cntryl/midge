//! A candidate owns its immutable name before the first write. Creation is
//! lazy so a remove-only compaction never leaves an empty file.
use super::{
    invalid, BackgroundWriteLimiter, CompressionPolicy, Fs, FsError, FsPath, MidgeError,
    MidgeResult, Path, ResourceBudget, TableId,
};
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use cntryl_midge_core::io::{stream::FileWriter, Durability};
use cntryl_midge_core::types::{EntryType, RangeTombstone};
use cntryl_midge_table::memtable::size_bound;
use cntryl_midge_table::sst::{
    traits::DynSstWriter,
    v12::{Builder, Stream},
};
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// The most bytes an output may hold. A write that would pass it fails, and
/// the build's owner learns that this, and not I/O, stopped it.
pub(super) struct OutputLimit {
    bytes: u64,
    passed: AtomicBool,
}

impl OutputLimit {
    pub(super) fn new(bytes: u64) -> Arc<Self> {
        Arc::new(Self {
            bytes,
            passed: AtomicBool::new(false),
        })
    }

    pub(super) fn passed(&self) -> bool {
        self.passed.load(Ordering::Relaxed)
    }
}

// Every byte this thread's table outputs accepted.
#[cfg(test)]
thread_local! {
    pub(in crate::selection) static WRITTEN: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

struct Sink {
    fs: Arc<dyn Fs>,
    name: String,
    file: Option<FileWriter>,
    complete: bool,
    length: u64,
    bound: Arc<OutputLimit>,
    limiter: Option<Arc<BackgroundWriteLimiter>>,
    _buffer: ResourceReservation,
}

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.length.saturating_add(bytes.len() as u64) > self.bound.bytes {
            self.bound.passed.store(true, Ordering::Relaxed);
            return Err(io::Error::other("V12 output passed its size limit"));
        }
        if self.file.is_none() {
            let file = super::super::new_file(self.fs.as_ref(), &FsPath::new(&self.name))
                .map_err(io::Error::other)?;
            self.file = Some(FileWriter::new(file));
        }
        let file = self.file.as_mut().expect("opened output");
        let bytes = &bytes[..bytes.len().min(file.write_capacity())];
        if let Some(limiter) = &self.limiter {
            limiter.acquire(bytes.len()).map_err(io::Error::other)?;
        }
        let written = file.write(bytes)?;
        self.length += written as u64;
        #[cfg(test)]
        WRITTEN.set(WRITTEN.get() + written as u64);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.as_mut().map_or(Ok(()), Write::flush)
    }
}

impl Drop for Sink {
    fn drop(&mut self) {
        // A cancelled build or an encoder error can abandon the stream
        // before finish. Only a successful sync hands ownership to the caller.
        if !self.complete {
            let _ = self.discard_failed();
        }
    }
}

impl Sink {
    // A copied or truncated replacement can have the same bytes as the
    // abandoned output. Require identity on both open handles.
    fn discard_failed(&mut self) -> Result<(), FsError> {
        let Some(writer) = self.file.take() else {
            return Ok(());
        };
        let file = writer.into_file();
        let path = FsPath::new(&self.name);
        let Some(identity) = file.file_identity()? else {
            return Ok(());
        };
        let current = self.fs.open_read(&path)?;
        if current.file_identity()? == Some(identity) {
            self.fs.remove_file(&path)?;
        }
        Ok(())
    }

    fn sync(&mut self) -> MidgeResult<()> {
        cntryl_midge_core::failpoints::fail_point!(
            "midge::sst::inject_no_space_on_finish_to_path",
            |_| Err(MidgeError::NoSpace("V12 table finalization failed".into()))
        );
        self.file
            .as_mut()
            .ok_or_else(|| invalid("missing V12 output"))?
            .sync(Durability::Durable)
            .map_err(MidgeError::Io)
    }
}

struct Output {
    stream: Stream<Sink>,
    ranges: Vec<RangeTombstone>,
    range_charge: ResourceReservation,
    name: String,
    budget: ResourceBudget,
    bound: usize,
    estimated: usize,
}

pub(super) fn create(
    fs: Arc<dyn Fs>,
    id: TableId,
    page_bytes: usize,
    compression: CompressionPolicy,
    limiter: Option<Arc<BackgroundWriteLimiter>>,
    bound: Arc<OutputLimit>,
    budget: ResourceBudget,
) -> MidgeResult<Box<dyn DynSstWriter>> {
    let name = id.name();
    let sink = Sink {
        name: name.clone(),
        fs,
        file: None,
        complete: false,
        length: 0,
        bound,
        limiter,
        _buffer: budget.reserve(2 * 64 * 1024, "V12 output file buffers")?,
    };
    let range_charge = budget.reserve(0, "V12 output ranges")?;
    let stream = Builder {
        table: id.table,
        family: id.family,
        page_bytes,
        compression,
    }
    .stream(sink, &budget)?;
    Ok(Box::new(Output {
        stream,
        ranges: Vec::new(),
        range_charge,
        name,
        budget,
        bound: size_bound::FIXED_SST_BYTES,
        estimated: 0,
    }))
}

impl Output {
    fn finish(mut self) -> MidgeResult<Sink> {
        self.ranges.sort_unstable_by(|a, b| {
            a.start
                .cmp(&b.start)
                .then_with(|| b.seq.cmp(&a.seq))
                .then_with(|| a.end.cmp(&b.end))
        });
        let (mut sink, footer) = self.stream.finish_with_sink(&self.ranges)?;
        if footer.length > self.bound as u64 {
            return Err(invalid("V12 output exceeds its admitted extent"));
        }
        sink.sync()?;
        sink.complete = true;
        Ok(sink)
    }
}

impl DynSstWriter for Output {
    fn output_name(&self) -> Option<String> {
        Some(self.name.clone())
    }

    fn estimated_size_bytes(&self) -> usize {
        self.estimated
    }

    fn range_workspace_bytes(&self, count: usize, key_bytes: usize) -> usize {
        // The owned vector and the encoder's scratch coexist at finish.
        size_bound::ranges_bytes(count, key_bytes)
            .saturating_add(Stream::<Sink>::range_workspace_bytes(count, key_bytes))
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

    #[cfg(any(test, feature = "internal-testing"))]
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
            "V12 output ranges",
        )?;
        self.ranges
            .push(RangeTombstone::new(start.to_vec(), end.to_vec(), seq));
        self.bound = self.bound.saturating_add(bytes);
        self.estimated = self.estimated.saturating_add(16 + start.len() + end.len());
        Ok(())
    }

    fn finish_to_path(self: Box<Self>, path: &Path) -> MidgeResult<()> {
        if path != Path::new(&self.name) {
            return Err(invalid("V12 output path changed"));
        }
        self.finish().map(drop)
    }

    fn finish_bytes(self: Box<Self>) -> MidgeResult<Vec<u8>> {
        let budget = self.budget.clone();
        let mut output = self.finish()?;
        let path = FsPath::new(&output.name);
        let file = output.fs.open_read(&path).map_err(FsError::into_midge)?;
        let len = file.len().map_err(FsError::into_midge)?;
        let amount = usize::try_from(len).map_err(|_| invalid("V12 output extent"))?;
        let _copy = budget.reserve(amount.saturating_mul(2), "V12 output copy")?;
        let bytes = file.read_at(0, len).map_err(FsError::into_midge)?;
        if bytes.len() as u64 != len {
            return Err(invalid("short V12 output"));
        }
        drop(file);
        drop(output.file.take());
        output.fs.remove_file(&path).map_err(FsError::into_midge)?;
        Ok(bytes.to_vec())
    }
}
