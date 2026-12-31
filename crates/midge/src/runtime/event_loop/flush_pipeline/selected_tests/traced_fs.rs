//! A filesystem that records which bytes of table files each thread reads.
use cntryl_midge_core::{
    io::{
        traits::{DirEntry, Metadata},
        traits::{FsLock, PersistentHandleFs},
        Durability, File, Fs, FsPath, FsResult, OpenOptions, ReadFile, ReadFs,
    },
    simulation::crash_fs::CrashFs,
};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;

#[derive(Clone, Default)]
pub(super) struct ReadTrace(Arc<Mutex<Vec<(ThreadId, String, u64)>>>);

impl ReadTrace {
    pub(super) fn clear(&self) {
        self.0.lock().unwrap().clear();
    }

    /// Bytes of one file read by the calling thread.
    pub(super) fn read_here(&self, path: &str) -> u64 {
        let here = std::thread::current().id();
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(thread, name, _)| *thread == here && name == path)
            .map(|(_, _, bytes)| bytes)
            .sum()
    }
}

pub(super) struct TracedFs {
    pub(super) inner: CrashFs,
    pub(super) trace: ReadTrace,
}

struct TracedFile<'a> {
    inner: Box<dyn File + 'a>,
    path: String,
    trace: ReadTrace,
}

impl TracedFs {
    fn traced<'a>(&self, path: &FsPath, inner: Box<dyn File + 'a>) -> Box<dyn File + 'a> {
        Box::new(TracedFile {
            inner,
            path: path.0.clone(),
            trace: self.trace.clone(),
        })
    }
}

impl ReadFile for TracedFile<'_> {
    fn read_at(&self, offset: u64, len: u64) -> FsResult<bytes::Bytes> {
        let data = self.inner.read_at(offset, len)?;
        self.trace.0.lock().unwrap().push((
            std::thread::current().id(),
            self.path.clone(),
            data.len() as u64,
        ));
        Ok(data)
    }

    fn len(&self) -> FsResult<u64> {
        self.inner.len()
    }
}

impl File for TracedFile<'_> {
    fn write_at(&mut self, offset: u64, data: bytes::Bytes) -> FsResult<()> {
        self.inner.write_at(offset, data)
    }

    fn truncate(&mut self, len: u64) -> FsResult<()> {
        self.inner.truncate(len)
    }

    fn append(&mut self, data: bytes::Bytes) -> FsResult<u64> {
        self.inner.append(data)
    }

    fn sync(&mut self, durability: Durability) -> FsResult<()> {
        self.inner.sync(durability)
    }
}

impl ReadFs for TracedFs {
    fn open_read(&self, path: &FsPath) -> FsResult<Box<dyn ReadFile + '_>> {
        self.open(path, OpenOptions::READ_ONLY)
            .map(|file| file as Box<dyn ReadFile>)
    }

    fn exists(&self, path: &FsPath) -> FsResult<bool> {
        self.inner.exists(path)
    }

    fn metadata(&self, path: &FsPath) -> FsResult<Metadata> {
        self.inner.metadata(path)
    }

    fn list_dir(&self, path: &FsPath) -> FsResult<Vec<DirEntry>> {
        self.inner.list_dir(path)
    }
}

impl PersistentHandleFs for TracedFs {
    fn open_persistent(&self, path: &FsPath, opts: OpenOptions) -> FsResult<Box<dyn File>> {
        let capability = self
            .inner
            .persistent_handle_capability()
            .expect("simulated persistent handles");
        Ok(self.traced(path, capability.open_persistent(path, opts)?))
    }
}

impl Fs for TracedFs {
    fn persistent_handle_capability(&self) -> Option<&dyn PersistentHandleFs> {
        Some(self)
    }

    fn coordination_key(&self) -> u64 {
        self.inner.coordination_key()
    }

    fn try_lock_exclusive(&self, path: &FsPath) -> FsResult<Box<dyn FsLock>> {
        self.inner.try_lock_exclusive(path)
    }

    fn open(&self, path: &FsPath, opts: OpenOptions) -> FsResult<Box<dyn File + '_>> {
        Ok(self.traced(path, self.inner.open(path, opts)?))
    }

    fn remove_file(&self, path: &FsPath) -> FsResult<()> {
        self.inner.remove_file(path)
    }

    fn create_dir_all(&self, path: &FsPath) -> FsResult<()> {
        self.inner.create_dir_all(path)
    }

    fn remove_dir_all(&self, path: &FsPath) -> FsResult<()> {
        self.inner.remove_dir_all(path)
    }

    fn sync_dir(&self, path: &FsPath, durability: Durability) -> FsResult<()> {
        self.inner.sync_dir(path, durability)
    }

    fn publish_immutable_if_absent(&self, from: &FsPath, to: &FsPath) -> FsResult<()> {
        self.inner.publish_immutable_if_absent(from, to)
    }

    fn rename_atomic(&self, from: &FsPath, to: &FsPath) -> FsResult<()> {
        self.inner.rename_atomic(from, to)
    }
}
