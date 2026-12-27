//! Count actual writes to the local Midge cache, WAL, SSTs and metadata,
//! including files subsequently replaced or removed.
use cntryl_midge::Bytes;
use cntryl_midge_core::io::traits::{
    DirEntry, Durability, File, Fs, FsLock, FsPath, FsResult, HostAddressing, Metadata,
    OpenOptions, PersistentHandleFs, ReadFile, ReadFs,
};
use cntryl_midge_core::io::RealFs;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

pub struct Files {
    pub fs: RealFs,
    pub written: Arc<AtomicU64>,
}

struct Metered<'a> {
    file: Box<dyn File + 'a>,
    written: Arc<AtomicU64>,
}

impl ReadFile for Metered<'_> {
    fn read_at(&self, offset: u64, len: u64) -> FsResult<Bytes> {
        self.file.read_at(offset, len)
    }

    fn len(&self) -> FsResult<u64> {
        self.file.len()
    }

    fn has_read_ahead(&self) -> bool {
        self.file.has_read_ahead()
    }
}

impl File for Metered<'_> {
    fn write_at(&mut self, offset: u64, data: Bytes) -> FsResult<()> {
        self.written.fetch_add(data.len() as u64, Ordering::Relaxed);
        self.file.write_at(offset, data)
    }

    fn append(&mut self, data: Bytes) -> FsResult<u64> {
        self.written.fetch_add(data.len() as u64, Ordering::Relaxed);
        self.file.append(data)
    }

    fn truncate(&mut self, len: u64) -> FsResult<()> {
        self.file.truncate(len)
    }

    fn sync(&mut self, dur: Durability) -> FsResult<()> {
        self.file.sync(dur)
    }
}

impl ReadFs for Files {
    fn open_read(&self, path: &FsPath) -> FsResult<Box<dyn ReadFile + '_>> {
        self.fs.open_read(path)
    }

    fn exists(&self, path: &FsPath) -> FsResult<bool> {
        self.fs.exists(path)
    }

    fn metadata(&self, path: &FsPath) -> FsResult<Metadata> {
        self.fs.metadata(path)
    }

    fn list_dir(&self, path: &FsPath) -> FsResult<Vec<DirEntry>> {
        self.fs.list_dir(path)
    }
}

impl PersistentHandleFs for Files {
    fn open_persistent(&self, path: &FsPath, opts: OpenOptions) -> FsResult<Box<dyn File>> {
        Ok(Box::new(Metered {
            file: self.fs.open_persistent(path, opts)?,
            written: self.written.clone(),
        }))
    }
}

impl Fs for Files {
    fn persistent_handle_capability(&self) -> Option<&dyn PersistentHandleFs> {
        Some(self)
    }

    fn host_addressing(&self) -> Option<HostAddressing<'_>> {
        self.fs.host_addressing()
    }

    fn coordination_key(&self) -> u64 {
        self.fs.coordination_key()
    }

    fn try_lock_exclusive(&self, path: &FsPath) -> FsResult<Box<dyn FsLock>> {
        self.fs.try_lock_exclusive(path)
    }

    fn open(&self, path: &FsPath, opts: OpenOptions) -> FsResult<Box<dyn File + '_>> {
        Ok(Box::new(Metered {
            file: self.fs.open(path, opts)?,
            written: self.written.clone(),
        }))
    }

    fn remove_file(&self, path: &FsPath) -> FsResult<()> {
        self.fs.remove_file(path)
    }

    fn create_dir_all(&self, path: &FsPath) -> FsResult<()> {
        self.fs.create_dir_all(path)
    }

    fn remove_dir_all(&self, path: &FsPath) -> FsResult<()> {
        self.fs.remove_dir_all(path)
    }

    fn sync_dir(&self, path: &FsPath, dur: Durability) -> FsResult<()> {
        self.fs.sync_dir(path, dur)
    }

    fn publish_immutable_if_absent(&self, from: &FsPath, to: &FsPath) -> FsResult<()> {
        self.fs.publish_immutable_if_absent(from, to)
    }

    fn rename_atomic(&self, from: &FsPath, to: &FsPath) -> FsResult<()> {
        self.fs.rename_atomic(from, to)
    }
}
