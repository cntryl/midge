//! In-memory mock filesystem implementation
//!
//! Deterministic, no I/O, suitable for testing.

use super::traits::{
    DirEntry, Durability, File, Fs, FsError, FsPath, FsResult, Metadata, OpenOptions, ReadFs,
};
use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

#[derive(Debug, Clone)]
struct MockFileData {
    data: Vec<u8>,
}

/// In-memory mock filesystem
#[derive(Debug, Clone, Default)]
pub struct MockFs {
    files: Arc<Mutex<HashMap<String, MockFileData>>>,
    exclusive_locks: Arc<Mutex<HashMap<String, Arc<AtomicBool>>>>,
    /// Directories created explicitly. A directory also exists implicitly
    /// while some file lies below it, as on a real filesystem.
    directories: Arc<Mutex<std::collections::BTreeSet<String>>>,
    #[cfg(any(test, feature = "internal-testing"))]
    sync_dir_calls: Arc<Mutex<Vec<(FsPath, Durability)>>>,
    #[cfg(any(test, feature = "internal-testing"))]
    fail_sync_dir: Arc<AtomicBool>,
}

struct MockFsLock(Arc<AtomicBool>);

impl Drop for MockFsLock {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl super::traits::FsLock for MockFsLock {
    fn validate_held(&self) -> FsResult<()> {
        if self.0.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(FsError::Io("mock filesystem lock is no longer held".into()))
        }
    }
}

impl MockFs {
    /// Create a new empty mock filesystem
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Get file contents for testing
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn get_file(&self, path: &str) -> Option<Vec<u8>> {
        self.files.lock().get(path).map(|f| f.data.clone())
    }

    #[cfg(any(test, feature = "internal-testing"))]
    pub fn set_sync_dir_failure(&self, fail: bool) {
        self.fail_sync_dir.store(fail, Ordering::Relaxed);
    }

    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn sync_dir_calls(&self) -> Vec<(FsPath, Durability)> {
        self.sync_dir_calls.lock().clone()
    }
}

fn checked_range(offset: u64, len: u64, file_len: usize) -> FsResult<(usize, usize)> {
    let start = usize::try_from(offset)
        .map_err(|_| FsError::Io("offset does not fit usize".to_string()))?;
    let requested_end = offset
        .checked_add(len)
        .ok_or_else(|| FsError::Io("offset + len overflow".to_string()))?;
    let end = usize::try_from(requested_end)
        .map_err(|_| FsError::Io("end offset does not fit usize".to_string()))?;

    if start > file_len {
        return Err(FsError::Io("offset beyond file".to_string()));
    }

    // RealFs uses an exact positional read, so a range past EOF is an error
    // rather than a short buffer.
    if end > file_len {
        return Err(FsError::Io(format!(
            "read offset={offset} len={len}: unexpected EOF at {file_len}"
        )));
    }

    Ok((start, end))
}

/// Directory sync and selection admission both use `.` for the root.
fn is_root(path: &FsPath) -> bool {
    matches!(path.0.trim_end_matches('/'), "" | ".")
}

/// Key prefix for the children of directory `path`; the root lists all keys.
fn dir_prefix(path: &FsPath) -> String {
    if is_root(path) {
        String::new()
    } else {
        format!("{}/", path.0.trim_end_matches('/'))
    }
}

fn checked_write_start(offset: u64) -> FsResult<usize> {
    usize::try_from(offset).map_err(|_| FsError::Io("offset does not fit usize".to_string()))
}

impl ReadFs for MockFs {
    fn open_read(&self, path: &FsPath) -> FsResult<Box<dyn crate::io::ReadFile + '_>> {
        self.open(path, OpenOptions::READ_ONLY)
            .map(|file| file as Box<dyn crate::io::ReadFile>)
    }

    fn exists(&self, path: &FsPath) -> FsResult<bool> {
        let files = self.files.lock();
        if is_root(path) || files.contains_key(&path.0) {
            return Ok(true);
        }
        let prefix = dir_prefix(path);
        Ok(self.directories.lock().contains(&path.0)
            || files.keys().any(|key| key.starts_with(&prefix)))
    }

    fn metadata(&self, path: &FsPath) -> FsResult<Metadata> {
        let files = self.files.lock();
        if let Some(data) = files.get(&path.0) {
            Ok(Metadata {
                len: data.data.len() as u64,
                is_dir: false,
            })
        } else {
            Err(FsError::NotFound(path.0.clone()))
        }
    }

    fn list_dir(&self, path: &FsPath) -> FsResult<Vec<DirEntry>> {
        // Directories are implicit: a child is a directory when some key
        // continues past it. Return immediate child basenames like RealFs.
        let files = self.files.lock();
        let directories = self.directories.lock();
        let prefix = dir_prefix(path);
        let mut children = std::collections::BTreeMap::new();
        for rest in directories
            .iter()
            .filter_map(|directory| directory.strip_prefix(&prefix))
        {
            let child = rest.split_once('/').map_or(rest, |(child, _)| child);
            children.insert(child.to_string(), true);
        }
        for rest in files.keys().filter_map(|key| key.strip_prefix(&prefix)) {
            match rest.split_once('/') {
                Some((child, _)) => {
                    children.insert(child.to_string(), true);
                }
                None => {
                    children.entry(rest.to_string()).or_insert(false);
                }
            }
        }
        let entries: Vec<_> = children
            .into_iter()
            .map(|(name, is_dir)| DirEntry { name, is_dir })
            .collect();

        if entries.is_empty() && !is_root(path) && !directories.contains(&path.0) {
            return Err(FsError::NotFound(path.0.clone()));
        }

        Ok(entries)
    }
}

impl Fs for MockFs {
    fn persistent_handle_capability(&self) -> Option<&dyn super::traits::PersistentHandleFs> {
        Some(self)
    }

    fn try_lock_exclusive(&self, path: &FsPath) -> FsResult<Box<dyn super::traits::FsLock>> {
        let lock = Arc::clone(
            self.exclusive_locks
                .lock()
                .entry(path.0.clone())
                .or_insert_with(|| Arc::new(AtomicBool::new(false))),
        );
        lock.compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .map_err(|_| FsError::AlreadyExists(path.0.clone()))?;
        Ok(Box::new(MockFsLock(lock)))
    }

    fn open(&self, path: &FsPath, opts: OpenOptions) -> FsResult<Box<dyn File + '_>> {
        let mut files = self.files.lock();

        if opts.create_new && files.contains_key(&path.0) {
            return Err(FsError::AlreadyExists(path.0.clone()));
        }
        if !opts.create && !opts.create_new && !files.contains_key(&path.0) {
            return Err(FsError::NotFound(path.0.clone()));
        }

        let file_data = files
            .entry(path.0.clone())
            .or_insert_with(|| MockFileData { data: Vec::new() });

        if opts.truncate {
            file_data.data.clear();
        }

        Ok(Box::new(MockFile {
            path: path.0.clone(),
            fs: self,
        }))
    }

    fn remove_file(&self, path: &FsPath) -> FsResult<()> {
        let mut files = self.files.lock();
        if files.remove(&path.0).is_none() {
            return Err(FsError::NotFound(path.0.clone()));
        }
        Ok(())
    }

    fn create_dir_all(&self, path: &FsPath) -> FsResult<()> {
        if is_root(path) {
            return Ok(());
        }
        let mut directories = self.directories.lock();
        let mut current = String::new();
        for part in path.0.split('/').filter(|part| !part.is_empty()) {
            if !current.is_empty() {
                current.push('/');
            }
            current.push_str(part);
            directories.insert(current.clone());
        }
        Ok(())
    }

    fn remove_dir_all(&self, path: &FsPath) -> FsResult<()> {
        let mut files = self.files.lock();
        let mut directories = self.directories.lock();
        let before = files.len() + directories.len();
        let prefix = dir_prefix(path);
        files.retain(|k, _| !k.starts_with(&prefix));
        directories.retain(|directory| directory != &path.0 && !directory.starts_with(&prefix));

        if files.len() + directories.len() == before {
            return Err(FsError::NotFound(path.0.clone()));
        }
        Ok(())
    }

    fn sync_dir(&self, path: &FsPath, dur: Durability) -> FsResult<()> {
        #[cfg(any(test, feature = "internal-testing"))]
        {
            self.sync_dir_calls.lock().push((path.clone(), dur));
            if self.fail_sync_dir.load(Ordering::Relaxed) {
                return Err(FsError::Unavailable(
                    "injected directory sync failure".to_string(),
                ));
            }
        }
        #[cfg(not(test))]
        let _ = (path, dur);
        Ok(())
    }

    fn publish_immutable_if_absent(&self, from: &FsPath, to: &FsPath) -> FsResult<()> {
        let mut files = self.files.lock();
        let data = files
            .get(&from.0)
            .cloned()
            .ok_or_else(|| FsError::NotFound(from.0.clone()))?;
        if files.contains_key(&to.0) {
            return Err(FsError::AlreadyExists(to.0.clone()));
        }
        files.insert(to.0.clone(), data);
        Ok(())
    }

    fn rename_atomic(&self, from: &FsPath, to: &FsPath) -> FsResult<()> {
        let mut files = self.files.lock();
        if let Some(data) = files.remove(&from.0) {
            files.insert(to.0.clone(), data);
            Ok(())
        } else {
            Err(FsError::NotFound(from.0.clone()))
        }
    }
}

impl super::traits::PersistentHandleFs for MockFs {
    fn open_persistent(&self, path: &FsPath, opts: OpenOptions) -> FsResult<Box<dyn File>> {
        let mut files = self.files.lock();

        if opts.create_new && files.contains_key(&path.0) {
            return Err(FsError::AlreadyExists(path.0.clone()));
        }
        if !opts.create && !opts.create_new && !files.contains_key(&path.0) {
            return Err(FsError::NotFound(path.0.clone()));
        }

        let file_data = files
            .entry(path.0.clone())
            .or_insert_with(|| MockFileData { data: Vec::new() });

        if opts.truncate {
            file_data.data.clear();
        }
        let readonly_snapshot =
            (opts.mode == super::traits::OpenMode::ReadOnly).then(|| file_data.data.clone());
        drop(files);

        Ok(Box::new(MockPersistentFile {
            path: path.0.clone(),
            files: Arc::clone(&self.files),
            readonly_snapshot,
        }))
    }
}

pub struct MockFile<'a> {
    path: String,
    fs: &'a MockFs,
}

impl crate::io::ReadFile for MockFile<'_> {
    fn read_at(&self, offset: u64, len: u64) -> FsResult<Bytes> {
        let files = self.fs.files.lock();
        if let Some(data) = files.get(&self.path) {
            let (start, end) = checked_range(offset, len, data.data.len())?;
            let slice = &data.data[start..end];
            Ok(Bytes::from(slice.to_vec()))
        } else {
            Err(FsError::NotFound(self.path.clone()))
        }
    }

    fn len(&self) -> FsResult<u64> {
        let files = self.fs.files.lock();
        if let Some(data) = files.get(&self.path) {
            Ok(data.data.len() as u64)
        } else {
            Err(FsError::NotFound(self.path.clone()))
        }
    }
}

impl File for MockFile<'_> {
    fn write_at(&mut self, offset: u64, data: Bytes) -> FsResult<()> {
        let mut files = self.fs.files.lock();
        if let Some(file_data) = files.get_mut(&self.path) {
            let start = checked_write_start(offset)?;
            let end = start
                .checked_add(data.len())
                .ok_or_else(|| FsError::Io("write length overflow".to_string()))?;

            if end > file_data.data.len() {
                file_data.data.resize(end, 0);
            }

            file_data.data[start..end].copy_from_slice(&data);
            Ok(())
        } else {
            Err(FsError::NotFound(self.path.clone()))
        }
    }

    fn truncate(&mut self, len: u64) -> FsResult<()> {
        let len = usize::try_from(len)
            .map_err(|_| FsError::Io("truncate length does not fit usize".to_string()))?;
        let mut files = self.fs.files.lock();
        let file_data = files
            .get_mut(&self.path)
            .ok_or_else(|| FsError::NotFound(self.path.clone()))?;
        file_data.data.resize(len, 0);
        Ok(())
    }

    fn append(&mut self, data: Bytes) -> FsResult<u64> {
        let mut files = self.fs.files.lock();
        if let Some(file_data) = files.get_mut(&self.path) {
            let pos = file_data.data.len() as u64;
            file_data.data.extend_from_slice(&data);
            Ok(pos)
        } else {
            Err(FsError::NotFound(self.path.clone()))
        }
    }

    fn sync(&mut self, _dur: Durability) -> FsResult<()> {
        Ok(())
    }
}

/// Persistent file handle (no lifetime dependency on Fs)
pub struct MockPersistentFile {
    path: String,
    files: Arc<Mutex<HashMap<String, MockFileData>>>,
    readonly_snapshot: Option<Vec<u8>>,
}

impl crate::io::ReadFile for MockPersistentFile {
    fn read_at(&self, offset: u64, len: u64) -> FsResult<Bytes> {
        if let Some(snapshot) = &self.readonly_snapshot {
            let (start, end) = checked_range(offset, len, snapshot.len())?;
            return Ok(Bytes::copy_from_slice(&snapshot[start..end]));
        }
        let files = self.files.lock();
        if let Some(data) = files.get(&self.path) {
            let (start, end) = checked_range(offset, len, data.data.len())?;
            let slice = &data.data[start..end];
            Ok(Bytes::from(slice.to_vec()))
        } else {
            Err(FsError::NotFound(self.path.clone()))
        }
    }

    fn len(&self) -> FsResult<u64> {
        if let Some(snapshot) = &self.readonly_snapshot {
            return Ok(snapshot.len() as u64);
        }
        let files = self.files.lock();
        if let Some(data) = files.get(&self.path) {
            Ok(data.data.len() as u64)
        } else {
            Err(FsError::NotFound(self.path.clone()))
        }
    }
}

impl File for MockPersistentFile {
    fn write_at(&mut self, offset: u64, data: Bytes) -> FsResult<()> {
        if self.readonly_snapshot.is_some() {
            return Err(FsError::Unsupported(
                "cannot write through a read-only persistent mock handle".to_string(),
            ));
        }
        let mut files = self.files.lock();
        if let Some(file_data) = files.get_mut(&self.path) {
            let start = checked_write_start(offset)?;
            let end = start
                .checked_add(data.len())
                .ok_or_else(|| FsError::Io("write length overflow".to_string()))?;

            if end > file_data.data.len() {
                file_data.data.resize(end, 0);
            }

            file_data.data[start..end].copy_from_slice(&data);
            Ok(())
        } else {
            Err(FsError::NotFound(self.path.clone()))
        }
    }

    fn truncate(&mut self, len: u64) -> FsResult<()> {
        if self.readonly_snapshot.is_some() {
            return Err(FsError::Unsupported(
                "cannot truncate through a read-only persistent mock handle".to_string(),
            ));
        }
        let len = usize::try_from(len)
            .map_err(|_| FsError::Io("truncate length does not fit usize".to_string()))?;
        let mut files = self.files.lock();
        let file_data = files
            .get_mut(&self.path)
            .ok_or_else(|| FsError::NotFound(self.path.clone()))?;
        file_data.data.resize(len, 0);
        Ok(())
    }

    fn append(&mut self, data: Bytes) -> FsResult<u64> {
        if self.readonly_snapshot.is_some() {
            return Err(FsError::Unsupported(
                "cannot append through a read-only persistent mock handle".to_string(),
            ));
        }
        let mut files = self.files.lock();
        if let Some(file_data) = files.get_mut(&self.path) {
            let pos = file_data.data.len() as u64;
            file_data.data.extend_from_slice(&data);
            Ok(pos)
        } else {
            Err(FsError::NotFound(self.path.clone()))
        }
    }

    fn sync(&mut self, _dur: Durability) -> FsResult<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::OpenMode;

    #[test]
    fn should_expose_the_same_root_entries_when_listing_dot_and_empty_paths() -> FsResult<()> {
        // Arrange
        let fs = MockFs::new();
        let dot = FsPath::new(".");
        let root = FsPath::new("");
        assert!(fs.exists(&dot)?);
        assert!(fs.list_dir(&dot)?.is_empty());

        // Act
        fs.create_dir_all(&dot)?;
        fs.create_dir_all(&FsPath::new("txn"))?;
        fs.open(
            &FsPath::new("NAMESPACE"),
            OpenOptions {
                mode: OpenMode::ReadWrite,
                create: true,
                create_new: true,
                truncate: false,
            },
        )?;

        // Assert
        for path in [&dot, &root] {
            let entries = fs.list_dir(path)?;
            assert_eq!(entries.len(), 2);
            assert_eq!(entries[0].name, "NAMESPACE");
            assert!(!entries[0].is_dir);
            assert_eq!(entries[1].name, "txn");
            assert!(entries[1].is_dir);
        }
        Ok(())
    }

    #[test]
    fn should_read_written_data_when_writing() -> FsResult<()> {
        // Arrange
        let fs = MockFs::new();
        let path = FsPath::new("test.txt");

        // Act
        let mut file = fs.open(
            &path,
            OpenOptions {
                mode: OpenMode::ReadWrite,
                create: true,
                create_new: false,
                truncate: false,
            },
        )?;

        file.append(Bytes::from("hello"))?;
        drop(file);

        let file = fs.open(
            &path,
            OpenOptions {
                mode: OpenMode::ReadOnly,
                create: false,
                create_new: false,
                truncate: false,
            },
        )?;

        let data = file.read_at(0, 5)?;

        // Assert
        assert_eq!(data, Bytes::from("hello"));
        Ok(())
    }

    #[test]
    fn should_delete_file() -> FsResult<()> {
        // Arrange
        let fs = MockFs::new();
        let path = FsPath::new("test.txt");

        // Act
        let mut file = fs.open(
            &path,
            OpenOptions {
                mode: OpenMode::ReadWrite,
                create: true,
                create_new: false,
                truncate: false,
            },
        )?;
        file.append(Bytes::from("data"))?;
        drop(file);

        fs.remove_file(&path)?;

        // Assert
        assert!(!fs.exists(&path)?);
        Ok(())
    }

    #[test]
    fn should_keep_readonly_persistent_handle_valid_after_unlink() -> FsResult<()> {
        // Arrange
        let fs = MockFs::new();
        let path = FsPath::new("stable.txt");
        let mut writer = fs.open(
            &path,
            OpenOptions {
                mode: OpenMode::ReadWrite,
                create: true,
                create_new: false,
                truncate: false,
            },
        )?;
        writer.append(Bytes::from_static(b"stable bytes"))?;
        drop(writer);
        let reader = crate::io::open_persistent_handle(
            &fs,
            &path,
            OpenOptions {
                mode: OpenMode::ReadOnly,
                create: false,
                create_new: false,
                truncate: false,
            },
        )?;
        fs.remove_file(&path)?;

        // Act
        let bytes = reader.read_at(0, 12)?;

        // Assert
        assert_eq!(bytes.as_ref(), b"stable bytes");
        assert!(!fs.exists(&path)?);
        Ok(())
    }

    #[test]
    fn should_zero_extend_regular_file_when_truncating_to_larger_length() -> FsResult<()> {
        // Arrange
        let fs = MockFs::new();
        let path = FsPath::new("grow-regular.txt");
        let mut file = fs.open(
            &path,
            OpenOptions {
                mode: OpenMode::ReadWrite,
                create: true,
                create_new: false,
                truncate: false,
            },
        )?;
        file.append(Bytes::from_static(b"abc"))?;

        // Act
        file.truncate(5)?;

        // Assert
        assert_eq!(file.len()?, 5);
        assert_eq!(file.read_at(0, 5)?.as_ref(), b"abc\0\0");
        Ok(())
    }

    #[test]
    fn should_zero_extend_persistent_file_when_truncating_to_larger_length() -> FsResult<()> {
        // Arrange
        let fs = MockFs::new();
        let path = FsPath::new("grow-persistent.txt");
        let mut file = crate::io::open_persistent_handle(
            &fs,
            &path,
            OpenOptions {
                mode: OpenMode::ReadWrite,
                create: true,
                create_new: false,
                truncate: false,
            },
        )?;
        file.append(Bytes::from_static(b"abc"))?;

        // Act
        file.truncate(5)?;

        // Assert
        assert_eq!(file.len()?, 5);
        assert_eq!(file.read_at(0, 5)?.as_ref(), b"abc\0\0");
        Ok(())
    }
}
