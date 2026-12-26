//! An owned reference to one file in a filesystem, for work that outlives
//! the call that named it (queued uploads, deferred readbacks).

use super::{Fs, FsPath, FsResult};
use bytes::Bytes;
use std::sync::Arc;

#[derive(Clone)]
pub struct FsLocation {
    fs: Arc<dyn Fs>,
    path: FsPath,
}

impl FsLocation {
    pub fn new(fs: Arc<dyn Fs>, path: FsPath) -> Self {
        Self { fs, path }
    }

    /// The host file at `path`, through a root at its parent directory.
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn host_file(path: &std::path::Path) -> Self {
        let parent = path.parent().expect("host file has a parent directory");
        let name = path.file_name().expect("host file has a name");
        Self::new(
            super::real::test_root(parent),
            FsPath::new(name.to_string_lossy()),
        )
    }

    pub fn read_all(&self) -> FsResult<Bytes> {
        super::read_all(self.fs.as_ref(), &self.path)
    }

    pub fn read_exact_size(&self, expected: u64) -> FsResult<Bytes> {
        let file = self.fs.open(&self.path, super::OpenOptions::READ_ONLY)?;
        if file.len()? != expected {
            return Err(super::FsError::Corruption(
                "upload source size changed".into(),
            ));
        }
        let bytes = file.read_at(0, expected)?;
        if bytes.len() as u64 != expected || file.len()? != expected {
            return Err(super::FsError::Corruption(
                "upload source size changed during read".into(),
            ));
        }
        Ok(bytes)
    }

    /// A handle that owns its access to this file, for reads in several steps.
    pub fn open_persistent(&self) -> FsResult<Arc<dyn super::File>> {
        super::open_persistent_handle(self.fs.as_ref(), &self.path, super::OpenOptions::READ_ONLY)
            .map(Arc::from)
    }

    pub fn len(&self) -> FsResult<u64> {
        self.fs.metadata(&self.path).map(|metadata| metadata.len)
    }

    pub fn is_empty(&self) -> FsResult<bool> {
        self.len().map(|len| len == 0)
    }
}

impl std::fmt::Debug for FsLocation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("FsLocation").field(&self.path.0).finish()
    }
}

/// The host path when the filesystem has one, so messages name the database;
/// otherwise the key.
impl std::fmt::Display for FsLocation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.fs.host_addressing() {
            Some(addressing) => write!(f, "{}", addressing.root.join(&self.path.0).display()),
            None => f.write_str(&self.path.0),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::traits::{
        DirEntry, Durability, File, FsError, Metadata, OpenOptions, ReadFile, ReadFs,
    };
    use bytes::Bytes;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct ScriptedFs {
        lengths: Arc<Vec<u64>>,
        length_reads: Arc<AtomicUsize>,
        response: Bytes,
        read_calls: Arc<AtomicUsize>,
    }

    struct ScriptedFile {
        lengths: Arc<Vec<u64>>,
        length_reads: Arc<AtomicUsize>,
        response: Bytes,
        read_calls: Arc<AtomicUsize>,
    }

    impl ScriptedFs {
        fn new(
            lengths: &[u64],
            response: &'static [u8],
        ) -> (Self, Arc<AtomicUsize>, Arc<AtomicUsize>) {
            let length_reads = Arc::new(AtomicUsize::new(0));
            let read_calls = Arc::new(AtomicUsize::new(0));
            (
                Self {
                    lengths: Arc::new(lengths.to_vec()),
                    length_reads: Arc::clone(&length_reads),
                    response: Bytes::from_static(response),
                    read_calls: Arc::clone(&read_calls),
                },
                length_reads,
                read_calls,
            )
        }

        fn file(&self) -> ScriptedFile {
            ScriptedFile {
                lengths: Arc::clone(&self.lengths),
                length_reads: Arc::clone(&self.length_reads),
                response: self.response.clone(),
                read_calls: Arc::clone(&self.read_calls),
            }
        }
    }

    impl ReadFile for ScriptedFile {
        fn read_at(&self, offset: u64, length: u64) -> FsResult<Bytes> {
            self.read_calls.fetch_add(1, Ordering::Relaxed);
            if offset != 0 {
                return Err(FsError::Unsupported("test reads start at zero".into()));
            }
            let length = usize::try_from(length)
                .map_err(|_| FsError::Io("test read is not addressable".into()))?;
            Ok(self.response.slice(..self.response.len().min(length)))
        }

        fn len(&self) -> FsResult<u64> {
            let index = self.length_reads.fetch_add(1, Ordering::Relaxed);
            Ok(self
                .lengths
                .get(index)
                .or_else(|| self.lengths.last())
                .copied()
                .unwrap_or(0))
        }
    }

    impl File for ScriptedFile {
        fn write_at(&mut self, _: u64, _: Bytes) -> FsResult<()> {
            Err(FsError::Unsupported("test file is read-only".into()))
        }

        fn append(&mut self, _: Bytes) -> FsResult<u64> {
            Err(FsError::Unsupported("test file is read-only".into()))
        }

        fn sync(&mut self, _: Durability) -> FsResult<()> {
            Err(FsError::Unsupported("test file is read-only".into()))
        }
    }

    impl ReadFs for ScriptedFs {
        fn open_read(&self, _: &FsPath) -> FsResult<Box<dyn ReadFile + '_>> {
            Ok(Box::new(self.file()))
        }

        fn exists(&self, _: &FsPath) -> FsResult<bool> {
            Ok(true)
        }

        fn metadata(&self, _: &FsPath) -> FsResult<Metadata> {
            Ok(Metadata {
                len: self.lengths.first().copied().unwrap_or(0),
                is_dir: false,
            })
        }

        fn list_dir(&self, _: &FsPath) -> FsResult<Vec<DirEntry>> {
            Ok(Vec::new())
        }
    }

    impl Fs for ScriptedFs {
        fn open(&self, _: &FsPath, _: OpenOptions) -> FsResult<Box<dyn File + '_>> {
            Ok(Box::new(self.file()))
        }

        fn remove_file(&self, _: &FsPath) -> FsResult<()> {
            Err(FsError::Unsupported("test filesystem is read-only".into()))
        }

        fn create_dir_all(&self, _: &FsPath) -> FsResult<()> {
            Err(FsError::Unsupported("test filesystem is read-only".into()))
        }

        fn remove_dir_all(&self, _: &FsPath) -> FsResult<()> {
            Err(FsError::Unsupported("test filesystem is read-only".into()))
        }

        fn sync_dir(&self, _: &FsPath, _: Durability) -> FsResult<()> {
            Err(FsError::Unsupported("test filesystem is read-only".into()))
        }

        fn rename_atomic(&self, _: &FsPath, _: &FsPath) -> FsResult<()> {
            Err(FsError::Unsupported("test filesystem is read-only".into()))
        }
    }

    fn scripted_location(
        lengths: &[u64],
        response: &'static [u8],
    ) -> (FsLocation, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let (fs, length_reads, read_calls) = ScriptedFs::new(lengths, response);
        (
            FsLocation::new(Arc::new(fs), FsPath::new("source")),
            length_reads,
            read_calls,
        )
    }

    #[test]
    fn should_read_exact_bytes_when_source_size_matches() {
        // Arrange
        let fs: Arc<dyn Fs> = Arc::new(crate::io::MockFs::new());
        let path = FsPath::new("source");
        let mut file = fs
            .open(
                &path,
                crate::io::OpenOptions {
                    mode: crate::io::OpenMode::ReadWrite,
                    create: true,
                    create_new: false,
                    truncate: false,
                },
            )
            .unwrap();
        file.append(Bytes::from_static(b"source"))
            .expect("write source bytes");
        drop(file);
        let location = FsLocation::new(fs, path);

        // Act
        let bytes = location.read_exact_size(6).unwrap();

        // Assert
        assert_eq!(bytes, Bytes::from_static(b"source"));
    }

    #[test]
    fn should_refuse_source_size_mismatch_before_reading() {
        // Arrange
        let (location, length_reads, read_calls) = scripted_location(&[2], b"src");

        // Act
        let result = location.read_exact_size(3);

        // Assert
        assert!(matches!(result, Err(FsError::Corruption(_))));
        assert_eq!(length_reads.load(Ordering::Relaxed), 1);
        assert_eq!(read_calls.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn should_reject_short_read_when_initial_size_matches() {
        // Arrange
        let (location, length_reads, read_calls) = scripted_location(&[3, 3], b"ab");

        // Act
        let result = location.read_exact_size(3);

        // Assert
        assert!(matches!(result, Err(FsError::Corruption(_))));
        assert_eq!(length_reads.load(Ordering::Relaxed), 1);
        assert_eq!(read_calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn should_reject_source_size_change_after_reading() {
        // Arrange
        let (location, length_reads, read_calls) = scripted_location(&[3, 2], b"src");

        // Act
        let result = location.read_exact_size(3);

        // Assert
        assert!(matches!(result, Err(FsError::Corruption(_))));
        assert_eq!(length_reads.load(Ordering::Relaxed), 2);
        assert_eq!(read_calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn should_keep_persistent_handle_readable_after_source_unlink() {
        // Arrange
        let fs: Arc<dyn Fs> = Arc::new(crate::io::MockFs::new());
        let path = FsPath::new("source");
        let mut file = fs
            .open(
                &path,
                crate::io::OpenOptions {
                    mode: crate::io::OpenMode::ReadWrite,
                    create: true,
                    create_new: false,
                    truncate: false,
                },
            )
            .unwrap();
        file.append(Bytes::from_static(b"pinned"))
            .expect("write source bytes");
        drop(file);
        let location = FsLocation::new(Arc::clone(&fs), path.clone());
        let handle = location.open_persistent().unwrap();

        // Act
        fs.remove_file(&path).unwrap();

        // Assert
        assert_eq!(handle.read_at(0, 6).unwrap(), Bytes::from_static(b"pinned"));
    }
}
