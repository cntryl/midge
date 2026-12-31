use cntryl_midge_core::io::traits::{DirEntry, Metadata};
use cntryl_midge_core::io::{
    Durability, File, Fs, FsPath, FsResult, HostAddressing, OpenOptions, ReadFs,
};
use std::{path::Path, sync::Arc};

static WORKING_DIRECTORY_GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// A rooted wrapper that forwards all filesystem operations to its inner
/// backend. It must delegate the complete host-addressing frame too.
struct AddressingDelegatingFs {
    inner: cntryl_midge_core::io::RealFs,
}

impl AddressingDelegatingFs {
    fn new(root: impl AsRef<Path>) -> FsResult<Self> {
        Ok(Self {
            inner: cntryl_midge_core::io::RealFs::new(root)?,
        })
    }
}

impl ReadFs for AddressingDelegatingFs {
    fn open_read(&self, path: &FsPath) -> FsResult<Box<dyn cntryl_midge_core::io::ReadFile + '_>> {
        self.open(path, OpenOptions::READ_ONLY)
            .map(|file| file as Box<dyn cntryl_midge_core::io::ReadFile>)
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

impl Fs for AddressingDelegatingFs {
    fn try_lock_exclusive(
        &self,
        path: &FsPath,
    ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::FsLock>> {
        self.inner.try_lock_exclusive(path)
    }

    fn host_addressing(&self) -> Option<HostAddressing<'_>> {
        self.inner.host_addressing()
    }

    fn coordination_key(&self) -> u64 {
        self.inner.coordination_key()
    }

    fn open(&self, path: &FsPath, options: OpenOptions) -> FsResult<Box<dyn File + '_>> {
        self.inner.open(path, options)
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

    fn rename_atomic(&self, from: &FsPath, to: &FsPath) -> FsResult<()> {
        self.inner.rename_atomic(from, to)
    }
}

#[test]
fn should_map_relative_target_as_root_key_when_working_directory_moves() {
    // Arrange: an engine opened with a relative db path, exactly as
    // `Engine::open("mydb")` does, followed by a host process working-
    // directory change. The engine names SSTs relative to its root, so
    // neither the working directory nor the db path enters the mapping.
    let _serialized = WORKING_DIRECTORY_GUARD
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let home = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(home.path().join("mydb")).unwrap();
    let original = std::env::current_dir().unwrap();
    std::env::set_current_dir(home.path()).unwrap();
    let fs: Arc<dyn cntryl_midge_core::io::Fs> =
        Arc::new(AddressingDelegatingFs::new("mydb").unwrap());

    // Act
    std::env::set_current_dir(elsewhere.path()).unwrap();
    let mapped = crate::sst::fs::fs_relative_sst_path(&fs, Path::new("sst/output.sst"));
    std::env::set_current_dir(&original).unwrap();

    // Assert
    assert_eq!(
        mapped.expect("a relative target is a root key"),
        cntryl_midge_core::io::FsPath::new("sst/output.sst")
    );
}

#[test]
fn should_reject_traversal_when_mapping_relative_target() {
    // Arrange
    let fs: Arc<dyn cntryl_midge_core::io::Fs> = Arc::new(cntryl_midge_core::io::MockFs::new());

    // Act
    let escaped = crate::sst::fs::fs_relative_sst_path(&fs, Path::new("sst/../../outside.sst"));
    let absolute = crate::sst::fs::fs_relative_sst_path(&fs, Path::new("/tmp/outside.sst"));

    // Assert
    assert!(
        escaped.is_err(),
        "a rooted key must not climb out of the root"
    );
    assert!(absolute.is_err(), "a rootless filesystem has no host paths");
}

#[test]
fn should_report_internal_fault_when_engine_sst_is_missing() {
    // Arrange: flush and compaction ask for files they wrote, so an absent
    // one is an engine fault, not a caller's lookup miss.
    let fs = cntryl_midge_core::io::MockFs::new();
    let path = FsPath::new("sst/missing.sst");

    // Act
    let result = fs.metadata(&path).map_err(crate::sst::fs::engine_sst_error);

    // Assert
    assert!(
        matches!(
            result,
            Err(cntryl_midge_core::common::MidgeError::Internal(_))
        ),
        "{result:?}"
    );
}
