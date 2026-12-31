//! Atomic staging helpers for filesystem-backed persistence.
//!
//! These helpers centralize the common pattern of:
//! write -> file fsync -> atomic rename -> parent-directory fsync -> best-effort temp cleanup.
//!
//! They are intentionally small and generic so metadata, intent logs, leader
//! records, and cloud recovery bootstrap writes all follow the same lifecycle.

use crate::io::traits::{Durability, FileIdentity, Fs, FsError, FsPath, OpenMode, OpenOptions};
use bytes::Bytes;
use std::io::Read;
use std::sync::Arc;

#[derive(Clone, Copy)]
pub enum StagingSyncEvent {
    FileAttempt,
    FileComplete,
    DirectoryAttempt,
    DirectoryComplete,
}

pub type StagingSyncObserver<'a> = &'a dyn Fn(StagingSyncEvent);

#[derive(Clone, Copy, Default)]
struct StagedSync<'a> {
    observer: Option<StagingSyncObserver<'a>>,
    ordered_volume: Option<u64>,
}

fn observe_sync(observer: Option<StagingSyncObserver<'_>>, event: StagingSyncEvent) {
    if let Some(observer) = observer {
        observer(event);
    }
}

fn cleanup_temp_file(fs: &Arc<dyn Fs>, temp_path: &FsPath) {
    if let Err(error) = fs.remove_file(temp_path) {
        tracing::debug!(
            path = ?temp_path,
            error = ?error,
            "staging temp cleanup skipped or failed"
        );
    }
}

/// Stage a byte buffer to `temp_path`, sync it, rename it into `target_path`,
/// sync the target's parent directory, and remove the temp file on failure.
pub fn stage_bytes<E, M>(
    fs: &Arc<dyn Fs>,
    temp_path: &FsPath,
    target_path: &FsPath,
    data: &[u8],
    map_error: M,
) -> Result<(), E>
where
    M: Fn(String) -> E,
{
    stage_bytes_with_hook(fs, temp_path, target_path, data, || Ok(()), map_error)
}

/// Stage a byte stream without reconstructing it into one large allocation.
///
/// The stream is copied into a temporary file in bounded chunks, followed by
/// the same file-sync, atomic-rename, and parent-directory-sync sequence used
/// by [`stage_bytes`].
pub fn stage_stream<E, M>(
    fs: &Arc<dyn Fs>,
    temp_path: &FsPath,
    target_path: &FsPath,
    source: &mut dyn Read,
    map_error: M,
) -> Result<u64, E>
where
    M: Fn(String) -> E,
{
    let result = (|| {
        let mut file = fs
            .open(
                temp_path,
                OpenOptions {
                    mode: OpenMode::ReadWrite,
                    create: true,
                    create_new: false,
                    truncate: true,
                },
            )
            .map_err(|error| {
                map_error(format!(
                    "failed to open staging file {temp_path:?}: {error:?}"
                ))
            })?;

        let mut offset = 0_u64;
        let mut chunk = vec![0_u8; 64 * 1024];
        loop {
            let count = source.read(&mut chunk).map_err(|error| {
                map_error(format!(
                    "failed to read staging source for {target_path:?}: {error}"
                ))
            })?;
            if count == 0 {
                break;
            }
            file.write_at(offset, Bytes::copy_from_slice(&chunk[..count]))
                .map_err(|error| {
                    map_error(format!(
                        "failed to write staging file {temp_path:?}: {error:?}"
                    ))
                })?;
            offset = offset.saturating_add(u64::try_from(count).unwrap_or(u64::MAX));
        }

        file.sync(Durability::Durable).map_err(|error| {
            map_error(format!(
                "failed to sync staging file {temp_path:?}: {error:?}"
            ))
        })?;
        drop(file);

        fs.rename_atomic(temp_path, target_path).map_err(|error| {
            map_error(format!(
                "failed to rename staging file {temp_path:?} -> {target_path:?}: {error:?}"
            ))
        })?;

        let parent_path = std::path::Path::new(&target_path.0)
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .map_or_else(
                || FsPath::new("."),
                |parent| FsPath::new(parent.to_string_lossy()),
            );
        fs.sync_dir(&parent_path, Durability::Durable)
            .map_err(|error| {
                map_error(format!(
                    "failed to sync staging target directory {parent_path:?}: {error:?}"
                ))
            })?;

        Ok(offset)
    })();

    if result.is_err() {
        cleanup_temp_file(fs, temp_path);
    }

    result
}

/// Stage a byte buffer with a hook that runs after the temp file is synced and
/// before the atomic rename.
pub fn stage_bytes_with_hook<E, F, M>(
    fs: &Arc<dyn Fs>,
    temp_path: &FsPath,
    target_path: &FsPath,
    data: &[u8],
    before_rename: F,
    map_error: M,
) -> Result<(), E>
where
    F: FnOnce() -> Result<(), E>,
    M: Fn(String) -> E,
{
    stage_bytes_classified(
        fs,
        temp_path,
        target_path,
        data,
        before_rename,
        |message, _| map_error(message),
        StagedSync::default(),
    )
}

/// [`stage_bytes_with_hook`] that keeps the filesystem error's kind, so a
/// full disk reports `NoSpace` rather than an internal defect.
pub fn stage_bytes_typed<F>(
    fs: &Arc<dyn Fs>,
    temp_path: &FsPath,
    target_path: &FsPath,
    data: &[u8],
    before_rename: F,
) -> crate::common::MidgeResult<()>
where
    F: FnOnce() -> crate::common::MidgeResult<()>,
{
    stage_bytes_typed_observed(fs, temp_path, target_path, data, before_rename, None)
}

pub fn stage_bytes_typed_observed<F>(
    fs: &Arc<dyn Fs>,
    temp_path: &FsPath,
    target_path: &FsPath,
    data: &[u8],
    before_rename: F,
    observer: Option<StagingSyncObserver<'_>>,
) -> crate::common::MidgeResult<()>
where
    F: FnOnce() -> crate::common::MidgeResult<()>,
{
    stage_bytes_typed_with_sync(
        fs,
        temp_path,
        target_path,
        data,
        before_rename,
        StagedSync {
            observer,
            ..StagedSync::default()
        },
    )
}

/// Stage a replacement in the target's directory. Order the staged writes
/// before the rename, then durably sync the directory before returning success.
///
/// # Errors
/// Returns an error if the data cannot be staged, ordered, published, or synced.
pub fn stage_bytes_typed_ordered<F>(
    fs: &Arc<dyn Fs>,
    temp_path: &FsPath,
    target_path: &FsPath,
    data: &[u8],
    before_rename: F,
    observer: Option<StagingSyncObserver<'_>>,
) -> crate::common::MidgeResult<()>
where
    F: FnOnce() -> crate::common::MidgeResult<()>,
{
    let directory = parent_directory(target_path);
    if parent_directory(temp_path) != directory {
        return Err(crate::common::MidgeError::InvalidArgument(
            "ordered staging requires the same parent directory".into(),
        ));
    }
    stage_bytes_typed_with_sync(
        fs,
        temp_path,
        target_path,
        data,
        before_rename,
        StagedSync {
            observer,
            ordered_volume: fs.ordered_publication_volume(&directory),
        },
    )
}

fn stage_bytes_typed_with_sync<F>(
    fs: &Arc<dyn Fs>,
    temp_path: &FsPath,
    target_path: &FsPath,
    data: &[u8],
    before_rename: F,
    sync: StagedSync<'_>,
) -> crate::common::MidgeResult<()>
where
    F: FnOnce() -> crate::common::MidgeResult<()>,
{
    stage_bytes_classified(
        fs,
        temp_path,
        target_path,
        data,
        before_rename,
        |message, cause| classified_error(cause, message),
        sync,
    )
}

/// The `MidgeError` for a staging step that failed with `cause`, carrying the
/// step's message.
fn classified_error(cause: Option<&FsError>, message: String) -> crate::common::MidgeError {
    use crate::common::MidgeError;
    match cause {
        Some(FsError::NoSpace(_)) => MidgeError::NoSpace(message),
        Some(FsError::Timeout(_)) => MidgeError::Timeout(message),
        Some(FsError::Corruption(_)) => MidgeError::Corruption(message),
        Some(FsError::Unsupported(_)) => MidgeError::NotSupported(message),
        Some(FsError::NotFound(_)) => {
            MidgeError::Io(std::io::Error::new(std::io::ErrorKind::NotFound, message))
        }
        Some(_) => MidgeError::Io(std::io::Error::other(message)),
        None => MidgeError::Internal(message),
    }
}

fn parent_directory(path: &FsPath) -> FsPath {
    std::path::Path::new(&path.0)
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .map_or_else(
            || FsPath::new("."),
            |parent| FsPath::new(parent.to_string_lossy()),
        )
}

fn stage_bytes_classified<E, F, M>(
    fs: &Arc<dyn Fs>,
    temp_path: &FsPath,
    target_path: &FsPath,
    data: &[u8],
    before_rename: F,
    map_error: M,
    sync: StagedSync<'_>,
) -> Result<(), E>
where
    F: FnOnce() -> Result<(), E>,
    M: Fn(String, Option<&FsError>) -> E,
{
    let result = (|| {
        let mut file = fs
            .open(
                temp_path,
                OpenOptions {
                    mode: OpenMode::ReadWrite,
                    create: true,
                    create_new: false,
                    truncate: true,
                },
            )
            .map_err(|error| {
                map_error(
                    format!("failed to open staging file {temp_path:?}: {error:?}"),
                    Some(&error),
                )
            })?;

        file.write_at(0, Bytes::copy_from_slice(data))
            .map_err(|error| {
                map_error(
                    format!("failed to write staging file {temp_path:?}: {error:?}"),
                    Some(&error),
                )
            })?;
        observe_sync(sync.observer, StagingSyncEvent::FileAttempt);
        let barrier = if sync.ordered_volume.is_some_and(|expected| {
            matches!(
                file.file_identity(),
                Ok(Some(FileIdentity::Native { volume, .. })) if volume == expected
            )
        }) {
            file.sync_before_rename()
        } else {
            file.sync(Durability::Durable)
        };
        barrier.map_err(|error| {
            map_error(
                format!("failed to sync staging file {temp_path:?}: {error:?}"),
                Some(&error),
            )
        })?;
        observe_sync(sync.observer, StagingSyncEvent::FileComplete);
        drop(file);

        crate::failpoints::fail_point!("midge::io::staging::before_rename", |_| Err(map_error(
            "failpoint: staging publication failed before rename".to_string(),
            None
        )));
        before_rename()?;

        fs.rename_atomic(temp_path, target_path).map_err(|error| {
            map_error(
                format!(
                    "failed to rename staging file {temp_path:?} -> {target_path:?}: {error:?}"
                ),
                Some(&error),
            )
        })?;

        let parent_path = parent_directory(target_path);
        observe_sync(sync.observer, StagingSyncEvent::DirectoryAttempt);
        crate::failpoints::fail_point!("midge::io::staging::before_directory_sync", |_| Err(
            map_error("staged rename lost its directory sync".to_string(), None)
        ));
        fs.sync_dir(&parent_path, Durability::Durable)
            .map_err(|error| {
                map_error(
                    format!("failed to sync staging target directory {parent_path:?}: {error:?}"),
                    Some(&error),
                )
            })?;
        observe_sync(sync.observer, StagingSyncEvent::DirectoryComplete);

        Ok(())
    })();

    if result.is_err() {
        cleanup_temp_file(fs, temp_path);
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::traits::{DirEntry, File, FsError, FsResult, Metadata, ReadFs};
    use parking_lot::Mutex;

    struct RecordingFile<'a> {
        inner: Box<dyn File + 'a>,
        events: Arc<Mutex<Vec<String>>>,
        volume: u64,
    }

    impl crate::io::ReadFile for RecordingFile<'_> {
        fn read_at(&self, offset: u64, len: u64) -> FsResult<Bytes> {
            self.inner.read_at(offset, len)
        }

        fn len(&self) -> FsResult<u64> {
            self.inner.len()
        }

        fn file_identity(&self) -> FsResult<Option<FileIdentity>> {
            Ok(Some(FileIdentity::Native {
                volume: self.volume,
                file: 1,
            }))
        }
    }

    impl File for RecordingFile<'_> {
        fn write_at(&mut self, offset: u64, data: Bytes) -> FsResult<()> {
            self.inner.write_at(offset, data)?;
            self.events.lock().push("write".to_string());
            Ok(())
        }

        fn append(&mut self, data: Bytes) -> FsResult<u64> {
            self.inner.append(data)
        }

        fn sync(&mut self, durability: Durability) -> FsResult<()> {
            self.inner.sync(durability)?;
            self.events.lock().push("file sync".to_string());
            Ok(())
        }

        fn sync_before_rename(&mut self) -> FsResult<()> {
            self.inner.sync_before_rename()?;
            self.events.lock().push("file ordering".to_string());
            Ok(())
        }
    }

    struct RecordingFs {
        inner: crate::io::MockFs,
        events: Arc<Mutex<Vec<String>>>,
        fail_directory_sync: bool,
        ordered_volume: Option<u64>,
        file_volume: u64,
    }

    impl RecordingFs {
        fn new(fail_directory_sync: bool) -> Self {
            Self {
                inner: crate::io::MockFs::new(),
                events: Arc::new(Mutex::new(Vec::new())),
                fail_directory_sync,
                ordered_volume: None,
                file_volume: 41,
            }
        }
    }

    impl ReadFs for RecordingFs {
        fn open_read(&self, path: &FsPath) -> FsResult<Box<dyn crate::io::ReadFile + '_>> {
            self.open(path, OpenOptions::READ_ONLY)
                .map(|file| file as Box<dyn crate::io::ReadFile>)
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

    impl Fs for RecordingFs {
        fn try_lock_exclusive(
            &self,
            path: &FsPath,
        ) -> crate::io::FsResult<Box<dyn crate::io::FsLock>> {
            self.inner.try_lock_exclusive(path)
        }

        fn open(&self, path: &FsPath, options: OpenOptions) -> FsResult<Box<dyn File + '_>> {
            Ok(Box::new(RecordingFile {
                inner: self.inner.open(path, options)?,
                events: Arc::clone(&self.events),
                volume: self.file_volume,
            }))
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
            self.events
                .lock()
                .push(format!("directory sync {}", path.0));
            if self.fail_directory_sync {
                return Err(FsError::Unavailable(
                    "injected directory sync failure".to_string(),
                ));
            }
            self.inner.sync_dir(path, durability)
        }

        fn rename_atomic(&self, from: &FsPath, to: &FsPath) -> FsResult<()> {
            self.inner.rename_atomic(from, to)?;
            self.events.lock().push("rename".to_string());
            Ok(())
        }

        fn ordered_publication_volume(&self, _directory: &FsPath) -> Option<u64> {
            self.ordered_volume
        }
    }

    #[test]
    fn should_sync_parent_directory_after_atomic_rename() -> Result<(), String> {
        // Arrange
        let fs = Arc::new(RecordingFs::new(false));
        let events = Arc::clone(&fs.events);
        let fs: Arc<dyn Fs> = fs;

        // Act
        stage_bytes(
            &fs,
            &FsPath::new("metadata/manifest.json.tmp"),
            &FsPath::new("metadata/manifest.json"),
            b"manifest",
            |message| message,
        )?;

        // Assert
        assert_eq!(
            *events.lock(),
            ["write", "file sync", "rename", "directory sync metadata"]
        );
        Ok(())
    }

    #[test]
    fn should_durably_publish_a_replacement_using_ordered_staging() {
        // Arrange
        let mut fs = RecordingFs::new(false);
        fs.ordered_volume = Some(41);
        let fs = Arc::new(fs);
        let events = Arc::clone(&fs.events);
        let fs: Arc<dyn Fs> = fs;
        let target = FsPath::new("ROOT");

        // Act
        stage_bytes_typed_ordered(
            &fs,
            &FsPath::new("ROOT.tmp"),
            &target,
            b"selection",
            || Ok(()),
            None,
        )
        .unwrap();

        // Assert
        assert_eq!(
            *events.lock(),
            ["write", "file ordering", "rename", "directory sync ."]
        );
        let file = fs.open_read(&target).unwrap();
        assert_eq!(file.read_at(0, 9).unwrap().as_ref(), b"selection");
    }

    #[test]
    fn should_sync_staged_bytes_durably_when_the_backend_cannot_prove_ordering() {
        // Arrange
        let fs = Arc::new(RecordingFs::new(false));
        let events = Arc::clone(&fs.events);
        let fs: Arc<dyn Fs> = fs;

        // Act
        stage_bytes_typed_ordered(
            &fs,
            &FsPath::new("ROOT.tmp"),
            &FsPath::new("ROOT"),
            b"selection",
            || Ok(()),
            None,
        )
        .unwrap();

        // Assert
        assert_eq!(
            *events.lock(),
            ["write", "file sync", "rename", "directory sync ."]
        );
    }

    #[test]
    fn should_sync_staged_bytes_durably_when_the_volume_differs() {
        // Arrange
        let mut fs = RecordingFs::new(false);
        fs.ordered_volume = Some(40);
        let fs = Arc::new(fs);
        let events = Arc::clone(&fs.events);
        let fs: Arc<dyn Fs> = fs;

        // Act
        stage_bytes_typed_ordered(
            &fs,
            &FsPath::new("ROOT.tmp"),
            &FsPath::new("ROOT"),
            b"selection",
            || Ok(()),
            None,
        )
        .unwrap();

        // Assert
        assert_eq!(
            *events.lock(),
            ["write", "file sync", "rename", "directory sync ."]
        );
    }

    #[test]
    fn should_report_directory_sync_failure_when_publishing_with_ordered_staging() {
        // Arrange
        let mut fs = RecordingFs::new(true);
        fs.ordered_volume = Some(41);
        let fs = Arc::new(fs);
        let events = Arc::clone(&fs.events);
        let fs: Arc<dyn Fs> = fs;

        // Act
        let result = stage_bytes_typed_ordered(
            &fs,
            &FsPath::new("ROOT.tmp"),
            &FsPath::new("ROOT"),
            b"selection",
            || Ok(()),
            None,
        );

        // Assert
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("injected directory sync failure"));
        assert_eq!(
            *events.lock(),
            ["write", "file ordering", "rename", "directory sync ."]
        );
    }

    #[test]
    fn should_sync_current_directory_for_root_level_target() -> Result<(), String> {
        // Arrange
        let fs = Arc::new(RecordingFs::new(false));
        let events = Arc::clone(&fs.events);
        let fs: Arc<dyn Fs> = fs;

        // Act
        stage_bytes(
            &fs,
            &FsPath::new("FORMAT.tmp"),
            &FsPath::new("FORMAT"),
            b"2",
            |message| message,
        )?;

        // Assert
        assert_eq!(
            events.lock().last().map(String::as_str),
            Some("directory sync .")
        );
        Ok(())
    }

    #[test]
    fn should_preserve_target_atomically_given_parent_directory_sync_failure_when_publishing() {
        // Arrange
        let fs: Arc<dyn Fs> = Arc::new(RecordingFs::new(true));

        // Act
        let result = stage_bytes(
            &fs,
            &FsPath::new("manifest.json.tmp"),
            &FsPath::new("manifest.json"),
            b"manifest",
            |message| message,
        );

        // Assert
        assert!(result
            .expect_err("directory sync failure must be returned")
            .contains("injected directory sync failure"));
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_clean_temporary_file_given_staging_failpoint_before_rename_when_publishing() {
        // Arrange
        let _guard = crate::failpoints::test_failpoint_guard();
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::io::staging::before_rename", "return")
            .expect("configure staging failpoint");
        let fs: Arc<dyn Fs> = Arc::new(crate::io::MockFs::new());
        let temporary = FsPath::new("manifest.json.tmp");
        let target = FsPath::new("manifest.json");

        // Act
        let failure = stage_bytes(&fs, &temporary, &target, b"manifest", |message| message);
        fail::remove("midge::io::staging::before_rename");
        let retry = stage_bytes(&fs, &temporary, &target, b"manifest", |message| message);

        // Assert
        assert!(failure
            .expect_err("configured staging failpoint must fail")
            .contains("before rename"));
        assert!(matches!(fs.metadata(&temporary), Err(FsError::NotFound(_))));
        retry.expect("staging retry must succeed");
        let target_file = fs
            .open(
                &target,
                OpenOptions {
                    mode: OpenMode::ReadOnly,
                    create: false,
                    create_new: false,
                    truncate: false,
                },
            )
            .expect("open published target");
        assert_eq!(
            target_file.read_at(0, 8).expect("read target"),
            b"manifest"[..]
        );
        scenario.teardown();
    }

    #[test]
    fn should_stream_then_sync_parent_directory_after_atomic_rename() -> Result<(), String> {
        // Arrange
        let fs = Arc::new(RecordingFs::new(false));
        let events = Arc::clone(&fs.events);
        let fs: Arc<dyn Fs> = fs;
        let mut source = std::io::Cursor::new(vec![b'x'; 128 * 1024 + 7]);

        // Act
        let written = stage_stream(
            &fs,
            &FsPath::new("sst/output.sst.tmp"),
            &FsPath::new("sst/output.sst"),
            &mut source,
            |message| message,
        )?;

        // Assert
        assert_eq!(written, 128 * 1024 + 7);
        assert_eq!(
            *events.lock(),
            [
                "write",
                "write",
                "write",
                "file sync",
                "rename",
                "directory sync sst"
            ]
        );
        Ok(())
    }

    #[test]
    fn should_return_error_when_stream_parent_directory_sync_fails() {
        // Arrange
        let fs: Arc<dyn Fs> = Arc::new(RecordingFs::new(true));
        let mut source = std::io::Cursor::new(b"sst-data");

        // Act
        let result = stage_stream(
            &fs,
            &FsPath::new("sst/output.sst.tmp"),
            &FsPath::new("sst/output.sst"),
            &mut source,
            |message| message,
        );

        // Assert
        assert!(result
            .expect_err("directory sync failure must be returned")
            .contains("injected directory sync failure"));
    }

    #[cfg(unix)]
    #[test]
    fn should_reject_rename_through_symlinked_parent_given_staging_filesystem_when_renaming() {
        // Arrange
        let root = tempfile::tempdir().expect("create rooted filesystem directory");
        let outside = tempfile::tempdir().expect("create outside directory");
        std::fs::write(outside.path().join("manifest.json"), b"outside-original")
            .expect("seed outside target");
        std::os::unix::fs::symlink(outside.path(), root.path().join("linked"))
            .expect("create symlinked target parent");
        let fs: Arc<dyn Fs> =
            Arc::new(crate::io::RealFs::new(root.path()).expect("create rooted real filesystem"));

        // Act
        let result = stage_bytes(
            &fs,
            &FsPath::new("manifest.json.tmp"),
            &FsPath::new("linked/manifest.json"),
            b"replacement",
            |message| message,
        );

        // Assert
        assert!(result
            .expect_err("symlinked rename parent must be rejected")
            .contains("symlink"));
        assert_eq!(
            std::fs::read(outside.path().join("manifest.json"))
                .expect("read retained outside target"),
            b"outside-original"
        );
        assert!(!root.path().join("manifest.json.tmp").exists());
    }
}
