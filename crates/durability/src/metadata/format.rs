//! The database marker is read-only here. Selected storage owns bootstrap.
//! Standalone actor fixtures use a marker no engine accepts.

use cntryl_midge_core::common::{MidgeError, MidgeResult};
#[cfg(any(test, feature = "internal-testing"))]
use cntryl_midge_core::io::staging;
use cntryl_midge_core::io::{Fs, FsError, FsPath};
use std::path::Path;
#[cfg(any(test, feature = "internal-testing"))]
use std::sync::Arc;

pub const CURRENT_FORMAT_VERSION: u32 = 11;
const FORMAT_FILE: &str = "FORMAT";
#[cfg(any(test, feature = "internal-testing"))]
const FORMAT_FILE_TEMP: &str = "FORMAT.tmp";
#[cfg(test)]
const FORMAT_PREFIX: &str = "midge-format-version=";
#[cfg(any(test, feature = "internal-testing"))]
const STANDALONE_MARKER: &[u8] = b"midge-standalone-actor-fixture\n";

/// Validate the exact marker only. A full open must also verify ROOT and
/// the immutable objects it selects.
///
/// # Errors
/// Rejects missing, malformed or superseded markers and propagates I/O errors.
pub fn validate_format_marker(fs: &dyn Fs, db_path: &Path) -> MidgeResult<u32> {
    let path = db_path.join(FORMAT_FILE);
    let bytes = read_format_marker(fs).map_err(|error| match error {
        FsError::NotFound(message) => MidgeError::CompatibilityError(format!(
            "failed to read FORMAT marker at '{}': {message}",
            path.display()
        )),
        error => error.into_midge(),
    })?;
    if bytes.as_ref() != b"midge-format-version=11\n" {
        return Err(MidgeError::CompatibilityError(format!(
            "invalid FORMAT marker at '{}': expected FORMAT 11",
            path.display()
        )));
    }
    Ok(CURRENT_FORMAT_VERSION)
}

#[cfg(any(test, feature = "internal-testing"))]
#[must_use]
pub fn standalone_marker_bytes() -> Vec<u8> {
    STANDALONE_MARKER.to_vec()
}

/// Standalone metadata is available to actor fixtures only.
#[must_use]
pub fn is_standalone_marker(bytes: &[u8]) -> bool {
    #[cfg(any(test, feature = "internal-testing"))]
    {
        bytes == STANDALONE_MARKER
    }
    #[cfg(not(any(test, feature = "internal-testing")))]
    {
        let _ = bytes;
        false
    }
}

/// Isolated codec tests use an unmarked filesystem. Even a fixture created
/// before bootstrap must stop writing if the directory has since been claimed.
#[cfg(any(test, feature = "internal-testing"))]
pub(super) fn require_standalone(fs: &dyn Fs) -> MidgeResult<()> {
    for name in crate::selection::RESERVED_NAMES
        .into_iter()
        .chain(["metadata/HEAD", "metadata/HEAD.tmp"])
    {
        if fs.exists(&FsPath::new(name)).map_err(FsError::into_midge)? {
            return Err(MidgeError::CompatibilityError(format!(
                "standalone metadata cannot access database state {name}"
            )));
        }
    }
    if fs
        .exists(&FsPath::new(FORMAT_FILE))
        .map_err(FsError::into_midge)?
        && !is_standalone_marker(&read_format_marker(fs).map_err(FsError::into_midge)?)
    {
        return Err(MidgeError::CompatibilityError(
            "standalone metadata cannot access a database FORMAT marker".into(),
        ));
    }
    Ok(())
}

#[cfg(not(any(test, feature = "internal-testing")))]
pub(super) fn require_standalone(_: &dyn Fs) -> MidgeResult<()> {
    Err(MidgeError::Fenced(
        "FORMAT 11 requires access through the selected catalog".into(),
    ))
}

/// Initialize only the isolated filesystem of a standalone actor fixture.
///
/// # Errors
/// Refuses existing database contents or any database FORMAT marker.
#[cfg(any(test, feature = "internal-testing"))]
pub fn ensure_or_create_format_marker(fs: &Arc<dyn Fs>, db_path: &Path) -> MidgeResult<()> {
    require_standalone(fs.as_ref())?;
    if fs
        .exists(&FsPath::new(FORMAT_FILE))
        .map_err(FsError::into_midge)?
    {
        return Ok(());
    }
    if has_persisted_state_without_format_marker(fs.as_ref())? {
        return Err(MidgeError::CompatibilityError(format!(
            "database at '{}' contains persisted state but no FORMAT marker",
            db_path.display()
        )));
    }
    staging::stage_bytes_with_hook(
        fs,
        &FsPath::new(FORMAT_FILE_TEMP),
        &FsPath::new(FORMAT_FILE),
        STANDALONE_MARKER,
        || {
            cntryl_midge_core::failpoints::fail_point!("midge::format::before_publish", |_| Err(
                FsError::Io("failpoint: FORMAT publication failed".to_string())
            ));
            Ok(())
        },
        FsError::Io,
    )
    .map_err(FsError::into_midge)?;
    Ok(())
}

fn read_format_marker(fs: &dyn Fs) -> Result<bytes::Bytes, FsError> {
    const MAX_FORMAT_MARKER_BYTES: u64 = 64;
    let path = FsPath::new(FORMAT_FILE);
    let metadata = fs.metadata(&path)?;
    if metadata.is_dir {
        return Err(FsError::Io(format!("{FORMAT_FILE}: Is a directory")));
    }
    if metadata.len > MAX_FORMAT_MARKER_BYTES {
        return Err(FsError::Corruption(format!(
            "FORMAT marker length {} exceeds bound {MAX_FORMAT_MARKER_BYTES}",
            metadata.len
        )));
    }
    let file = fs.open_read(&path)?;
    let length = file.len()?;
    if length > MAX_FORMAT_MARKER_BYTES || length != metadata.len {
        return Err(FsError::Corruption(
            "FORMAT marker length changed or exceeds bound".into(),
        ));
    }
    file.read_at(0, length)
}

#[cfg(any(test, feature = "internal-testing"))]
fn has_persisted_state_without_format_marker(fs: &dyn Fs) -> MidgeResult<bool> {
    const ROOT_STATE_FILES: [&str; 9] = [
        super::files::MANIFEST,
        super::files::MANIFEST_SNAPSHOT,
        super::files::INTENT_LOG,
        "metadata/HEAD",
        "metadata/HEAD.tmp",
        "manifest.yaml",
        "manifest.snapshot",
        super::files::JOURNAL,
        "intent_log.yaml",
    ];

    for file_name in ROOT_STATE_FILES {
        if fs
            .exists(&FsPath::new(file_name))
            .map_err(FsError::into_midge)?
        {
            return Ok(true);
        }
    }

    for dir_name in ["wal", "sst", "metadata/generations"] {
        let dir = FsPath::new(dir_name);
        if fs.exists(&dir).map_err(FsError::into_midge)?
            && !fs.list_dir(&dir).map_err(FsError::into_midge)?.is_empty()
        {
            return Ok(true);
        }
    }

    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root(path: &std::path::Path) -> Arc<dyn Fs> {
        Arc::new(cntryl_midge_core::io::RealFs::new(path).expect("database root"))
    }

    #[test]
    fn should_refuse_superseded_markers_without_mutating_the_database() {
        for version in [9, 10] {
            // Arrange
            let files = [
                (
                    "FORMAT".to_string(),
                    format!("midge-format-version={version}\n").into_bytes(),
                ),
                ("metadata/HEAD".to_string(), b"obsolete".to_vec()),
            ]
            .into();
            let device = cntryl_midge_core::simulation::crash_fs::CrashDevice::with_files(&files);
            let fs: Arc<dyn Fs> = Arc::new(device.fs());

            // Act
            let validation = validate_format_marker(fs.as_ref(), Path::new("."));
            let creation = ensure_or_create_format_marker(&fs, Path::new("."));

            // Assert
            assert!(matches!(validation, Err(MidgeError::CompatibilityError(_))));
            assert!(matches!(creation, Err(MidgeError::CompatibilityError(_))));
            assert_eq!(device.files(), files);
        }
    }

    #[test]
    fn should_refuse_standalone_metadata_when_the_directory_belongs_to_a_database() {
        use crate::metadata::intent_persistence::IntentPersistence;
        use crate::metadata::store::ManifestStore;
        use crate::metadata::{Manifest, ManifestPersistence};

        for version in [9, 10, 11] {
            // Arrange
            let dir = tempfile::tempdir().unwrap();
            let fs = root(dir.path());
            let store = ManifestStore::new(Arc::clone(&fs));
            let marker = format!("midge-format-version={version}\n");
            std::fs::write(dir.path().join("FORMAT"), &marker).unwrap();

            // Act
            let append = store.save_snapshot(&Manifest::default());
            let direct = ManifestPersistence::save_with_fs(&fs, &Manifest::default());
            let intent = IntentPersistence::save_with_fs_typed(&fs, &[]);

            // Assert
            assert!(append.is_err() && direct.is_err() && intent.is_err());
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
            assert_eq!(
                std::fs::read_to_string(dir.path().join("FORMAT")).unwrap(),
                marker
            );
        }
    }

    #[test]
    fn should_create_a_distinct_marker_when_initializing_an_actor_fixture() {
        // Arrange
        let temp_dir = tempfile::tempdir().expect("temp dir");

        // Act
        ensure_or_create_format_marker(&root(temp_dir.path()), temp_dir.path())
            .expect("create marker");

        // Assert
        assert!(matches!(
            validate_format_marker(root(temp_dir.path()).as_ref(), temp_dir.path()),
            Err(MidgeError::CompatibilityError(_))
        ));
        assert_eq!(
            std::fs::read(temp_dir.path().join(FORMAT_FILE)).expect("read published format marker"),
            STANDALONE_MARKER
        );
        assert!(!temp_dir.path().join(FORMAT_FILE_TEMP).exists());
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_clean_failed_format_publication_given_configured_failpoint_when_opening() {
        // Arrange
        let _test_guard = cntryl_midge_core::failpoints::test_failpoint_guard();
        let scenario = fail::FailScenario::setup();
        let temp_dir = tempfile::tempdir().expect("temp dir");
        fail::cfg("midge::format::before_publish", "return")
            .expect("configure FORMAT publication failure");

        // Act
        let error = ensure_or_create_format_marker(&root(temp_dir.path()), temp_dir.path())
            .expect_err("injected publication failure must be visible");
        let marker_existed_after_failure = temp_dir.path().join(FORMAT_FILE).exists();
        let temp_existed_after_failure = temp_dir.path().join(FORMAT_FILE_TEMP).exists();
        fail::remove("midge::format::before_publish");
        let retry = ensure_or_create_format_marker(&root(temp_dir.path()), temp_dir.path());
        scenario.teardown();

        // Assert
        assert!(matches!(error, MidgeError::Io(_)));
        assert!(!marker_existed_after_failure);
        assert!(!temp_existed_after_failure);
        retry.expect("retry after pre-publish failure should create FORMAT");
        assert!(is_standalone_marker(
            &std::fs::read(temp_dir.path().join(FORMAT_FILE)).unwrap()
        ));
    }

    #[test]
    fn should_fail_given_legacy_state_without_format_marker() {
        // Arrange
        let temp_dir = tempfile::tempdir().expect("temp dir");
        std::fs::write(temp_dir.path().join("manifest.yaml"), "legacy: true\n")
            .expect("write legacy manifest");

        // Act
        let error = ensure_or_create_format_marker(&root(temp_dir.path()), temp_dir.path())
            .expect_err("legacy format");

        // Assert
        assert!(matches!(error, MidgeError::CompatibilityError(_)));
    }

    #[test]
    fn should_reject_version_four_marker_without_writing_when_opening() {
        // Arrange: version 4 databases have no WAL ledger (#842).
        let temp_dir = tempfile::tempdir().expect("temp dir");
        std::fs::write(
            temp_dir.path().join(FORMAT_FILE),
            format!("{FORMAT_PREFIX}4\n"),
        )
        .expect("write version 4 marker");

        // Act
        let error = ensure_or_create_format_marker(&root(temp_dir.path()), temp_dir.path())
            .expect_err("version 4 is unsupported");

        // Assert
        assert!(matches!(error, MidgeError::CompatibilityError(_)));
        assert_eq!(
            std::fs::read_to_string(temp_dir.path().join(FORMAT_FILE)).expect("read marker"),
            format!("{FORMAT_PREFIX}4\n")
        );
    }

    #[test]
    fn should_reject_older_versions_when_validating_a_marker() {
        for version in [5, 6, 7, 8] {
            // Arrange
            let temp_dir = tempfile::tempdir().expect("temp dir");
            std::fs::write(
                temp_dir.path().join(FORMAT_FILE),
                format!("{FORMAT_PREFIX}{version}\n"),
            )
            .expect("write older marker");

            // Act
            let result = validate_format_marker(root(temp_dir.path()).as_ref(), temp_dir.path());

            // Assert
            assert!(
                matches!(result, Err(MidgeError::CompatibilityError(_))),
                "format {version} must be rejected, got {result:?}"
            );
        }
    }

    #[test]
    fn should_reject_open_given_future_format_version_when_starting() {
        // Arrange
        let temp_dir = tempfile::tempdir().expect("temp dir");
        std::fs::write(
            temp_dir.path().join(FORMAT_FILE),
            format!("{}{}\n", FORMAT_PREFIX, CURRENT_FORMAT_VERSION + 1),
        )
        .expect("write marker");

        // Act
        let error = validate_format_marker(root(temp_dir.path()).as_ref(), temp_dir.path())
            .expect_err("unknown version");

        // Assert
        assert!(matches!(error, MidgeError::CompatibilityError(_)));
    }

    #[test]
    fn should_accept_the_exact_format_11_marker_without_mutating_it() {
        // Arrange
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let marker = b"midge-format-version=11\n";
        let path = temp_dir.path().join(FORMAT_FILE);
        std::fs::write(&path, marker).unwrap();

        // Act
        let result = validate_format_marker(root(temp_dir.path()).as_ref(), temp_dir.path());

        // Assert
        assert_eq!(result.unwrap(), 11);
        assert_eq!(std::fs::read(path).unwrap(), marker);
    }

    #[test]
    fn should_refuse_fixture_initialization_when_a_superseded_head_remains() {
        // Arrange
        let temp_dir = tempfile::tempdir().expect("temp dir");
        std::fs::create_dir_all(temp_dir.path().join("metadata")).expect("create metadata dir");
        std::fs::write(
            temp_dir.path().join("metadata/HEAD"),
            b"selected v10 authority",
        )
        .expect("write head");

        // Act
        let result = ensure_or_create_format_marker(&root(temp_dir.path()), temp_dir.path());

        // Assert
        assert!(matches!(result, Err(MidgeError::CompatibilityError(_))));
        assert!(!temp_dir.path().join(FORMAT_FILE).exists());
    }

    #[test]
    fn should_refuse_fixture_initialization_when_an_unselected_generation_remains() {
        // Arrange
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let generation = temp_dir
            .path()
            .join("metadata/generations/unselected/manifest");
        std::fs::create_dir_all(&generation).expect("create unselected generation");
        std::fs::write(generation.join("base"), b"staged base").expect("write staged base");

        // Act
        let result = ensure_or_create_format_marker(&root(temp_dir.path()), temp_dir.path());

        // Assert
        assert!(matches!(result, Err(MidgeError::CompatibilityError(_))));
        assert!(!temp_dir.path().join(FORMAT_FILE).exists());
    }

    #[test]
    fn should_reject_open_given_invalid_format_marker_when_starting() {
        // Arrange
        let temp_dir = tempfile::tempdir().expect("temp dir");
        std::fs::write(temp_dir.path().join(FORMAT_FILE), "not-a-format-marker\n")
            .expect("write malformed format marker");

        // Act
        let error = validate_format_marker(root(temp_dir.path()).as_ref(), temp_dir.path())
            .expect_err("malformed marker");

        // Assert
        assert!(matches!(
            error,
            MidgeError::CompatibilityError(message)
                if message.contains("invalid FORMAT marker")
                    && message.contains("expected FORMAT 11")
        ));
    }

    #[test]
    fn should_reject_open_given_non_verbatim_format_marker_when_starting() {
        // Arrange
        let non_verbatim_markers = [
            format!(" {FORMAT_PREFIX}{CURRENT_FORMAT_VERSION}\n"),
            format!("{FORMAT_PREFIX}{CURRENT_FORMAT_VERSION} \n"),
            format!("{FORMAT_PREFIX}{CURRENT_FORMAT_VERSION}\n\n"),
            format!("{FORMAT_PREFIX}{CURRENT_FORMAT_VERSION}\r\n"),
            format!("{FORMAT_PREFIX}{CURRENT_FORMAT_VERSION}"),
            format!("{FORMAT_PREFIX}+{CURRENT_FORMAT_VERSION}\n"),
            format!("{FORMAT_PREFIX} {CURRENT_FORMAT_VERSION}\n"),
            format!("{FORMAT_PREFIX}0{CURRENT_FORMAT_VERSION}\n"),
        ];

        for marker in non_verbatim_markers {
            let temp_dir = tempfile::tempdir().expect("temp dir");
            std::fs::write(temp_dir.path().join(FORMAT_FILE), &marker)
                .expect("write non-verbatim format marker");

            // Act
            let result = validate_format_marker(root(temp_dir.path()).as_ref(), temp_dir.path());

            // Assert
            assert!(
                matches!(result, Err(MidgeError::CompatibilityError(_))),
                "marker {marker:?} must be rejected, got {result:?}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn should_report_io_error_given_inaccessible_format_marker_when_validating() {
        // Arrange
        let temp_dir = tempfile::tempdir().expect("temp dir");
        ensure_or_create_format_marker(&root(temp_dir.path()), temp_dir.path())
            .expect("create marker");
        let marker_path = temp_dir.path().join(FORMAT_FILE);
        std::fs::remove_file(&marker_path).expect("remove FORMAT file");
        std::fs::create_dir(&marker_path).expect("replace FORMAT with directory");

        // Act
        let error = validate_format_marker(root(temp_dir.path()).as_ref(), temp_dir.path())
            .expect_err("inaccessible marker");

        // Assert
        assert!(matches!(error, MidgeError::Io(_)));
    }
}
