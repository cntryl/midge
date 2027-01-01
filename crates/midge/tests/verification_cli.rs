use cntryl_midge::{Engine, EngineHealth, OpenOptions, TransactionMode, WriteOptions};
use cntryl_midge_core::common::{resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT};
use cntryl_midge_core::io::RealFs;
use cntryl_midge_durability::selection::{local, Root};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

#[path = "verification_cli/format_12.rs"]
mod format_12;

fn fixture_path(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(relative)
}

fn run_verify(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_midge"))
        .args(args)
        .output()
        .expect("run midge verify")
}

fn parse_stdout(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).expect("parse verify JSON")
}

fn write_empty_database(path: &Path) -> Root {
    let fs = Arc::new(RealFs::open_existing(path).unwrap());
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let (_journal, recovered) =
        local::open(fs, [1; 16], &memory, DEFAULT_STORAGE_IO_TIMEOUT).unwrap();
    recovered.root
}

#[test]
fn should_verify_candidate_written_database_when_cli_runs() {
    // Arrange
    let directory = tempfile::tempdir().expect("create candidate database directory");
    let mut engine = cntryl_midge::Engine::open(
        cntryl_midge::OpenOptions::local(directory.path())
            .build()
            .expect("build candidate options"),
    )
    .expect("open candidate database");
    let family = engine.get_column_family("default").expect("default family");
    let mut write = engine
        .begin_tx(family.id(), cntryl_midge::TransactionMode::ReadWrite)
        .expect("begin candidate write");
    write
        .put(b"release/key".to_vec(), b"release/value".to_vec(), None)
        .expect("write candidate record");
    write
        .commit(cntryl_midge::WriteOptions::strict())
        .expect("commit candidate record");
    engine.flush_cf(&family).expect("flush candidate SST");
    engine
        .shutdown(std::time::Duration::from_secs(30))
        .expect("shut down candidate writer");
    drop(engine);

    // Act
    let output = run_verify(&[
        "verify",
        "--json",
        directory.path().to_str().expect("candidate database path"),
    ]);

    // Assert
    assert_eq!(output.status.code(), Some(0));
    let report = parse_stdout(&output);
    assert_eq!(report["schema_version"], 1);
    assert_eq!(report["health"], "Healthy");
    assert_eq!(report["sst_files_verified"], 1);
    assert_eq!(report["authoritative"], true);
    assert_eq!(output.stderr, [] as [u8; 0]);
}

fn write_single_table_database(path: &Path) -> (Root, String) {
    use cntryl_midge_core::codec::CompressionPolicy;
    use cntryl_midge_table::memtable::SkipListMemtable;

    let fs = Arc::new(RealFs::open_existing(path).unwrap());
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let (mut journal, initial) =
        local::open(fs.clone(), [1; 16], &memory, DEFAULT_STORAGE_IO_TIMEOUT).unwrap();
    let frozen = SkipListMemtable::new();
    frozen
        .put_with_seq(b"key".to_vec(), b"value".to_vec(), 2, None)
        .unwrap();
    let factory = local::TableFactory::new(&journal, 0, 4096, CompressionPolicy::None).unwrap();
    let flush = factory.flush(&frozen, 3, &memory).unwrap();
    let name = flush.id().name();
    journal.prepare_flush([2; 16], flush).unwrap();
    journal.commit_intent([2; 16], [3; 16]).unwrap();
    let root = local::read(fs.as_ref(), initial.root.database).unwrap();
    (root, name)
}

#[test]
fn should_emit_v1_json_when_verifying_a_selected_table_without_wal_rows() {
    // Arrange
    let directory = TempDir::new().unwrap();
    let path = directory.path();
    let (root, name) = write_single_table_database(path);
    let mut expected: Value =
        serde_json::from_str(include_str!("fixtures/verification/healthy_v1.json"))
            .expect("parse healthy report golden");
    expected["manifest_epoch"] = root.generation.into();
    expected["bytes_verified"] = std::fs::metadata(path.join(name)).unwrap().len().into();

    // Act
    let output = run_verify(&["verify", "--json", path.to_str().expect("fixture path")]);

    // Assert
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(parse_stdout(&output), expected);
    assert_eq!(output.stderr, [] as [u8; 0]);
}

#[cfg(any(unix, windows))]
#[test]
fn should_report_storage_failure_when_selected_metadata_or_tables_cannot_be_opened() {
    for index in 0..3 {
        // Arrange
        let directory = TempDir::new().unwrap();
        let path = directory.path();
        let (root, table) = write_single_table_database(path);
        let files = [
            local::metadata_path(&root.manifest).unwrap().0,
            local::metadata_path(&root.intents).unwrap().0,
            table,
        ];
        let blocked = path.join(&files[index]);
        let before = std::fs::read(&blocked).unwrap();
        #[cfg(unix)]
        {
            let other = path.join("outside-selection");
            std::fs::rename(&blocked, &other).unwrap();
            std::os::unix::fs::symlink(&other, &blocked).unwrap();
        }
        #[cfg(windows)]
        let locked = {
            use std::os::windows::fs::OpenOptionsExt;
            std::fs::OpenOptions::new()
                .read(true)
                .share_mode(0)
                .open(&blocked)
                .unwrap()
        };

        // Act
        let output = run_verify(&["verify", "--json", path.to_str().unwrap()]);

        // Assert
        #[cfg(windows)]
        drop(locked);
        let report = parse_stdout(&output);
        assert_eq!(output.status.code(), Some(3), "{blocked:?}: {report}");
        assert_eq!(report["error_kind"], "storage");
        assert_eq!(report["verification_scope"], "local_path");
        assert_eq!(report["schema_version"], 1);
        assert_eq!(std::fs::read(blocked).unwrap(), before);
    }
}

#[test]
fn should_report_degraded_health_given_obsolete_sst_files_and_json_verification() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path();

    let engine = Engine::open(OpenOptions::local(db_path).build().expect("build options"))
        .expect("open engine");
    let default_cf = engine
        .get_column_family("default")
        .expect("default column family");

    let mut tx = engine
        .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
        .expect("begin tx");
    tx.put(b"charlie".to_vec(), b"value-charlie".to_vec(), None)
        .expect("put charlie");
    tx.commit(WriteOptions::best_effort())
        .expect("commit best effort");
    engine.flush_cf(&default_cf).expect("flush default cf");

    std::fs::write(db_path.join("orphan.sst"), b"orphan-bytes").expect("write orphan file");

    // Act
    let metrics = engine
        .metrics()
        .get_runtime_metrics()
        .expect("runtime metrics");
    let layout = engine
        .metrics()
        .get_storage_layout()
        .expect("storage layout");
    let report = engine
        .storage_verifier()
        .verify_storage(Duration::from_secs(5))
        .expect("verify storage");
    let output = run_verify(&["verify", "--json", db_path.to_str().expect("database path")]);

    // Assert
    assert_eq!(metrics.health, EngineHealth::Degraded);
    assert!(
        metrics.obsolete_file_backlog >= 1,
        "obsolete file backlog should reflect orphaned SST files"
    );
    assert_eq!(layout.health, EngineHealth::Degraded);
    assert!(
        layout
            .obsolete_files
            .iter()
            .any(|name| name == "orphan.sst"),
        "storage layout should report obsolete SST artifacts"
    );
    assert_eq!(report.health, EngineHealth::Degraded);
    assert_eq!(
        output.status.code(),
        Some(1),
        "degraded verification should exit with code 1"
    );

    let json = parse_stdout(&output);
    assert_eq!(json["health"], "Degraded");
    assert_eq!(json["intent_entries_loaded"], 0);
}

#[test]
fn should_exit_zero_given_healthy_database_when_midge_verify_runs() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path();
    let mut engine = Engine::open(OpenOptions::local(db_path).build().expect("build options"))
        .expect("open engine");
    engine
        .shutdown(Duration::from_secs(2))
        .expect("shutdown healthy engine");

    // Act
    let output = run_verify(&["verify", "--json", db_path.to_str().expect("database path")]);

    // Assert
    assert_eq!(output.status.code(), Some(0));
    let report = parse_stdout(&output);
    assert_eq!(report["schema_version"], 1);
    assert_eq!(report["health"], "Healthy");
    assert_eq!(output.stderr, Vec::<u8>::new());
}

#[test]
fn should_emit_json_error_object_given_verify_failure_when_json_flag_requested() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let missing_path = temp_dir.path().join("missing-db");

    // Act
    let output = run_verify(&[
        "verify",
        "--json",
        missing_path.to_str().expect("database path"),
    ]);

    // Assert
    assert_eq!(output.status.code(), Some(3));
    let error = parse_stdout(&output);
    assert_eq!(error["schema_version"], 1);
    assert_eq!(error["status"], "error");
    assert_eq!(error["error_kind"], "storage");
    assert!(
        error["message"]
            .as_str()
            .is_some_and(|message| message.contains("does not exist")),
        "unexpected structured error: {error}"
    );
    assert_eq!(output.stderr, Vec::<u8>::new());
}

#[cfg(unix)]
#[test]
fn should_exit_three_given_inaccessible_storage_when_midge_verify_runs() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path();
    let mut engine = Engine::open(OpenOptions::local(db_path).build().expect("build options"))
        .expect("open engine");
    engine
        .shutdown(Duration::from_secs(2))
        .expect("shutdown healthy engine");
    let marker_path = db_path.join("FORMAT");
    std::fs::remove_file(&marker_path).expect("remove FORMAT file");
    std::fs::create_dir(&marker_path).expect("replace FORMAT with directory");

    // Act
    let output = run_verify(&["verify", "--json", db_path.to_str().expect("database path")]);

    // Assert
    assert_eq!(output.status.code(), Some(3));
    let error = parse_stdout(&output);
    assert_eq!(error["schema_version"], 1);
    assert_eq!(error["status"], "error");
    assert_eq!(error["error_kind"], "storage");
    assert!(
        error["message"]
            .as_str()
            .is_some_and(|message| message.contains("Is a directory")),
        "unexpected inaccessible-storage error: {error}"
    );
    assert_eq!(output.stderr, Vec::<u8>::new());
}

#[test]
fn should_report_usage_error_given_missing_db_path_when_verify_invoked() {
    // Arrange

    // Act
    let output = run_verify(&["verify", "--json"]);

    // Assert
    assert_eq!(output.status.code(), Some(2));
    let error = parse_stdout(&output);
    assert_eq!(error["schema_version"], 1);
    assert_eq!(error["status"], "error");
    assert_eq!(error["error_kind"], "usage");
    assert_eq!(output.stderr, Vec::<u8>::new());
}

#[test]
fn should_treat_unrecognized_flag_as_path_given_typoed_json_flag_when_verify_invoked() {
    // Arrange

    // Act
    let output = run_verify(&["verify", "--Json"]);

    // Assert
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(output.stdout, Vec::<u8>::new());
    let stderr = String::from_utf8(output.stderr).expect("utf8 stderr");
    assert!(
        stderr.contains("unknown flag '--Json'"),
        "unexpected usage error: {stderr}"
    );
    assert!(
        !stderr.contains("FORMAT"),
        "unknown flags must not be treated as storage paths: {stderr}"
    );
}

#[test]
fn should_report_storage_failure_when_a_selected_control_file_is_a_directory() {
    for name in ["FORMAT", "NAMESPACE", "ROOT"] {
        // Arrange
        let temp = TempDir::new().expect("database directory");
        let root = temp.path();
        write_empty_database(root);
        std::fs::remove_file(root.join(name)).unwrap();
        std::fs::create_dir(root.join(name)).expect("block metadata read");

        // Act
        let output = run_verify(&["verify", "--json", root.to_str().expect("database path")]);

        // Assert
        let error = parse_stdout(&output);
        assert_eq!(output.status.code(), Some(3), "{name}: {error}");
        assert_eq!(error["schema_version"], 1);
        assert_eq!(error["verification_scope"], "local_path");
        assert_eq!(error["error_kind"], "storage");
        assert_eq!(error["status"], "error");
        assert_eq!(output.stderr, [] as [u8; 0]);
    }
}

#[test]
fn should_preserve_compatibility_errors_when_a_selected_store_has_an_incompatible_marker() {
    for version in [9, 10, 11, 13] {
        // Arrange
        let temp = TempDir::new().expect("database directory");
        let root = temp.path();
        write_empty_database(root);
        let path = root.join("FORMAT");
        let unsupported = format!("midge-format-version={version}\n").into_bytes();
        std::fs::write(&path, &unsupported).unwrap();

        // Act
        let result = cntryl_midge::StorageVerifier::verify_path(root);
        let output = run_verify(&["verify", "--json", root.to_str().expect("database path")]);

        // Assert
        assert!(
            matches!(result, Err(cntryl_midge::MidgeError::CompatibilityError(_))),
            "FORMAT {version}: {result:?}"
        );
        assert_eq!(output.status.code(), Some(4));
        assert_eq!(parse_stdout(&output)["error_kind"], "corruption");
        assert_eq!(std::fs::read(&path).unwrap(), unsupported);
    }
}

#[test]
fn should_report_corruption_when_the_manifest_checksum_is_damaged() {
    // Arrange
    let temp = TempDir::new().expect("database directory");
    let root = temp.path();
    let selected = write_empty_database(root);
    let path = root.join(local::metadata_path(&selected.manifest).unwrap().0);
    let mut bytes = std::fs::read(&path).expect("read manifest");
    *bytes.last_mut().expect("checksum") ^= 1;
    std::fs::write(&path, &bytes).expect("damage checksum");

    // Act
    let result = cntryl_midge::StorageVerifier::verify_path(root);
    let output = run_verify(&["verify", "--json", root.to_str().expect("database path")]);

    // Assert
    assert!(
        matches!(result, Err(cntryl_midge::MidgeError::Corruption(_))),
        "{result:?}"
    );
    assert_eq!(output.status.code(), Some(4));
    assert_eq!(parse_stdout(&output)["error_kind"], "corruption");
    assert_eq!(std::fs::read(path).unwrap(), bytes);
}

#[test]
fn should_exit_four_given_corrupt_database_when_midge_verify_runs() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path();
    let mut engine = Engine::open(OpenOptions::local(db_path).build().expect("build options"))
        .expect("open engine");
    let default_cf = engine
        .get_column_family("default")
        .expect("default column family");
    let mut tx = engine
        .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
        .expect("begin write");
    tx.put(b"corrupt-me".to_vec(), b"value".to_vec(), None)
        .expect("put value");
    tx.commit(WriteOptions::strict()).expect("commit value");
    engine.flush_cf(&default_cf).expect("flush value");
    engine
        .shutdown(Duration::from_secs(2))
        .expect("shutdown before corruption");
    let sst_path = std::fs::read_dir(db_path)
        .expect("list SST directory")
        .map(|entry| entry.expect("read SST directory entry"))
        .map(|entry| entry.path())
        .find(|path| path.extension().is_some_and(|extension| extension == "sst"))
        .expect("flushed SST");
    let mut bytes = std::fs::read(&sst_path).expect("read SST");
    let last = bytes.last_mut().expect("non-empty SST");
    *last ^= 0x01;
    std::fs::write(&sst_path, bytes).expect("write corrupt SST");

    // Act
    let output = run_verify(&["verify", "--json", db_path.to_str().expect("database path")]);

    // Assert
    assert_eq!(output.status.code(), Some(4));
    let error = parse_stdout(&output);
    assert_eq!(error["schema_version"], 1);
    assert_eq!(error["status"], "error");
    assert_eq!(error["error_kind"], "corruption");
    assert_eq!(output.stderr, Vec::<u8>::new());
}

#[test]
fn should_reject_populated_release_fixtures_when_midge_verify_runs() {
    for fixture in ["v3_populated_v4_sst_db", "v9_populated_v5_sst_db"] {
        // Arrange
        let path = fixture_path("tests/fixtures/compatibility").join(fixture);
        let before = std::fs::read(path.join("FORMAT")).expect("read fixture marker");

        // Act
        let output = run_verify(&["verify", "--json", path.to_str().expect("fixture path")]);

        // Assert
        assert_eq!(output.status.code(), Some(4));
        let report = parse_stdout(&output);
        assert_eq!(report["error_kind"], "corruption");
        assert!(report["message"]
            .as_str()
            .expect("compatibility message")
            .contains("Compatibility error: expected a local FORMAT 12 selection"));
        assert_eq!(
            std::fs::read(path.join("FORMAT")).expect("reread fixture marker"),
            before
        );
        assert_eq!(output.stderr, [] as [u8; 0]);
    }
}

#[test]
fn should_emit_v1_json_given_degraded_local_database_when_midge_verify_runs() {
    // Arrange
    let temp = tempfile::tempdir().expect("create temporary directory");
    let root = write_empty_database(temp.path());
    std::fs::write(temp.path().join("orphan.sst"), b"orphan bytes").expect("write orphan SST");
    let mut expected: Value =
        serde_json::from_str(include_str!("fixtures/verification/degraded_v1.json"))
            .expect("parse degraded report golden");
    expected["manifest_epoch"] = root.generation.into();

    // Act
    let output = run_verify(&[
        "verify",
        "--json",
        temp.path().to_str().expect("database path"),
    ]);

    // Assert
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(parse_stdout(&output), expected);
    assert_eq!(output.stderr, [] as [u8; 0]);
}

#[test]
fn should_emit_v1_usage_error_json_given_missing_path_when_midge_verify_runs() {
    // Arrange
    let expected: Value =
        serde_json::from_str(include_str!("fixtures/verification/usage_error_v1.json"))
            .expect("parse usage error golden");

    // Act
    let output = run_verify(&["verify", "--json"]);

    // Assert
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(parse_stdout(&output), expected);
    assert_eq!(output.stderr, [] as [u8; 0]);
}

#[test]
fn should_emit_v1_storage_error_json_given_missing_database_when_midge_verify_runs() {
    // Arrange
    let temp = tempfile::tempdir().expect("create temporary directory");
    let path = temp.path().join("missing-db");
    let expected_message = format!("storage path '{}' does not exist", path.display());
    let expected_template = include_str!("fixtures/verification/storage_error_v1.json").trim();
    let expected: Value = serde_json::from_str(&expected_template.replace(
        "{{message}}",
        &serde_json::to_string(&expected_message).unwrap(),
    ))
    .expect("parse storage error golden");

    // Act
    let output = run_verify(&["verify", "--json", path.to_str().expect("database path")]);

    // Assert
    assert_eq!(output.status.code(), Some(3));
    assert_eq!(parse_stdout(&output), expected);
    assert_eq!(output.stderr, [] as [u8; 0]);
}

#[test]
fn should_emit_v1_corruption_error_json_given_future_format_when_midge_verify_runs() {
    // Arrange
    let directory = tempfile::tempdir().expect("create future format fixture");
    write_empty_database(directory.path());
    std::fs::write(directory.path().join("FORMAT"), "midge-format-version=13\n")
        .expect("write future format marker");
    let output_path = directory.path().to_str().expect("fixture path");
    let expected_message = "Compatibility error: expected FORMAT 12";
    let expected_template = include_str!("fixtures/verification/corruption_error_v1.json").trim();
    let expected: Value = serde_json::from_str(&expected_template.replace(
        "{{message}}",
        &serde_json::to_string(expected_message).unwrap(),
    ))
    .expect("parse corruption error golden");

    // Act
    let output = run_verify(&["verify", "--json", output_path]);

    // Assert
    assert_eq!(output.status.code(), Some(4));
    assert_eq!(parse_stdout(&output), expected);
    assert_eq!(output.stderr, [] as [u8; 0]);
}
