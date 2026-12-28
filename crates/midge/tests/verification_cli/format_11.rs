use super::{parse_stdout, run_verify};
use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::common::{resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT};
use cntryl_midge_core::io::RealFs;
use cntryl_midge_durability::selection::{local, wal::Transaction, Root};
use cntryl_midge_durability::wal::{encoding::TxnBatchRecord, WalOpKind};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

// A sealed transaction hides a value with a range deletion. Keep its WAL
// selected after flushing and put a new transaction in the active segment.
fn selected_history(path: &Path, commit_flush: bool) -> (Root, String) {
    let fs = Arc::new(RealFs::open_existing(path).unwrap());
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let (mut journal, recovered) =
        local::open(fs.clone(), [1; 16], &memory, DEFAULT_STORAGE_IO_TIMEOUT).unwrap();
    let put = TxnBatchRecord {
        cf_id: 0,
        op: WalOpKind::Put,
        key: b"key".as_slice().into(),
        value: Some(b"old".as_slice().into()),
        seq: 2,
        expiration: None,
        range_end: None,
    };
    let delete = TxnBatchRecord {
        cf_id: 0,
        op: WalOpKind::DeleteRange,
        key: b"a".as_slice().into(),
        value: None,
        seq: 3,
        expiration: None,
        range_end: Some(b"z".as_slice().into()),
    };
    let txn = Transaction {
        id: 1,
        family: 0,
        begin: 1,
        commit: 4,
    };
    journal
        .append(txn, [Ok([put.clone()]), Ok([delete])])
        .unwrap();
    journal.rotate([2; 16]).unwrap();
    let rows = local::recover_memtables(fs.as_ref(), recovered.root.database, &memory).unwrap();
    let factory = local::TableFactory::new(&journal, 0, 4096, CompressionPolicy::None).unwrap();
    let output = factory
        .flush(&rows.memtables[&0], txn.commit, &memory)
        .unwrap();
    let name = output.id().name();
    journal.prepare_flush([3; 16], output).unwrap();
    if commit_flush {
        journal.commit_intent([3; 16], [4; 16]).unwrap();
    }
    let next = Transaction {
        id: 2,
        family: 0,
        begin: 5,
        commit: 7,
    };
    journal
        .append(next, [Ok([TxnBatchRecord { seq: 6, ..put }])])
        .unwrap();
    let selected = journal.sync_group([5; 16]).unwrap().clone();
    (selected, name)
}

fn contents(path: &Path) -> BTreeMap<std::ffi::OsString, Vec<u8>> {
    fs::read_dir(path)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (entry.file_name(), fs::read(entry.path()).unwrap())
        })
        .collect()
}

fn verify_unchanged(path: &Path, code: i32) -> Value {
    let before = contents(path);
    let output = run_verify(&["verify", "--json", path.to_str().unwrap()]);
    let report = parse_stdout(&output);
    assert_eq!(before, contents(path));
    assert_eq!(output.stderr, Vec::<u8>::new());
    assert_eq!(output.status.code(), Some(code), "{report}");
    assert_eq!(report["schema_version"], 1);
    assert_eq!(report["verification_scope"], "local_path");
    report
}

fn salvage_unchanged(path: &Path, code: i32, flags: &[&str]) -> Vec<Value> {
    let before = contents(path);
    let mut args = vec!["salvage", "--json"];
    args.extend_from_slice(flags);
    args.push(path.to_str().unwrap());
    let output = run_verify(&args);
    assert_eq!(before, contents(path));
    assert_eq!(output.stderr, Vec::<u8>::new());
    let stdout = std::str::from_utf8(&output.stdout).unwrap();
    assert_eq!(output.status.code(), Some(code), "{stdout}");
    stdout
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[test]
fn should_export_all_raw_sst_records_when_the_wal_has_been_retired() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (root, table) = selected_history(path, true);
    let fs = Arc::new(RealFs::open_existing(path).unwrap());
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let (mut journal, _) =
        local::open(fs.clone(), [9; 16], &memory, DEFAULT_STORAGE_IO_TIMEOUT).unwrap();
    assert_eq!(journal.retire_covered([10; 16]).unwrap(), 1);
    drop(journal);
    let catalog = local::Catalog::read(fs.as_ref(), &root).unwrap();
    let (_, selected) = catalog.tables().next().unwrap();
    fs::copy(path.join(&table), path.join("unselected.sst")).unwrap();

    // Act
    let lines = salvage_unchanged(path, 0, &[]);

    // Assert
    assert_eq!(lines.len(), 4);
    assert_eq!(lines[0]["source"], "wal");
    assert_eq!(lines[0]["sequence"], 6);
    for row in &lines[1..3] {
        assert_eq!(row["type"], "record");
        assert_eq!(row["source"], "sst");
        assert_eq!(row["database"], hex::encode(root.database));
        assert_eq!(row["table"], hex::encode(selected.id().table));
        assert_eq!(row["digest"], hex::encode(selected.digest()));
        assert_eq!(row["selected_end"], selected.length());
        assert_eq!(row["family"], 0);
        assert_eq!(row["visibility"], "unknown");
        assert!(row.get("transaction").is_none());
    }
    assert_eq!(lines[1]["sequence"], 2);
    assert_eq!(lines[1]["kind"], "Put");
    assert_eq!(lines[1]["key_hex"], hex::encode(b"key"));
    assert_eq!(lines[1]["value_hex"], hex::encode(b"old"));
    assert_eq!(lines[2]["sequence"], 3);
    assert_eq!(lines[2]["kind"], "DeleteRange");
    assert_eq!(lines[2]["key_hex"], hex::encode(b"a"));
    assert_eq!(lines[2]["range_end_hex"], hex::encode(b"z"));
    assert_eq!(lines[3]["records"], 3);
    assert_eq!(lines[3]["omitted_extents"], 0);
    assert_eq!(lines[3]["wal_only"], false);
    assert_eq!(lines[3]["consistent_snapshot"], false);
}

#[test]
fn should_omit_a_whole_sst_when_the_covering_range_page_is_damaged() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (root, name) = selected_history(path, true);
    let fs = RealFs::open_existing(path).unwrap();
    let catalog = local::Catalog::read(&fs, &root).unwrap();
    let (_, selected) = catalog.tables().next().unwrap();
    let reader = selected
        .open_local(&fs, ResourceBudget::new(1024 * 1024).into())
        .unwrap();
    let mut range = None;
    reader
        .visit_index(|entry| {
            if matches!(
                entry.boundary,
                cntryl_midge_table::sst::v6::Boundary::Range { .. }
            ) {
                range = Some(entry.handle());
            }
            Ok(true)
        })
        .unwrap();
    drop(reader);
    let handle = range.unwrap();
    let file = path.join(name);
    let mut damaged = fs::read(&file).unwrap();
    damaged[usize::try_from(handle.offset + handle.size - 5).unwrap()] ^= 1;
    fs::write(file, damaged).unwrap();

    // Act
    let lines = salvage_unchanged(path, 4, &[]);

    // Assert
    assert_eq!(lines.len(), 5);
    for row in &lines[..3] {
        assert_eq!(row["source"], "wal");
        assert_eq!(row["visibility"], "unknown");
    }
    assert_eq!(lines[3]["type"], "omitted");
    assert_eq!(lines[3]["source"], "sst");
    assert_eq!(lines[3]["table"], hex::encode(selected.id().table));
    assert_eq!(lines[3]["digest"], hex::encode(selected.digest()));
    assert_eq!(lines[3]["start"], 0);
    assert_eq!(lines[3]["end"], selected.length());
    assert_eq!(lines[4]["records"], 3);
    assert_eq!(lines[4]["omitted_extents"], 1);
    assert_eq!(lines[4]["consistent_snapshot"], false);
}

#[test]
fn should_exclude_pending_flushes_when_exporting_raw_table_records() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (_, name) = selected_history(path, false);
    fs::remove_file(path.join(name)).unwrap();

    // Act
    let lines = salvage_unchanged(path, 0, &[]);

    // Assert
    assert_eq!(lines.len(), 4);
    assert!(lines[..3].iter().all(|line| line["source"] == "wal"));
    assert_eq!(lines[3]["records"], 3);
    assert_eq!(lines[3]["omitted_extents"], 0);
}

#[test]
fn should_release_table_memory_when_salvage_cannot_finish() {
    use cntryl_midge::MidgeError;

    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (root, _) = selected_history(path, true);
    let fs = RealFs::open_existing(path).unwrap();
    let memory = ResourceBudget::new(1024 * 1024);
    let tiny = ResourceBudget::new(1);
    let mut deliveries = 0;
    let before = contents(path);

    // Act
    let limited = local::salvage_tables(&fs, &root, &tiny, |_, _| panic!("unverified row"));
    let sink = local::salvage_tables(&fs, &root, &memory, |_, _| {
        deliveries += 1;
        Err(MidgeError::Corruption("sink failure".into()))
    });

    // Assert
    assert!(matches!(limited, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(tiny.used(), 0);
    assert!(matches!(sink, Err(MidgeError::Corruption(message)) if message == "sink failure"));
    assert_eq!(deliveries, 1);
    assert_eq!(memory.used(), 0);
    assert_eq!(before, contents(path));
}

#[test]
fn should_refuse_to_mix_a_wal_export_with_tables_when_the_selected_cut_changes() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    selected_history(path, true);
    let fs = Arc::new(RealFs::open_existing(path).unwrap());
    let root = local::salvage_wal(fs.as_ref(), |_| Ok(())).unwrap();
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let (_journal, _) =
        local::open(fs.clone(), [9; 16], &memory, DEFAULT_STORAGE_IO_TIMEOUT).unwrap();
    let before = contents(path);

    // Act
    let export = local::salvage_tables(fs.as_ref(), &root, &memory, |_, _| panic!("mixed cut"));

    // Assert
    assert!(matches!(export, Err(cntryl_midge::MidgeError::Fenced(_))));
    assert_eq!(before, contents(path));
}

#[test]
fn should_export_only_selected_raw_records_when_salvaging_format_11_wal() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (root, table) = selected_history(path, true);
    // The WAL export must work even when the database cannot serve reads.
    fs::remove_file(path.join(table)).unwrap();
    fs::copy(
        path.join(local::segment_path(1).0),
        path.join(local::segment_path(3).0),
    )
    .unwrap();

    // Act
    let lines = salvage_unchanged(path, 0, &["--wal-only"]);

    // Assert
    assert_eq!(lines.len(), 4);
    for line in &lines[..3] {
        assert_eq!(line["type"], "record");
        assert_eq!(line["database"], hex::encode(root.database));
        assert_eq!(line["visibility"], "unknown");
        assert_eq!(line["family"], 0);
    }
    assert_eq!(lines[0]["transaction"], 1);
    assert_eq!(lines[0]["segment"], 1);
    assert_eq!(lines[0]["sequence"], 2);
    assert_eq!(lines[0]["kind"], "Put");
    assert_eq!(lines[0]["key_hex"], hex::encode(b"key"));
    assert_eq!(lines[0]["value_hex"], hex::encode(b"old"));
    assert_eq!(lines[1]["kind"], "DeleteRange");
    assert_eq!(lines[1]["range_end_hex"], hex::encode(b"z"));
    assert_eq!(lines[1]["commit"], 4);
    let active = root.active.unwrap();
    assert_eq!(lines[2]["segment"], active.segment);
    assert_eq!(lines[2]["digest"], hex::encode(active.digest));
    assert_eq!(lines[2]["sequence"], 6);
    assert_eq!(lines[3]["type"], "summary");
    assert_eq!(lines[3]["wal_only"], true);
    assert_eq!(lines[3]["records"], 3);
    assert_eq!(lines[3]["omitted_extents"], 0);
    assert_eq!(lines[3]["consistent_snapshot"], false);
}

#[test]
fn should_omit_a_whole_spilled_transaction_when_salvaging_a_torn_sealed_wal() {
    use cntryl_midge_durability::wal::frame::{decode_frame_header, WAL_FRAME_HEADER_LEN};

    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (root, _) = selected_history(path, true);
    let file = path.join(local::segment_path(1).0);
    let bytes = fs::read(&file).unwrap();
    let (header, _) = decode_frame_header(&bytes[..WAL_FRAME_HEADER_LEN]).unwrap();
    fs::write(file, &bytes[..bytes.len() - 1]).unwrap();

    // Act
    let lines = salvage_unchanged(path, 4, &["--wal-only"]);

    // Assert
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[0]["type"], "omitted");
    assert_eq!(lines[0]["segment"], 1);
    assert_eq!(lines[0]["start"], header + WAL_FRAME_HEADER_LEN);
    assert_eq!(lines[0]["end"], bytes.len());
    assert_eq!(lines[1]["segment"], root.active.unwrap().segment);
    assert_eq!(lines[1]["sequence"], 6);
    assert_eq!(lines[2]["type"], "summary");
    assert_eq!(lines[2]["records"], 1);
    assert_eq!(lines[2]["omitted_extents"], 1);
}

#[test]
fn should_omit_the_entire_active_extent_when_its_selected_digest_differs() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (mut root, _) = selected_history(path, true);
    let mut active = root.active.unwrap();
    active.digest[0] ^= 1;
    root.active = Some(active);
    fs::write(path.join("ROOT"), root.encode().unwrap()).unwrap();

    // Act
    let lines = salvage_unchanged(path, 4, &["--wal-only"]);

    // Assert
    assert_eq!(lines.len(), 4);
    assert_eq!(lines[2]["type"], "omitted");
    assert_eq!(lines[2]["segment"], active.segment);
    assert_eq!(lines[2]["start"], 0);
    assert_eq!(lines[2]["end"], active.end);
    assert_eq!(lines[3]["type"], "summary");
    assert_eq!(lines[3]["records"], 2);
}

#[test]
fn should_refuse_to_export_unselected_segments_when_the_history_index_is_missing() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (root, _) = selected_history(path, true);
    fs::remove_file(path.join(local::history_path(root.wal.unwrap().id).0)).unwrap();

    // Act
    let lines = salvage_unchanged(path, 4, &[]);

    // Assert
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0]["type"], "error");
    assert_eq!(lines[0]["error_kind"], "corruption");
}

#[test]
fn should_propagate_a_sink_failure_when_exporting_the_first_selected_record() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    selected_history(path, true);
    let fs = RealFs::open_existing(path).unwrap();
    let before = contents(path);
    let mut deliveries = 0;

    // Act
    let result = local::salvage_wal(&fs, |_| {
        deliveries += 1;
        Err(cntryl_midge::MidgeError::Corruption("sink failure".into()))
    });

    // Assert
    assert_eq!(deliveries, 1);
    assert!(
        matches!(result, Err(cntryl_midge::MidgeError::Corruption(message)) if message == "sink failure")
    );
    assert_eq!(contents(path), before);
}

#[test]
fn should_report_the_selected_history_when_verifying_format_11() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (root, name) = selected_history(path, true);
    let bytes = fs::metadata(path.join(name)).unwrap().len();

    // Act
    let report = verify_unchanged(path, 0);

    // Assert
    assert_eq!(
        report,
        json!({
            "schema_version": 1,
            "verification_scope": "local_path",
            "manifest_epoch": root.generation,
            "manifest_files_verified": 1,
            "sst_files_verified": 1,
            "bytes_verified": bytes + 14,
            "data_blocks_verified": 2,
            "wal_boundary": 7,
            "wal_recovery_records_replayed": 3,
            "wal_recovery_bytes_replayed": 14,
            "intent_entries_loaded": 0,
            "authoritative": true,
            "health": "Healthy"
        })
    );
}

#[test]
fn should_report_degraded_health_when_a_format_11_intent_is_pending() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    selected_history(path, false);

    // Act
    let report = verify_unchanged(path, 1);

    // Assert
    assert_eq!(report["health"], "Degraded");
    assert_eq!(report["intent_entries_loaded"], 1);
    assert_eq!(report["manifest_files_verified"], 0);
    assert_eq!(report["sst_files_verified"], 1);
}

#[test]
fn should_refuse_a_missing_output_when_a_format_11_flush_is_pending() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (_, name) = selected_history(path, false);
    fs::remove_file(path.join(name)).unwrap();

    // Act
    let error = verify_unchanged(path, 4);

    // Assert
    assert_eq!(error["error_kind"], "corruption");
}

#[test]
fn should_report_degraded_health_when_format_11_has_unselected_tables() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    selected_history(path, true);
    fs::write(path.join("orphan.sst"), b"unrelated bytes").unwrap();

    // Act
    let report = verify_unchanged(path, 1);

    // Assert
    assert_eq!(report["health"], "Degraded");
    assert_eq!(report["intent_entries_loaded"], 0);
    assert_eq!(report["sst_files_verified"], 1);
}

#[test]
fn should_refuse_a_cloud_cache_when_it_contains_a_complete_local_selection() {
    use cntryl_midge_durability::selection::namespace::{Namespace, Roles};

    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (root, _) = selected_history(path, true);
    let cache = tempfile::tempdir().unwrap();
    let fs = RealFs::open_existing(cache.path()).unwrap();
    Namespace::new(root.database, [9; 16], Roles::CACHE)
        .unwrap()
        .claim_local(&fs)
        .unwrap();
    fs::copy(cache.path().join("NAMESPACE"), path.join("NAMESPACE")).unwrap();

    // Act
    let error = verify_unchanged(path, 4);

    // Assert
    assert_eq!(error["error_kind"], "corruption");
}

#[test]
fn should_report_corruption_when_a_selected_format_11_wal_is_missing() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (root, _) = selected_history(path, true);
    let active = local::segment_path(root.active.unwrap().segment);
    fs::remove_file(path.join(active.0)).unwrap();

    // Act
    let error = verify_unchanged(path, 4);

    // Assert
    assert_eq!(error["error_kind"], "corruption");
}

#[test]
fn should_report_corruption_when_a_selected_v6_data_page_changes() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (root, name) = selected_history(path, true);
    let fs = RealFs::open_existing(path).unwrap();
    let catalog = local::Catalog::read(&fs, &root).unwrap();
    let (_, table) = catalog.tables().next().unwrap();
    let reader = table
        .open_local(&fs, ResourceBudget::new(1024 * 1024).into())
        .unwrap();
    let mut pages = Vec::new();
    reader
        .visit_index(|entry| {
            pages.push(entry.handle());
            Ok(true)
        })
        .unwrap();
    drop(reader);
    assert_eq!(pages.len(), 2, "one point page and one covering range page");
    let file = path.join(name);
    let original = fs::read(&file).unwrap();
    for page in pages {
        let mut damaged = original.clone();
        let last_payload = usize::try_from(page.offset + page.size - 5).unwrap();
        damaged[last_payload] ^= 1;
        fs::write(&file, damaged).unwrap();

        // Act
        let error = verify_unchanged(path, 4);

        // Assert
        assert_eq!(error["error_kind"], "corruption");
    }
}

#[test]
fn should_reject_damage_when_verifying_selected_format_11_objects() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let (root, table) = selected_history(path, true);
    for name in [
        "NAMESPACE".into(),
        "ROOT".into(),
        local::metadata_path(&root.manifest).unwrap().0,
        local::metadata_path(&root.intents).unwrap().0,
        local::history_path(root.wal.as_ref().unwrap().id).0,
        local::segment_path(1).0,
        local::segment_path(root.active.unwrap().segment).0,
        table,
    ] {
        let file = path.join(name);
        let original = fs::read(&file).unwrap();
        let mut damaged = original.clone();
        *damaged.last_mut().unwrap() ^= 1;
        fs::write(&file, damaged).unwrap();

        // Act
        let error = verify_unchanged(path, 4);

        // Assert
        assert_eq!(error["status"], "error");
        assert_eq!(error["error_kind"], "corruption");
        fs::write(file, original).unwrap();
    }
}
