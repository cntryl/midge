//! A power loss during an unsynced append can persist the record's first page
//! and the file length without a later page, which then reads as zeros. The
//! record frames a complete extent but fails its CRC (#1251).

use super::*;

const PAGE_BYTES: u64 = 4096;

fn small_edit(next_seq: u64) -> ManifestEdit {
    ManifestEdit::BumpNextSstSeq { cf_id: 0, next_seq }
}

/// A batch, the record type of the failing append, whose record spans more
/// than the tail of one page.
fn large_batch() -> Vec<ManifestEdit> {
    (1_000..1_080).map(small_edit).collect()
}

/// Appends durable small edits until the journal ends in the last 512 bytes
/// of its first page. Returns how many edits are durable.
fn append_until_near_page_end(
    append: &mut impl FnMut(&ManifestEdit),
    len: impl Fn() -> u64,
) -> usize {
    let mut durable = 0;
    while len() < PAGE_BYTES - 512 {
        append(&small_edit(u64::try_from(durable).expect("edit count") + 1));
        durable += 1;
    }
    durable
}

/// A real journal whose final append wrote `large_batch` across the first page
/// boundary, then lost that page and everything after it: the file keeps the
/// record's full length, page 1 reads as zeros, and its marker is gone.
/// Returns the directory, the durable edit count and the damaged record.
fn journal_with_unwritten_record_page() -> (tempfile::TempDir, usize, std::ops::Range<usize>) {
    let td = tempdir().expect("create temp directory");
    let path = td.path().join(JOURNAL_FILE);
    let len = || std::fs::metadata(&path).map_or(0, |metadata| metadata.len());
    let durable = append_until_near_page_end(
        &mut |edit| {
            append_edit(td.path(), edit).expect("append durable edit");
        },
        len,
    );
    let record_start = len();
    append_edit_batch(td.path(), &large_batch()).expect("append large batch");
    let mut bytes = std::fs::read(&path).expect("read journal");
    let record_end = record_end(td.path(), record_start);
    assert!(
        record_end > PAGE_BYTES,
        "the record must cross the page boundary"
    );
    let page_end = usize::try_from(PAGE_BYTES).expect("page size");
    let record_end = usize::try_from(record_end).expect("record end");
    bytes.truncate(record_end);
    bytes[page_end..].fill(0);
    write_and_sync_test_journal(td.path(), &bytes);
    let start = usize::try_from(record_start).expect("record start");
    (td, durable, start..record_end)
}

fn record_end(db: &Path, record_start: u64) -> u64 {
    let fs: std::sync::Arc<dyn cntryl_midge_core::io::traits::Fs> =
        std::sync::Arc::new(cntryl_midge_core::io::real::RealFs::new(db).expect("open RealFs"));
    let file = open_journal_for_replay(&fs)
        .expect("open journal")
        .expect("journal exists");
    let file_len = file.len().expect("journal length");
    let JournalRecordStatus::Record(record) =
        read_journal_record(&*file, record_start, file_len, true).expect("read record")
    else {
        panic!("expected a complete record at {record_start}");
    };
    record.next_offset
}

#[test]
fn should_keep_durable_edits_when_final_append_lost_a_later_page() {
    // Arrange
    let (td, durable, _) = journal_with_unwritten_record_page();

    // Act
    let edits = replay_journal(td.path()).expect("an unwritten page of an unsynced append is torn");

    // Assert: every acknowledged edit survives and the torn edit is dropped.
    assert_eq!(edits.len(), durable);
}

#[test]
fn should_keep_durable_edits_when_torn_append_left_only_its_own_marker() {
    // Arrange: the interrupted append's marker landed on a later page that
    // did persist, and it ends the file.
    let (td, durable, _) = journal_with_unwritten_record_page();
    let mut bytes = std::fs::read(td.path().join(JOURNAL_FILE)).expect("read journal");
    bytes.extend_from_slice(&fsync_marker_record());
    write_and_sync_test_journal(td.path(), &bytes);

    // Act
    let edits = replay_journal(td.path()).expect("the unsynced append's marker is not durable");

    // Assert
    assert_eq!(edits.len(), durable);
}

#[test]
fn should_reject_unwritten_record_page_as_corruption_when_two_markers_follow() {
    // Arrange: two verified markers after the damaged record prove a later
    // sync completed, so the record was durable.
    let (td, _, _) = journal_with_unwritten_record_page();
    let mut bytes = std::fs::read(td.path().join(JOURNAL_FILE)).expect("read journal");
    bytes.extend_from_slice(&fsync_marker_record());
    bytes.extend_from_slice(&fsync_marker_record());
    write_and_sync_test_journal(td.path(), &bytes);

    // Act
    let result = replay_journal(td.path());

    // Assert
    assert!(matches!(
        result,
        Err(cntryl_midge_core::common::MidgeError::Corruption(_))
    ));
}

#[test]
fn should_reject_final_record_crc_mismatch_as_corruption_when_no_page_is_unwritten() {
    // Arrange: the same final record, intact except for one flipped byte. No
    // page-granular writeback explains it.
    let (td, _, record) = journal_with_unwritten_record_page();
    let mut bytes = std::fs::read(td.path().join(JOURNAL_FILE)).expect("read journal");
    let page_end = usize::try_from(PAGE_BYTES).expect("page size");
    bytes[page_end..record.end].fill(0xA5);
    bytes[record.start + 8] ^= 1;
    write_and_sync_test_journal(td.path(), &bytes);

    // Act
    let result = replay_journal(td.path());

    // Assert
    assert!(matches!(
        result,
        Err(cntryl_midge_core::common::MidgeError::Corruption(_))
    ));
}

#[cfg(feature = "failpoints")]
#[test]
fn should_recover_durable_edits_when_power_loss_keeps_unwritten_page_of_interrupted_append() {
    // Arrange: durable edits fill most of page 0 on a crash device; the next
    // append crosses into page 1 and the process dies before its sync.
    use cntryl_midge_core::simulation::crash_fs::{CrashDevice, Subject};
    let _gate = cntryl_midge_core::failpoints::test_failpoint_guard();
    let device = CrashDevice::new();
    let fs: std::sync::Arc<dyn cntryl_midge_core::io::traits::Fs> =
        std::sync::Arc::new(device.fs());
    let journal_len = || {
        fs.metadata(&cntryl_midge_core::io::traits::FsPath::new(JOURNAL_FILE))
            .map_or(0, |metadata| metadata.len)
    };
    let durable = append_until_near_page_end(
        &mut |edit| {
            append_edit_with_fs(&fs, edit).expect("append durable edit");
        },
        journal_len,
    );
    let crashing = device.clone();
    let _crash =
        fail::FailGuard::with_callback("midge::manifest::before_required_sync", move || {
            crashing.process_crash();
        })
        .expect("configure crash before sync");
    append_edit_batch_with_fs(&fs, &large_batch()).expect_err("the crashed process cannot sync");

    // Act: power loss keeps the full length and page 0, but not page 1.
    device.power_loss_with(|decision| match &decision.subject {
        Subject::Page { page: 1, .. } => 0,
        _ => decision.options - 1,
    });
    let restarted: std::sync::Arc<dyn cntryl_midge_core::io::traits::Fs> =
        std::sync::Arc::new(device.fs());
    let edits = replay_journal_with_fs(&restarted);

    // Assert
    let edits = edits.expect("the interrupted append is a torn tail");
    assert_eq!(edits.len(), durable);
}

/// A checkpoint empties the journal, so the next append is its first record.
#[cfg(feature = "failpoints")]
#[test]
fn should_load_the_checkpoint_when_power_loss_drops_a_page_of_the_first_append_after_it() {
    // Arrange: a durable edit is folded into a durable snapshot, then the next
    // append spans two pages and the process dies before its sync.
    use cntryl_midge_core::simulation::crash_fs::{CrashDevice, Subject};
    let _gate = cntryl_midge_core::failpoints::test_failpoint_guard();
    let device = CrashDevice::new();
    let fs: std::sync::Arc<dyn cntryl_midge_core::io::traits::Fs> =
        std::sync::Arc::new(device.fs());
    let journal_len = || {
        fs.metadata(&cntryl_midge_core::io::traits::FsPath::new(JOURNAL_FILE))
            .map_or(0, |metadata| metadata.len)
    };
    append_edit_with_fs(&fs, &small_edit(7)).expect("append durable edit");
    let manifest = ManifestPersistence::load_with_fs_and_policy(&fs, crate::RecoveryPolicy::Strict)
        .expect("load before the checkpoint");
    ManifestPersistence::save_snapshot_and_truncate_journal_with_fs(&fs, &manifest)
        .expect("write the checkpoint");
    assert_eq!(journal_len(), 0, "the checkpoint empties the journal");
    let crashing = device.clone();
    let _crash =
        fail::FailGuard::with_callback("midge::manifest::before_required_sync", move || {
            crashing.process_crash();
        })
        .expect("configure crash before sync");
    let batch: Vec<_> = (1_000..1_400).map(small_edit).collect();
    append_edit_batch_with_fs(&fs, &batch).expect_err("the crashed process cannot sync");

    // Act: power loss keeps the full length and page 0, but not page 1.
    let mut lost_pages = 0;
    device.power_loss_with(|decision| match &decision.subject {
        Subject::Page { page: 1, .. } => {
            lost_pages += 1;
            0
        }
        _ => decision.options - 1,
    });
    assert_eq!(lost_pages, 1, "the append must span the page boundary");
    let restarted: std::sync::Arc<dyn cntryl_midge_core::io::traits::Fs> =
        std::sync::Arc::new(device.fs());
    let loaded =
        ManifestPersistence::load_with_fs_and_policy(&restarted, crate::RecoveryPolicy::Strict);

    // Assert
    let loaded = loaded.expect("the interrupted append is a torn tail");
    assert_eq!(loaded.next_sst_seqs.get(&0), Some(&7));
}

/// A snapshot that covers `covered` edits, beside a journal whose only append
/// carries `edit_id` and lost the page range `lost`. Without `keep_marker` the
/// marker of the append is gone too.
fn first_append_with_lost_page(
    covered: Option<u64>,
    edit_id: u64,
    lost: std::ops::Range<usize>,
    keep_marker: bool,
) -> tempfile::TempDir {
    let td = tempdir().expect("create temp directory");
    let batch = ManifestEdit::Batch((1_000..1_400).map(small_edit).collect());
    let mut bytes = encode_test_record(edit_id, &batch, &batch);
    let record_end = bytes.len();
    assert!(record_end > lost.end, "the record must hold the lost page");
    if keep_marker {
        bytes.extend_from_slice(&fsync_marker_record_for(edit_id));
    }
    bytes[lost].fill(0);
    write_and_sync_test_journal(td.path(), &bytes);
    if let Some(covered) = covered {
        let mut manifest = crate::metadata::Manifest::default();
        manifest.next_sst_seqs.insert(0, 7);
        manifest.edit_checkpoint_id = covered;
        let bytes = crate::metadata::codec::encode(crate::metadata::codec::MANIFEST, &manifest)
            .expect("encode snapshot");
        std::fs::write(
            td.path().join(crate::metadata::files::MANIFEST_SNAPSHOT),
            bytes,
        )
        .expect("write snapshot");
    }
    td
}

fn fsync_marker_record_for(edit_id: u64) -> Vec<u8> {
    encode_journal_record(
        FSYNC_MARKER_TYPE,
        &FsyncMarker {
            last_persisted_sequence: edit_id,
            ts_millis: 0,
        },
    )
    .expect("encode marker")
}

const FIRST_PAGE: std::ops::Range<usize> = 0..4096;
const SECOND_PAGE: std::ops::Range<usize> = 4096..8192;

#[test]
fn should_load_the_checkpoint_and_append_when_the_first_append_lost_a_page() {
    // Arrange: the lost page with the header, and a later one, with and
    // without the marker that ends the append.
    for (lost, keep_marker) in [
        (FIRST_PAGE, true),
        (SECOND_PAGE, true),
        (SECOND_PAGE, false),
    ] {
        let td = first_append_with_lost_page(Some(4), 5, lost.clone(), keep_marker);

        // Act
        let loaded = ManifestPersistence::load(td.path());
        let appended = append_edit(td.path(), &small_edit(8));
        let reloaded = ManifestPersistence::load(td.path());

        // Assert: nothing acknowledged is lost, and the journal is usable.
        let context = format!("lost={lost:?} marker={keep_marker}");
        assert_eq!(loaded.expect(&context).next_sst_seqs.get(&0), Some(&7));
        assert_eq!(appended.expect(&context), 5);
        assert_eq!(reloaded.expect(&context).next_sst_seqs.get(&0), Some(&8));
    }
}

#[test]
fn should_refuse_a_first_record_with_a_lost_page_when_the_checkpoint_does_not_cover_it() {
    // Arrange: no snapshot, edits missing between the snapshot and the append,
    // an append whose id is unreadable, and a zero run that is not a page.
    let cases = [
        ("no snapshot", None, 5, SECOND_PAGE, true),
        ("missing edits, marker", Some(3), 5, SECOND_PAGE, true),
        ("missing edits, no marker", Some(3), 5, SECOND_PAGE, false),
        ("unreadable id", Some(4), 5, FIRST_PAGE, false),
        ("short zero run", Some(4), 5, 4096..8191, true),
        ("short zero run at byte 0", Some(4), 5, 0..4095, true),
    ];
    for (case, covered, edit_id, lost, keep_marker) in cases {
        let td = first_append_with_lost_page(covered, edit_id, lost, keep_marker);
        let before = std::fs::read(td.path().join(JOURNAL_FILE)).expect("read journal");

        // Act
        let loaded = ManifestPersistence::load(td.path());
        let appended = append_edit(td.path(), &small_edit(8));

        // Assert: refused, and the journal is untouched.
        assert!(loaded.is_err(), "{case}");
        assert!(appended.is_err(), "{case}");
        let after = std::fs::read(td.path().join(JOURNAL_FILE)).expect("read journal");
        assert_eq!(after, before, "{case}");
    }
}

#[test]
fn should_refuse_a_first_record_with_a_lost_page_when_later_edits_are_durable() {
    // Arrange: a second append with its own marker proves a completed sync.
    let td = first_append_with_lost_page(Some(4), 5, SECOND_PAGE, true);
    let path = td.path().join(JOURNAL_FILE);
    let mut bytes = std::fs::read(&path).expect("read journal");
    bytes.extend(encode_test_record(6, &small_edit(8), &small_edit(8)));
    bytes.extend(fsync_marker_record_for(6));
    write_and_sync_test_journal(td.path(), &bytes);

    // Act
    let loaded = ManifestPersistence::load(td.path());

    // Assert
    assert!(loaded.is_err());
}
