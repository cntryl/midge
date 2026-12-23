use super::{
    journal_deserialize, snapshot_edit_id_with_fs, FsError, FsyncMarker, JournalEdit,
    JournalEditEnvelope, ManifestEdit, MidgeResult, ADVANCE_FLUSH_FRONTIER_RECORD_TYPE,
    BATCH_RECORD_TYPE, COMPLETE_SST_DELETE_RECORD_TYPE, DROP_COLUMN_FAMILY_AT_RECORD_TYPE,
    FSYNC_MARKER_TYPE, JOURNAL_FILE, RECLAIM_COLUMN_FAMILY_RECORD_TYPE,
};

pub(super) fn replay_journal_with_state(
    fs: &std::sync::Arc<dyn cntryl_midge_core::io::traits::Fs>,
) -> MidgeResult<JournalReplay> {
    replay_journal_with_mode(fs, JournalReplayMode::Strict, None)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum JournalReplayMode {
    /// Any corrupt record fails replay.
    Strict,
    /// Stop at the first corrupt record and keep the durable prefix.
    SalvagePrefix,
}

pub(super) fn replay_journal_with_mode(
    fs: &std::sync::Arc<dyn cntryl_midge_core::io::traits::Fs>,
    mode: JournalReplayMode,
    scope: Option<&cntryl_midge_core::common::DeadlineScope>,
) -> MidgeResult<JournalReplay> {
    check_replay_scope(scope)?;
    let Some(file) = open_journal_for_replay(fs)? else {
        return Ok(JournalReplay::empty());
    };

    replay_journal_file(&*file, &|| snapshot_edit_id_with_fs(fs), mode, scope)
}

/// `covered_edit_id` reads the edit id that a valid snapshot beside the journal
/// covers. Only a refused first record asks for it.
fn replay_journal_file(
    file: &dyn cntryl_midge_core::io::ReadFile,
    covered_edit_id: &dyn Fn() -> MidgeResult<Option<u64>>,
    mode: JournalReplayMode,
    scope: Option<&cntryl_midge_core::common::DeadlineScope>,
) -> MidgeResult<JournalReplay> {
    let file_len = file.len().map_err(FsError::into_midge)?;
    let mut state = JournalReplayState::default();

    let mut offset: u64 = 0;
    let mut tail = JournalReplayTail::Clean;
    let mut corruption = None;
    let mut progress =
        cntryl_midge_core::telemetry::recovery_progress::WorkProgress::new("manifest_journal");

    while offset < file_len {
        check_replay_scope(scope)?;
        let read = if offset == 0 {
            read_first_journal_record(file, file_len, covered_edit_id)
        } else {
            read_journal_record(file, offset, file_len, state.last_marker_offset.is_some())
        };
        let status = match read {
            Ok(status) => status,
            // A read error is not evidence of corruption: salvaging past it
            // would drop durable edits whose bytes are fine.
            Err(error) if mode == JournalReplayMode::SalvagePrefix && error.is_salvageable() => {
                corruption = Some(format!("at byte {offset}: {error}"));
                break;
            }
            Err(error) => return Err(error),
        };
        check_replay_scope(scope)?;
        match status {
            JournalRecordStatus::Record(record) => {
                offset = record.next_offset;
                let applied = validate_journal_record_crc(&record)
                    .and_then(|()| handle_journal_record(&record, &mut state));
                check_replay_scope(scope)?;
                match applied {
                    Ok(()) => {
                        progress.completed(record.next_offset - record.record_start, 1);
                    }
                    Err(error @ cntryl_midge_core::common::MidgeError::Timeout(_)) => {
                        return Err(error)
                    }
                    Err(error) if mode == JournalReplayMode::SalvagePrefix => {
                        corruption = Some(format!("at byte {}: {error}", record.record_start));
                        break;
                    }
                    Err(error) => return Err(error),
                }
            }
            JournalRecordStatus::PartialHeader { record_start } => {
                tail = JournalReplayTail::PartialEof {
                    last_valid_offset: state.last_marker_offset.unwrap_or(0),
                    record_start,
                    reason: "partial record header at EOF",
                };
                break;
            }
            JournalRecordStatus::PartialPayload { record_start } => {
                tail = JournalReplayTail::PartialEof {
                    last_valid_offset: state.last_marker_offset.unwrap_or(0),
                    record_start,
                    reason: "partial record payload or CRC at EOF",
                };
                break;
            }
        }
    }

    let durable_edit_count = state.last_marker_edit_idx.unwrap_or(0);
    if matches!(tail, JournalReplayTail::Clean) && state.edits.len() > durable_edit_count {
        tail = JournalReplayTail::PartialEof {
            last_valid_offset: state.last_marker_offset.unwrap_or(0),
            record_start: state.last_marker_offset.unwrap_or(0),
            reason: "edit record at EOF is missing its durability marker",
        };
    }

    check_replay_scope(scope)?;
    state.edits.truncate(durable_edit_count);
    let mut max_edit_id = 0;
    for edit in &state.edits {
        check_replay_scope(scope)?;
        // Semantic invalidity is not a salvageable byte-tail error. Validate
        // only durable edits, outside the prefix decoder's salvage boundary.
        edit.edit.validate_for_append()?;
        max_edit_id = max_edit_id.max(edit.edit_id);
    }
    check_replay_scope(scope)?;

    progress.finish();
    Ok(JournalReplay {
        edits: state.edits,
        max_edit_id,
        file_len,
        tail,
        corruption,
    })
}

/// Decode immutable journal bytes with the same framing and durability rules.
pub fn replay_identified_edits_from_bytes(
    bytes: &[u8],
    checkpoint: u64,
    scope: &cntryl_midge_core::common::DeadlineScope,
) -> MidgeResult<Vec<(u64, ManifestEdit)>> {
    let replay = replay_immutable_journal(bytes, scope)?;
    Ok(identified_edits_after(replay, checkpoint))
}

/// Migration cannot infer a committed boundary from an ignored FORMAT 9 tail.
pub fn replay_clean_edits_for_upgrade(
    bytes: &[u8],
    checkpoint: u64,
    scope: &cntryl_midge_core::common::DeadlineScope,
) -> MidgeResult<Vec<(u64, ManifestEdit)>> {
    let replay = replay_immutable_journal(bytes, scope)?;
    if let JournalReplayTail::PartialEof {
        last_valid_offset,
        reason,
        ..
    } = replay.tail
    {
        return Err(cntryl_midge_core::common::MidgeError::Corruption(format!(
            "FORMAT 9 upgrade requires a complete manifest journal; unverified bytes after byte {last_valid_offset}: {reason}"
        )));
    }
    Ok(identified_edits_after(replay, checkpoint))
}

fn replay_immutable_journal(
    bytes: &[u8],
    scope: &cntryl_midge_core::common::DeadlineScope,
) -> MidgeResult<JournalReplay> {
    struct SliceFile<'a>(&'a [u8]);
    impl cntryl_midge_core::io::ReadFile for SliceFile<'_> {
        fn read_at(&self, offset: u64, len: u64) -> cntryl_midge_core::io::FsResult<bytes::Bytes> {
            let start = usize::try_from(offset)
                .map_err(|_| FsError::Corruption("journal offset overflow".into()))?;
            let length = usize::try_from(len)
                .map_err(|_| FsError::Corruption("journal length overflow".into()))?;
            let end = start
                .checked_add(length)
                .ok_or_else(|| FsError::Corruption("journal extent overflow".into()))?;
            let data = self.0.get(start..end).ok_or_else(|| {
                FsError::Corruption("journal extent exceeds immutable body".into())
            })?;
            Ok(bytes::Bytes::copy_from_slice(data))
        }
        fn len(&self) -> cntryl_midge_core::io::FsResult<u64> {
            Ok(self.0.len() as u64)
        }
    }
    replay_journal_file(
        &SliceFile(bytes),
        &|| Ok(None),
        JournalReplayMode::Strict,
        Some(scope),
    )
}

fn identified_edits_after(replay: JournalReplay, checkpoint: u64) -> Vec<(u64, ManifestEdit)> {
    replay
        .edits
        .into_iter()
        .filter(|edit| edit.edit_id > checkpoint)
        .map(|edit| (edit.edit_id, edit.edit))
        .collect()
}

pub(super) fn check_replay_scope(
    scope: Option<&cntryl_midge_core::common::DeadlineScope>,
) -> MidgeResult<()> {
    scope.map_or(Ok(()), |scope| scope.check("manifest journal replay"))
}

pub(super) struct JournalReplay {
    pub(super) edits: Vec<JournalEdit>,
    pub(super) max_edit_id: u64,
    pub(super) file_len: u64,
    pub(super) tail: JournalReplayTail,
    /// First corrupt record, when replay ran in salvage mode and stopped.
    pub(super) corruption: Option<String>,
}

impl JournalReplay {
    fn empty() -> Self {
        Self {
            edits: Vec::new(),
            max_edit_id: 0,
            file_len: 0,
            tail: JournalReplayTail::Clean,
            corruption: None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum JournalReplayTail {
    Clean,
    PartialEof {
        last_valid_offset: u64,
        record_start: u64,
        reason: &'static str,
    },
}

#[derive(Default)]
struct JournalReplayState {
    edits: Vec<JournalEdit>,
    last_marker_edit_idx: Option<usize>,
    last_marker_offset: Option<u64>,
}

pub(super) struct JournalRecord {
    pub(super) record_start: u64,
    pub(super) typ: u8,
    pub(super) payload: Vec<u8>,
    pub(super) got_crc: u32,
    pub(super) next_offset: u64,
}

pub(super) enum JournalRecordStatus {
    Record(JournalRecord),
    PartialHeader { record_start: u64 },
    PartialPayload { record_start: u64 },
}

pub(super) fn open_journal_for_replay(
    fs: &std::sync::Arc<dyn cntryl_midge_core::io::traits::Fs>,
) -> MidgeResult<Option<Box<dyn cntryl_midge_core::io::traits::File + '_>>> {
    use cntryl_midge_core::io::traits::FsPath;

    match fs.open(
        &FsPath::new(JOURNAL_FILE),
        cntryl_midge_core::io::traits::OpenOptions {
            mode: cntryl_midge_core::io::traits::OpenMode::ReadOnly,
            create: false,
            create_new: false,
            truncate: false,
        },
    ) {
        Ok(file) => Ok(Some(file)),
        Err(cntryl_midge_core::io::traits::FsError::NotFound(_)) => Ok(None),
        Err(e) => Err(FsError::into_midge(e)),
    }
}

/// Read the record at byte 0, which no marker precedes.
///
/// A checkpoint empties the journal, so the first append after it starts here.
/// If that append lost a page before its sync, the record is a torn tail, but
/// only when the snapshot beside the journal proves that nothing acknowledged
/// is missing (#1355). Every other damaged first record stays corruption.
fn read_first_journal_record(
    file: &dyn cntryl_midge_core::io::ReadFile,
    file_len: u64,
    covered_edit_id: &dyn Fn() -> MidgeResult<Option<u64>>,
) -> MidgeResult<JournalRecordStatus> {
    let read = read_journal_record(file, 0, file_len, false);
    let refused = match &read {
        Ok(JournalRecordStatus::Record(record)) => validate_journal_record_crc(record).is_err(),
        Ok(_) => false,
        Err(error) => error.is_salvageable(),
    };
    if refused {
        if let Some(edit_id) = torn_first_append_edit_id(file, file_len)? {
            // An id further on would mean that edits between the snapshot and
            // this append are gone.
            let covered = covered_edit_id()?;
            if covered.is_some_and(|covered| edit_id <= covered.saturating_add(1)) {
                return Ok(JournalRecordStatus::PartialPayload { record_start: 0 });
            }
        }
    }
    read
}

/// The edit id of the single append that makes up the whole journal, if that
/// append lost a page before its sync. `None` for any other shape, and when
/// neither the marker nor the start of the edit shows the id.
fn torn_first_append_edit_id(
    file: &dyn cntryl_midge_core::io::ReadFile,
    file_len: u64,
) -> MidgeResult<Option<u64>> {
    /// Start of an edit envelope: a map of two fields, then the first name.
    const ENVELOPE_START: &[u8] = b"\x82\xa7edit_id";
    const RECORD_HEADER_LEN: usize = 5;

    let bytes = file.read_at(0, file_len).map_err(FsError::into_midge)?;
    let torn = if bytes[0] == 0 {
        is_torn_page_hole(&bytes, 0)
    } else if validate_journal_record_type(bytes[0], 0).is_ok()
        && record_frames_complete_extent(file, 0, file_len)?
    {
        let len = u32::from_le_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
        is_torn_final_record(file, 0, 5 + u64::from(len) + 4, file_len)?
    } else {
        false
    };
    if !torn {
        return Ok(None);
    }
    if let Some((_, marker)) = verified_fsync_markers(&bytes).pop() {
        return Ok(Some(marker.last_persisted_sequence));
    }
    Ok(bytes
        .get(RECORD_HEADER_LEN + crate::metadata::codec::HEADER_BYTES..)
        .and_then(|envelope| envelope.strip_prefix(ENVELOPE_START))
        .and_then(|edit_id| rmp_serde::from_slice(edit_id).ok()))
}

pub(super) fn read_journal_record(
    file: &dyn cntryl_midge_core::io::ReadFile,
    offset: u64,
    file_len: u64,
    has_durable_history: bool,
) -> MidgeResult<JournalRecordStatus> {
    let record_start = offset;
    let typ = file.read_at(offset, 1).map_err(FsError::into_midge)?[0];
    if typ == 0 {
        // An unsynced append can persist the new file size but not its bytes,
        // leaving a zero-filled end. That is a torn tail (the WAL treats it
        // the same way); zeros followed by data are still corruption.
        let rest = file
            .read_at(offset, file_len - offset)
            .map_err(FsError::into_midge)?;
        if rest.iter().all(|byte| *byte == 0) {
            return Ok(JournalRecordStatus::PartialHeader { record_start });
        }
        if has_durable_history && is_torn_page_hole(&rest, record_start) {
            return Ok(JournalRecordStatus::PartialPayload { record_start });
        }
    }
    if let Err(error) = validate_journal_record_type(typ, record_start) {
        // Torn only when all three hold, otherwise corruption:
        // 1. A verified marker precedes it: no durable history means a foreign
        //    or damaged journal, not an unsynced append.
        // 2. The bytes at `record_start` do not frame a complete record: a
        //    complete shape may be a damaged durable record, including the
        //    final fsync marker that acknowledged the last edit.
        // 3. No verified marker follows: one would make this durable history.
        // A zero type reaching here is followed by data and stays corruption.
        if typ == 0
            || !has_durable_history
            || record_frames_complete_extent(file, offset, file_len)?
        {
            return Err(error);
        }
        let rest = file
            .read_at(record_start, file_len - record_start)
            .map_err(FsError::into_midge)?;
        if contains_verified_fsync_marker(&rest) {
            return Err(error);
        }
        return Ok(JournalRecordStatus::PartialPayload { record_start });
    }
    if offset + 5 > file_len {
        return Ok(JournalRecordStatus::PartialHeader { record_start });
    }

    let len_offset = offset + 1;
    let len_bytes = file.read_at(len_offset, 4).map_err(FsError::into_midge)?;
    let len = u32::from_le_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]) as usize;
    let payload_offset = len_offset + 4;

    if payload_offset + (len as u64) + 4 > file_len {
        // A torn final append leaves only garbage after its header. If the
        // bytes this length would swallow hold a verified fsync marker, the
        // length itself is corrupt and truncating here would erase durable
        // edits (the same shape the WAL rejects after #153).
        let rest = file
            .read_at(payload_offset, file_len - payload_offset)
            .map_err(FsError::into_midge)?;
        if contains_verified_fsync_marker(&rest) {
            return Err(cntryl_midge_core::common::MidgeError::Corruption(format!(
                "manifest journal record length at byte {record_start} overruns EOF and hides a verified later record (len={len}, file_len={file_len})"
            )));
        }
        // The damaged field may be this marker's own length: the scan above
        // cannot see a marker that starts before `payload_offset`. A torn
        // marker append is a strict prefix of the record, so its inner frame
        // is incomplete or its outer CRC is missing; a fully persisted marker
        // has an intact length and never reaches this branch. A positive thus
        // needs an intact payload and outer CRC under a wrong length: damage.
        if typ == FSYNC_MARKER_TYPE && marker_frame_verifies(&rest) {
            return Err(cntryl_midge_core::common::MidgeError::Corruption(format!(
                "manifest journal fsync marker at byte {record_start} has a corrupt length that overruns EOF (len={len}, file_len={file_len})"
            )));
        }
        return Ok(JournalRecordStatus::PartialPayload { record_start });
    }

    let payload = file
        .read_at(payload_offset, len as u64)
        .map_err(FsError::into_midge)?;
    let crc_offset = payload_offset + len as u64;
    let crc_bytes = file.read_at(crc_offset, 4).map_err(FsError::into_midge)?;
    let got_crc = u32::from_be_bytes([crc_bytes[0], crc_bytes[1], crc_bytes[2], crc_bytes[3]]);
    if has_durable_history
        && crc32c::crc32c(&payload) != got_crc
        && is_torn_final_record(file, record_start, crc_offset + 4, file_len)?
    {
        return Ok(JournalRecordStatus::PartialPayload { record_start });
    }

    Ok(JournalRecordStatus::Record(JournalRecord {
        record_start,
        typ,
        payload: payload.to_vec(),
        got_crc,
        next_offset: crc_offset + 4,
    }))
}

/// Whether the header at `offset` and its length field describe a record that
/// fits entirely inside the file.
fn record_frames_complete_extent(
    file: &dyn cntryl_midge_core::io::ReadFile,
    offset: u64,
    file_len: u64,
) -> MidgeResult<bool> {
    if offset + 5 > file_len {
        return Ok(false);
    }
    let len_bytes = file.read_at(offset + 1, 4).map_err(FsError::into_midge)?;
    let len = u64::from(u32::from_le_bytes([
        len_bytes[0],
        len_bytes[1],
        len_bytes[2],
        len_bytes[3],
    ]));
    Ok(offset + 5 + len + 4 <= file_len)
}

/// Page size at which unsynced appended data reaches the device.
const WRITEBACK_PAGE_BYTES: u64 = 4096;

/// Whether `rest`, the bytes from a record boundary to EOF, are the debris of
/// one unsynced append that writeback persisted out of order.
///
/// Writeback is per page: an append that fills the tail of an already
/// allocated page and continues into a new one can persist the new page, and
/// the file size, without the old page's new tail. The old page then reads as
/// zeros up to its end, followed by the new page's data. A zero run that stops
/// inside the page is not that shape and stays corruption.
///
/// The writer appends an edit and its fsync marker, then syncs, so the
/// interrupted append may have left its own marker at EOF. That is the only
/// verified marker a torn tail can hold; any other proves later durable data
/// sits behind the zeros, which is damage.
fn is_torn_page_hole(rest: &[u8], record_start: u64) -> bool {
    let page_end = (record_start / WRITEBACK_PAGE_BYTES + 1) * WRITEBACK_PAGE_BYTES;
    let Ok(hole) = usize::try_from(page_end - record_start) else {
        return false;
    };
    if rest.len() <= hole || !rest[..hole].iter().all(|byte| *byte == 0) {
        return false;
    }
    match verified_fsync_marker_ends(&rest[hole..]).as_slice() {
        [] => true,
        [end] => hole + end == rest.len(),
        _ => false,
    }
}

/// Whether a complete record that fails its CRC is the debris of the final,
/// unsynced append (#1251).
///
/// Writeback is per page: an append that crosses a page boundary can persist
/// its first page and the file size without a later page, which then reads as
/// zeros. The record still frames a complete extent, but its payload or CRC
/// is zeros from that page boundary on. As with [`is_torn_page_hole`], only
/// the append's own marker may follow, ending the file; any other verified
/// marker proves a later sync made this record durable, so it is damage. A
/// mismatch without a zero page is damage too.
fn is_torn_final_record(
    file: &dyn cntryl_midge_core::io::ReadFile,
    record_start: u64,
    record_end: u64,
    file_len: u64,
) -> MidgeResult<bool> {
    let rest = file
        .read_at(record_start, file_len - record_start)
        .map_err(FsError::into_midge)?;
    let Some(record) = usize::try_from(record_end - record_start)
        .ok()
        .and_then(|extent| rest.get(..extent))
    else {
        return Ok(false);
    };
    if !has_unwritten_page(record, record_start) {
        return Ok(false);
    }
    Ok(
        match verified_fsync_marker_ends(&rest[record.len()..]).as_slice() {
            [] => true,
            [end] => record.len() + end == rest.len(),
            _ => false,
        },
    )
}

/// Whether some page boundary inside `record`, which starts at file offset
/// `start`, begins a zero run that reaches the next page boundary or the end
/// of the record.
fn has_unwritten_page(record: &[u8], start: u64) -> bool {
    let end = start + record.len() as u64;
    let mut boundary = (start / WRITEBACK_PAGE_BYTES + 1) * WRITEBACK_PAGE_BYTES;
    while boundary < end {
        let page_end = (boundary + WRITEBACK_PAGE_BYTES).min(end);
        let (Ok(from), Ok(to)) = (
            usize::try_from(boundary - start),
            usize::try_from(page_end - start),
        ) else {
            return false;
        };
        if record[from..to].iter().all(|byte| *byte == 0) {
            return true;
        }
        boundary += WRITEBACK_PAGE_BYTES;
    }
    false
}

/// Whether the bytes at the start of `after_header` are a complete inner
/// marker frame followed by its matching outer CRC32C, wherever the record
/// ends. The inner frame announces its own extent, so only the outer length
/// needs to be wrong; trailing bytes do not matter. The outer CRC covers the
/// payload only.
fn marker_frame_verifies(after_header: &[u8]) -> bool {
    const CRC_LEN: usize = 4;
    let Ok(Some(extent)) = crate::metadata::codec::frame_len(after_header) else {
        return false;
    };
    let Some(crc_bytes) = after_header.get(extent..extent + CRC_LEN) else {
        return false;
    };
    let payload = &after_header[..extent];
    let expected = u32::from_be_bytes([crc_bytes[0], crc_bytes[1], crc_bytes[2], crc_bytes[3]]);
    crc32c::crc32c(payload) == expected && journal_deserialize::<FsyncMarker>(payload).is_ok()
}

/// Whether `bytes` contain a complete, CRC-valid fsync marker record. Every
/// durable append ends with one, so finding one proves durable data follows.
fn contains_verified_fsync_marker(bytes: &[u8]) -> bool {
    !verified_fsync_marker_ends(bytes).is_empty()
}

/// The end offset of every complete, CRC-valid fsync marker record in `bytes`.
fn verified_fsync_marker_ends(bytes: &[u8]) -> Vec<usize> {
    verified_fsync_markers(bytes)
        .into_iter()
        .map(|(end, _)| end)
        .collect()
}

/// Every complete, CRC-valid fsync marker record in `bytes`, with its end
/// offset.
fn verified_fsync_markers(bytes: &[u8]) -> Vec<(usize, FsyncMarker)> {
    const HEADER_LEN: usize = 5;
    const CRC_LEN: usize = 4;
    let mut markers = Vec::new();
    let mut start = 0;
    while let Some(found) = bytes[start..]
        .iter()
        .position(|byte| *byte == FSYNC_MARKER_TYPE)
    {
        let record_start = start + found;
        start = record_start + 1;
        let Some(len_bytes) = bytes.get(record_start + 1..record_start + HEADER_LEN) else {
            break;
        };
        let len =
            u32::from_le_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]) as usize;
        let payload_start = record_start + HEADER_LEN;
        let Some(crc_start) = payload_start.checked_add(len) else {
            continue;
        };
        let Some(crc_bytes) = crc_start
            .checked_add(CRC_LEN)
            .and_then(|crc_end| bytes.get(crc_start..crc_end))
        else {
            continue;
        };
        let payload = &bytes[payload_start..crc_start];
        let expected = u32::from_be_bytes([crc_bytes[0], crc_bytes[1], crc_bytes[2], crc_bytes[3]]);
        if crc32c::crc32c(payload) != expected {
            continue;
        }
        if let Ok(marker) = journal_deserialize::<FsyncMarker>(payload) {
            markers.push((crc_start + CRC_LEN, marker));
        }
    }
    markers
}

fn validate_journal_record_type(record_type: u8, record_start: u64) -> MidgeResult<()> {
    if matches!(record_type, 1 | 2 | 3 | 6 | 8 | 9 | 10 | 11 | 12 | 13 | 14) {
        return Ok(());
    }

    Err(cntryl_midge_core::common::MidgeError::Corruption(format!(
        "manifest journal has unknown record type {record_type} at byte {record_start}"
    )))
}

fn validate_journal_record_crc(record: &JournalRecord) -> MidgeResult<()> {
    let calc = crc32c::crc32c(&record.payload);
    if calc == record.got_crc {
        return Ok(());
    }

    Err(cntryl_midge_core::common::MidgeError::Corruption(format!(
        "manifest journal CRC mismatch at byte {}",
        record.record_start
    )))
}

fn handle_journal_record(
    record: &JournalRecord,
    state: &mut JournalReplayState,
) -> MidgeResult<()> {
    let typ = record.typ;
    if typ == FSYNC_MARKER_TYPE {
        return handle_fsync_marker_record(record, state);
    }
    if typ == BATCH_RECORD_TYPE {
        return handle_batch_record(record, state);
    }
    handle_manifest_edit_record(record, state)
}

fn handle_fsync_marker_record(
    record: &JournalRecord,
    state: &mut JournalReplayState,
) -> MidgeResult<()> {
    let marker = journal_deserialize::<FsyncMarker>(&record.payload).map_err(|error| {
        cntryl_midge_core::common::MidgeError::Corruption(format!(
            "manifest journal fsync marker at byte {} is invalid: {error}",
            record.record_start
        ))
    })?;
    tracing::info!(
        last_seq = marker.last_persisted_sequence,
        ts = marker.ts_millis,
        "journal fsync marker encountered"
    );
    state.last_marker_edit_idx = Some(state.edits.len());
    state.last_marker_offset = Some(record.next_offset);
    Ok(())
}

fn handle_batch_record(record: &JournalRecord, state: &mut JournalReplayState) -> MidgeResult<()> {
    let envelope = decode_edit_envelope(record)?;
    if !matches!(envelope.edit, ManifestEdit::Batch(_)) {
        return Err(journal_record_type_mismatch(record, &envelope.edit));
    }
    state.edits.push(JournalEdit {
        edit_id: envelope.edit_id,
        edit: envelope.edit,
    });
    Ok(())
}

fn handle_manifest_edit_record(
    record: &JournalRecord,
    state: &mut JournalReplayState,
) -> MidgeResult<()> {
    let is_single_edit_record = matches!(record.typ, 1 | 2 | 3 | 6 | 14)
        || matches!(
            record.typ,
            DROP_COLUMN_FAMILY_AT_RECORD_TYPE
                | RECLAIM_COLUMN_FAMILY_RECORD_TYPE
                | ADVANCE_FLUSH_FRONTIER_RECORD_TYPE
                | COMPLETE_SST_DELETE_RECORD_TYPE
        );
    if !is_single_edit_record {
        return Err(cntryl_midge_core::common::MidgeError::Corruption(format!(
            "manifest journal has unknown record type {} at byte {}",
            record.typ, record.record_start
        )));
    }

    let envelope = decode_edit_envelope(record)?;
    if envelope.edit.record_type() != record.typ {
        return Err(journal_record_type_mismatch(record, &envelope.edit));
    }
    state.edits.push(JournalEdit {
        edit_id: envelope.edit_id,
        edit: envelope.edit,
    });
    Ok(())
}

/// Decode an edit record's payload, which must carry the edit envelope.
fn decode_edit_envelope(record: &JournalRecord) -> MidgeResult<JournalEditEnvelope> {
    journal_deserialize::<JournalEditEnvelope>(&record.payload).map_err(|error| {
        cntryl_midge_core::common::MidgeError::Corruption(format!(
            "manifest journal record at byte {} is not an edit envelope: {error}",
            record.record_start
        ))
    })
}

fn journal_record_type_mismatch(
    record: &JournalRecord,
    edit: &ManifestEdit,
) -> cntryl_midge_core::common::MidgeError {
    cntryl_midge_core::common::MidgeError::Corruption(format!(
        "manifest journal record type {} at byte {} does not match payload type {}",
        record.typ,
        record.record_start,
        edit.record_type()
    ))
}
