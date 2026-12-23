//! The segment ledger adapter: genesis, rotation files, epoch start,
//! retirement, salvage and rebase.
//!
//! Crash cases run on a simulated device: after every power-loss outcome the
//! WAL must reopen, and every member the ledger names must still hold the
//! bytes it held when it became history.

use super::{SalvageCut, SetAside, WalHistory, WalHistoryFence};
use cntryl_midge_core::common::MidgeError;
use cntryl_midge_core::io::{Durability, Fs, FsPath, OpenMode, OpenOptions, ReadFs};
use cntryl_midge_core::simulation::crash_fs::{
    CrashDevice, Fault, FaultEffect, FaultError, FaultOp,
};
use cntryl_midge_durability::lease::LeaderStore;
use cntryl_midge_durability::wal::format::{ChainLink, SegmentHeader, HEADER_LEN};
use cntryl_midge_durability::wal::ledger::SegmentId;
use std::collections::BTreeMap;
use std::sync::Arc;

mod fenced_ledger;

#[cfg(feature = "internal-testing")]
mod same_epoch_reservation;

const POWER_LOSS_SEEDS: u64 = 64;

fn wal(device: &CrashDevice) -> Arc<dyn Fs> {
    cntryl_midge_core::io::subdirectory(
        Arc::new(device.fs()),
        cntryl_midge_durability::wal::WAL_DIR,
    )
}

/// [`wal`] as the read-only view [`WalHistory::read`] takes.
fn wal_view(device: &CrashDevice) -> Arc<dyn ReadFs> {
    wal(device)
}

fn name(id: SegmentId) -> String {
    cntryl_midge_durability::wal::segment_file_name(id)
}

fn key(id: SegmentId) -> String {
    format!("{}/{}", cntryl_midge_durability::wal::WAL_DIR, name(id))
}

/// Open the WAL at segment 1 under epoch 0, starting it if needed.
fn open(device: &CrashDevice) -> WalHistory {
    WalHistory::open(wal(device), 1, 0).expect("open the WAL history")
}

#[test]
fn should_fence_stale_history_before_successor_wal_effects() {
    // Arrange
    let wal: Arc<dyn Fs> = Arc::new(cntryl_midge_core::io::MockFs::new());
    let leader = Arc::new(
        cntryl_midge_durability::lease::fs_leader_store::FsLeaderStore::new(
            Arc::clone(&wal),
            cntryl_midge_durability::lease::LeaseClock::default(),
        ),
    );
    let predecessor = leader.acquire_leadership("predecessor").unwrap();
    let fence = WalHistoryFence::new(
        leader.clone(),
        "predecessor".into(),
        predecessor.epoch,
        std::time::Duration::from_secs(1),
    );
    let mut history =
        WalHistory::open_with_fence(Arc::clone(&wal), 1, predecessor.epoch, &fence).unwrap();
    let ledger_path = FsPath::new(cntryl_midge_durability::wal::ledger_store::LEDGER_FILE);
    let before = cntryl_midge_core::io::read_all(wal.as_ref(), &ledger_path).unwrap();
    leader.acquire_leadership("successor").unwrap();

    // Act
    let result = history.start_epoch(predecessor.epoch + 1, 1);

    // Assert: neither the ledger nor the segment directory is touched.
    assert!(matches!(result, Err(MidgeError::Fenced(_))), "{result:?}");
    assert_eq!(
        cntryl_midge_core::io::read_all(wal.as_ref(), &ledger_path).unwrap(),
        before
    );
    assert_eq!(history.ledger().members().collect::<Vec<_>>(), vec![1]);
}

/// The frame of a put at `seq`, the sequence segment `id` uses.
fn put_frame(id: SegmentId, seq: u64) -> Vec<u8> {
    let record = cntryl_midge_durability::wal::WalRecord::new(
        cntryl_midge_durability::wal::WalOpKind::Put,
        bytes::Bytes::from(format!("segment-{id}")),
        Some(bytes::Bytes::from_static(b"value")),
        seq,
    );
    let payload = cntryl_midge_durability::wal::encoding::encode(&record).expect("encode record");
    let mut frame = Vec::new();
    cntryl_midge_durability::wal::frame::append_frame(&mut frame, &payload).expect("frame record");
    frame
}

/// Durably append the frames of `seqs` to segment `id`, as a synced writer
/// would.
fn write_records(wal: &dyn Fs, id: SegmentId, seqs: impl IntoIterator<Item = u64>) {
    let mut file = wal
        .open(
            &FsPath::new(name(id)),
            OpenOptions {
                mode: OpenMode::ReadWrite,
                create: false,
                create_new: false,
                truncate: false,
            },
        )
        .expect("open segment");
    for seq in seqs {
        let offset = file.len().expect("segment length");
        file.write_at(offset, bytes::Bytes::from(put_frame(id, seq)))
            .expect("write segment");
    }
    file.sync(Durability::Durable).expect("sync segment");
}

/// Rotate `history` from its open segment to the next, as the WAL actor does.
fn rotate(history: &mut WalHistory) -> SegmentId {
    super::fixture::rotate(history).expect("rotate")
}

/// A WAL whose segments 1..=4 each hold two records, `10 * id + 1` and
/// `10 * id + 2`, with 1..=3 sealed and 4 open.
fn four_segments(device: &CrashDevice) -> WalHistory {
    let mut history = open(device);
    write_records(wal(device).as_ref(), 1, [11, 12]);
    for id in 2..=4 {
        assert_eq!(rotate(&mut history), id);
        write_records(wal(device).as_ref(), id, [10 * id + 1, 10 * id + 2]);
    }
    history
}

fn members(history: &WalHistory) -> Vec<SegmentId> {
    history.ledger().members().collect()
}

/// The bytes each of `ids` holds now.
fn segment_bytes(
    device: &CrashDevice,
    ids: impl IntoIterator<Item = SegmentId>,
) -> BTreeMap<SegmentId, Vec<u8>> {
    let files = device.files();
    ids.into_iter()
        .map(|id| (id, files[&key(id)].clone()))
        .collect()
}

/// Reopen after a crash; every member must still have its file, and those
/// in `expected` their bytes.
fn reopen_with_intact_members(
    device: &CrashDevice,
    expected: &BTreeMap<SegmentId, Vec<u8>>,
) -> WalHistory {
    let history = open(device);
    let files = device.files();
    for id in history.ledger().members() {
        let held = files
            .get(&key(id))
            .unwrap_or_else(|| panic!("member {id} lost its file"));
        if let Some(bytes) = expected.get(&id) {
            assert_eq!(held, bytes, "member {id} lost bytes it held as history");
        }
    }
    history
}

fn has_salvage_copy(files: &BTreeMap<String, Vec<u8>>, id: SegmentId, bytes: &[u8]) -> bool {
    files.iter().any(|(path, held)| {
        path.contains("/salvaged-") && path.ends_with(&name(id)) && held.as_slice() == bytes
    })
}

fn header_of(device: &CrashDevice, id: SegmentId) -> SegmentHeader {
    SegmentHeader::decode(&device.files()[&key(id)]).expect("segment header")
}

/// Replay every member strictly and return the sequences applied.
fn replayed_sequences(device: &CrashDevice, history: &WalHistory) -> Vec<u64> {
    replay_strictly(device, history).expect("strict replay")
}

/// Replay every member strictly, as a strict open does.
fn replay_strictly(device: &CrashDevice, history: &WalHistory) -> Result<Vec<u64>, MidgeError> {
    let storage = wal(device);
    let segments = cntryl_midge_durability::wal::recovery::ReplaySegments::from_ledger(
        history.ledger(),
        |id| FsPath::new(cntryl_midge_durability::wal::segment_file_name(id)),
    );
    let mut memtables = std::collections::HashMap::new();
    cntryl_midge_durability::wal::recovery::streaming::replay_wal_with_options(
        storage.as_ref(),
        &segments,
        &mut memtables,
        cntryl_midge_durability::wal::recovery::ReplayPolicy::Strict,
        cntryl_midge_durability::wal::recovery::streaming::StreamingReplayLimits::local(),
        cntryl_midge_durability::wal::recovery::streaming::ReplayOptions::new(
            cntryl_midge_durability::wal::replay::ReplaySelection::All,
        ),
        &mut |_, _| Ok(()),
    )?;
    let mut sequences: Vec<u64> = memtables
        .values()
        .flat_map(|table| table.iter_all())
        .map(|(_, _, sequence)| sequence)
        .collect();
    sequences.sort_unstable();
    Ok(sequences)
}

#[test]
fn should_create_first_segment_with_ledger_when_opening_new_wal() {
    // Arrange
    let device = CrashDevice::new();

    // Act
    let history = WalHistory::open(wal(&device), 7, 3).expect("genesis");

    // Assert
    assert_eq!(members(&history), vec![7]);
    assert_eq!(history.ledger().next_segment_id(), 8);
    let header = header_of(&device, 7);
    assert_eq!((header.id, header.epoch, header.first_seq), (7, 3, 1));
    assert_eq!(header.prev, ChainLink::GENESIS);
    assert_eq!(device.files()[&key(7)].len(), HEADER_LEN);
}

#[test]
fn should_refuse_genesis_when_segment_files_exist_without_ledger() {
    // Arrange: history this ledger never recorded.
    let device = CrashDevice::new();
    let stray = wal(&device);
    stray.create_dir_all(&FsPath::new("")).expect("WAL dir");
    let (bytes, _) = cntryl_midge_durability::wal::format::segment::SegmentBuilder::new(
        3,
        0,
        ChainLink::GENESIS,
    )
    .bytes(&put_frame(3, 1))
    .seal();
    stray
        .open(
            &FsPath::new(name(3)),
            OpenOptions {
                mode: OpenMode::ReadWrite,
                create: true,
                create_new: true,
                truncate: false,
            },
        )
        .and_then(|mut file| file.write_at(0, bytes::Bytes::from(bytes)))
        .expect("write stray segment");

    // Act
    let result = WalHistory::open(wal(&device), 1, 0);

    // Assert
    assert!(matches!(result, Err(MidgeError::RecoveryFailed(_))));
}

#[test]
fn should_adopt_header_only_segment_when_genesis_crashed_before_ledger() {
    // Arrange: genesis wrote segment 1's header, then the process crashed
    // before LEDGER existed.
    let device = CrashDevice::new();
    let stray = wal(&device);
    stray.create_dir_all(&FsPath::new("")).expect("WAL dir");
    let header = SegmentHeader {
        id: 1,
        epoch: 0,
        holder: [5; 16],
        first_seq: 1,
        prev: ChainLink::GENESIS,
    };
    stray
        .open(
            &FsPath::new(name(1)),
            OpenOptions {
                mode: OpenMode::ReadWrite,
                create: true,
                create_new: true,
                truncate: false,
            },
        )
        .and_then(|mut file| file.write_at(0, bytes::Bytes::copy_from_slice(&header.encode())))
        .expect("write header-only segment");
    device.process_crash();

    // Act
    let read = WalHistory::read(&wal_view(&device));
    let history = WalHistory::open(wal(&device), 1, 2);

    // Assert: a header holds no record, so a new history starts over it.
    assert!(matches!(read, Ok(None)), "{read:?}");
    let history = history.expect("genesis over the header-only segment");
    assert_eq!(members(&history), vec![1]);
    assert_eq!(header_of(&device, 1).epoch, 2);
}

#[test]
fn should_sweep_unrecorded_next_segment_when_rotation_crashed_before_recording_it() {
    // Arrange: a rotation created segment 2, then the process crashed before
    // the ledger recorded it.
    let device = CrashDevice::new();
    let mut history = open(&device);
    write_records(wal(&device).as_ref(), 1, [1]);
    let facts = super::fixture::lenient_seal(&history).expect("seal facts");
    let _unrecorded = history
        .prepare_rotation(facts, 2)
        .expect("create next segment");
    assert!(device.files().contains_key(&key(2)));
    device.process_crash();

    // Act
    let mut reopened = reopen_with_intact_members(&device, &BTreeMap::new());

    // Assert: segment 1 is still open and the orphan is gone; the next
    // rotation creates segment 2 again.
    assert_eq!(members(&reopened), vec![1]);
    assert!(!device.files().contains_key(&key(2)));
    assert_eq!(rotate(&mut reopened), 2);
}

#[test]
fn should_refuse_creating_segment_over_unrecorded_records() {
    // Arrange: segment 2 holds records no ledger edit accounts for.
    let device = CrashDevice::new();
    let mut history = open(&device);
    let facts = super::fixture::lenient_seal(&history).expect("seal facts");
    let _unrecorded = history
        .prepare_rotation(facts.clone(), 1)
        .expect("create next segment");
    write_records(wal(&device).as_ref(), 2, [5]);

    // Act
    let created = history.prepare_rotation(facts, 1);
    let swept = history.sweep_orphans();

    // Assert
    assert!(matches!(created, Err(MidgeError::Corruption(_))));
    assert!(matches!(swept, Err(MidgeError::Corruption(_))));
}

#[test]
fn should_link_each_segment_to_the_footer_before_it_when_rotating() {
    // Arrange
    let device = CrashDevice::new();

    // Act
    let history = four_segments(&device);

    // Assert
    for id in 2..=4 {
        let sealed = history
            .ledger()
            .expected(id - 1)
            .and_then(|member| member.sealed.clone())
            .expect("the member before is sealed");
        let header = header_of(&device, id);
        assert_eq!(header.prev, sealed.link, "segment {id}");
        assert_eq!(header.first_seq, sealed.link.last_seq + 1, "segment {id}");
        assert_eq!(
            cntryl_midge_durability::wal::format::segment::footer_link(
                &device.files()[&key(id - 1)]
            )
            .expect("footer"),
            Some(sealed.link)
        );
    }
    assert_eq!(
        replayed_sequences(&device, &history),
        vec![11, 12, 21, 22, 31, 32, 41, 42]
    );
}

#[test]
fn should_queue_physical_cleanup_only_after_durable_retirement() {
    // Arrange
    let device = CrashDevice::new();
    let mut history = four_segments(&device);
    let kept = segment_bytes(&device, 3..=4);
    let before = segment_bytes(&device, 1..=2);

    // Act
    let retired = history.retire_below(3).expect("retire");

    // Assert: advancing authority performs no physical unlink.
    assert_eq!(members(&history), vec![3, 4]);
    assert_eq!(
        retired.pending,
        before
            .iter()
            .map(|(&id, bytes)| (id, bytes.len() as u64))
            .collect::<Vec<_>>()
    );
    assert_eq!(segment_bytes(&device, 1..=2), before);
    device.process_crash();
    let reopened = reopen_with_intact_members(&device, &kept);
    assert_eq!(members(&reopened), vec![3, 4]);
    assert!(!device.files().contains_key(&key(1)));
}

#[test]
fn should_reopen_prefix_of_history_when_power_is_lost_after_retirement() {
    for seed in 0..POWER_LOSS_SEEDS {
        // Arrange
        let device = CrashDevice::new();
        let mut history = four_segments(&device);
        let bytes = segment_bytes(&device, 1..=4);
        history.retire_below(3).expect("retire");

        // Act
        device.power_loss(seed);
        let reopened = reopen_with_intact_members(&device, &bytes);

        // Assert: either the retirement is durable or nothing changed.
        let members = members(&reopened);
        assert!(
            members == vec![3, 4] || members == vec![1, 2, 3, 4],
            "seed {seed}: members {members:?}"
        );
    }
}

#[test]
fn should_reopen_prefix_of_history_when_power_is_lost_after_rotation() {
    for seed in 0..POWER_LOSS_SEEDS {
        // Arrange
        let device = CrashDevice::new();
        let mut history = four_segments(&device);
        let sealed = segment_bytes(&device, 1..=3);
        let next = rotate(&mut history);

        // Act
        device.power_loss(seed);
        let reopened = reopen_with_intact_members(&device, &sealed);

        // Assert: the rotation is durable or absent, never half applied.
        let members = members(&reopened);
        assert!(
            members == vec![1, 2, 3, 4, next] || members == vec![1, 2, 3, 4],
            "seed {seed}: members {members:?}"
        );
    }
}

#[test]
fn should_reopen_with_sealed_segment_when_power_is_lost_after_footer_before_rotate() {
    for seed in 0..POWER_LOSS_SEEDS {
        // Arrange: segment 4 got its footer, synced, and the process lost
        // power before the ledger recorded the rotation.
        let device = CrashDevice::new();
        let mut history = four_segments(&device);
        let facts = super::fixture::seal_open_for_test(&mut history).expect("footer");
        device.power_loss(seed);

        // Act
        let mut reopened = open(&device);
        let sealed = reopened.start_epoch(1, 100).expect("start the next epoch");

        // Assert: the footer counts as the seal; nothing is lost.
        assert_eq!(
            sealed.map(|sealed| sealed.facts),
            Some(facts.clone()),
            "seed {seed}"
        );
        assert_eq!(members(&reopened), vec![1, 2, 3, 4, 5], "seed {seed}");
        assert_eq!(
            replayed_sequences(&device, &reopened),
            vec![11, 12, 21, 22, 31, 32, 41, 42],
            "seed {seed}"
        );
    }
}

#[test]
fn should_record_footered_open_member_sealed_when_rotation_crashed_before_ledger() {
    // Arrange: the open segment ends in a footer the ledger never recorded.
    let device = CrashDevice::new();
    let mut history = four_segments(&device);
    let facts = super::fixture::seal_open_for_test(&mut history).expect("footer");
    let before = segment_bytes(&device, [4]);
    device.process_crash();
    let mut reopened = open(&device);

    // Act
    let sealed = reopened.start_epoch(0, 100).expect("start the epoch");

    // Assert: the footer is the seal, its bytes untouched.
    assert_eq!(sealed.map(|sealed| sealed.facts), Some(facts.clone()));
    assert_eq!(segment_bytes(&device, [4]), before);
    let member = reopened.ledger().expected(4).expect("member 4").clone();
    assert_eq!(member.sealed, Some(facts));
    assert_eq!(reopened.ledger().open_segment(), 5);
}

#[test]
fn should_seal_recovered_tail_durably_when_starting_an_epoch() {
    for seed in 0..POWER_LOSS_SEEDS {
        // Arrange: segment 4's last record was written but never synced.
        let device = CrashDevice::new();
        let mut history = four_segments(&device);
        let wal = wal(&device);
        let mut file = wal
            .open(
                &FsPath::new(name(4)),
                OpenOptions {
                    mode: OpenMode::ReadWrite,
                    create: false,
                    create_new: false,
                    truncate: false,
                },
            )
            .expect("open segment 4");
        let offset = file.len().expect("length");
        file.write_at(offset, bytes::Bytes::from(put_frame(4, 43)))
            .expect("buffered write");
        drop(file);

        // Act: the next epoch starts, then power is lost.
        history.start_epoch(1, 100).expect("start the epoch");
        device.power_loss(seed);
        let reopened = open(&device);

        // Assert: the tail the epoch sealed survived.
        assert_eq!(
            replayed_sequences(&device, &reopened),
            vec![11, 12, 21, 22, 31, 32, 41, 42, 43],
            "seed {seed}"
        );
    }
}

/// `len` bytes WAL compression cannot shrink.
fn incompressible(len: usize) -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect()
}

#[test]
fn should_keep_recovered_tail_when_power_is_lost_after_its_footer_append() {
    for seed in 0..POWER_LOSS_SEEDS {
        // Arrange: segment 4 ends in a record that spans pages and was never
        // synced; the epoch start appends the footer, then power is lost
        // before anything more reaches the device.
        let device = CrashDevice::new();
        let mut history = four_segments(&device);
        let wal = wal(&device);
        let record = cntryl_midge_durability::wal::WalRecord::new(
            cntryl_midge_durability::wal::WalOpKind::Put,
            bytes::Bytes::from_static(b"segment-4-large"),
            Some(bytes::Bytes::from(incompressible(3 * 4096))),
            43,
        );
        let payload =
            cntryl_midge_durability::wal::encoding::encode(&record).expect("encode record");
        let mut frame = Vec::new();
        cntryl_midge_durability::wal::frame::append_frame(&mut frame, &payload)
            .expect("frame record");
        let mut file = wal
            .open(
                &FsPath::new(name(4)),
                OpenOptions {
                    mode: OpenMode::ReadWrite,
                    create: false,
                    create_new: false,
                    truncate: false,
                },
            )
            .expect("open segment 4");
        let offset = file.len().expect("length");
        file.write_at(offset, bytes::Bytes::from(frame))
            .expect("buffered write");
        drop(file);
        let footer_write = device.inject(Fault {
            op: FaultOp::Write,
            path: key(4),
            nth: 1,
            effect: FaultEffect::After,
            error: FaultError::Io,
        });

        // Act
        let interrupted = history.start_epoch(1, 100);
        device.disarm_faults();
        device.power_loss(seed);
        let reopened = open(&device);

        // Assert: whatever the device kept, the segment replays strictly,
        // and the record the epoch start read is never lost behind a kept
        // footer.
        assert!(interrupted.is_err(), "seed {seed}");
        assert!(device.fired(footer_write), "seed {seed}");
        let sequences = replayed_sequences(&device, &reopened);
        assert!(
            sequences.starts_with(&[11, 12, 21, 22, 31, 32, 41, 42]),
            "seed {seed}: {sequences:?}"
        );
    }
}

#[test]
fn should_not_seal_empty_open_segment_when_reopening() {
    // Arrange: the open segment holds no record, written by epoch 0.
    let device = CrashDevice::new();
    let mut history = four_segments(&device);
    rotate(&mut history);
    let replaced = history.ledger().open_member().open;

    // Act
    let kept = history.start_epoch(0, 100).expect("same epoch");
    let reopened = history.start_epoch(1, 200).expect("new epoch");

    // Assert: the same epoch keeps it; a new one replaces it, unsealed.
    assert_eq!((kept, reopened), (None, None));
    assert_eq!(members(&history), vec![1, 2, 3, 4, 6]);
    let open = history.ledger().open_member().open;
    assert_eq!(open.prev, replaced.prev);
    assert_eq!((open.epoch, open.first_seq), (1, 200));
    assert!(history.ledger().expected(5).is_none());
    assert!(!device.files().contains_key(&key(5)));
}

#[test]
fn should_copy_dropped_members_aside_when_salvage_sets_history_aside() {
    // Arrange
    let device = CrashDevice::new();
    let mut history = four_segments(&device);
    let dropped = segment_bytes(&device, 3..=4);

    // Act
    history
        .set_aside(SetAside::From(3), 9)
        .expect("set aside from 3");

    // Assert: 3 and 4 left history, their bytes are kept aside, and history
    // continues in a new segment at the requested floor, linked to 2.
    assert_eq!(members(&history), vec![1, 2, 9]);
    let files = device.files();
    for (id, bytes) in dropped {
        assert!(has_salvage_copy(&files, id, &bytes), "no copy of {id}");
        assert!(!files.contains_key(&key(id)));
    }
    let two = history
        .ledger()
        .expected(2)
        .and_then(|member| member.sealed.clone())
        .expect("2 is sealed");
    assert_eq!(header_of(&device, 9).prev, two.link);
}

#[test]
fn should_link_new_open_to_cut_segment_after_salvage() {
    // Arrange: replay applied only the first record of segment 2.
    let device = CrashDevice::new();
    let mut history = four_segments(&device);
    let original = segment_bytes(&device, [2])[&2].clone();
    let valid_bytes = (HEADER_LEN + put_frame(2, 21).len()) as u64;

    // Act
    history
        .set_aside(
            SetAside::After(SalvageCut {
                segment: 2,
                valid_bytes,
            }),
            0,
        )
        .expect("set aside after segment 2");

    // Assert: segment 2 is resealed over its prefix, and the new open
    // segment links that seal; a strict replay accepts the chain.
    assert_eq!(members(&history), vec![1, 2, 5]);
    let cut = history
        .ledger()
        .expected(2)
        .and_then(|member| member.sealed.clone())
        .expect("2 is sealed again");
    assert_eq!(cut.record_count, 1);
    assert_eq!(cut.data_len, valid_bytes);
    assert_eq!(header_of(&device, 5).prev, cut.link);
    let files = device.files();
    let prefix = usize::try_from(valid_bytes).expect("small");
    assert_eq!(&files[&key(2)][..prefix], &original[..prefix]);
    assert!(has_salvage_copy(&files, 2, &original));
    assert_eq!(replayed_sequences(&device, &history), vec![11, 12, 21]);
}

#[test]
fn should_reopen_without_losing_kept_history_when_power_is_lost_during_salvage() {
    for seed in 0..POWER_LOSS_SEEDS {
        // Arrange
        let device = CrashDevice::new();
        let mut history = four_segments(&device);
        let bytes = segment_bytes(&device, 1..=4);
        let valid_bytes = (HEADER_LEN + put_frame(2, 21).len()) as u64;
        history
            .set_aside(
                SetAside::After(SalvageCut {
                    segment: 2,
                    valid_bytes,
                }),
                0,
            )
            .expect("set aside after segment 2");

        // Act
        device.power_loss(seed);
        let reopened = open(&device);

        // Assert: the set-aside is durable or absent, and no byte salvage
        // dropped is lost: each segment is still in place or kept aside.
        let members = members(&reopened);
        let files = device.files();
        assert!(
            members == vec![1, 2, 5] || members == vec![1, 2, 3, 4],
            "seed {seed}: members {members:?}"
        );
        assert_eq!(files[&key(1)], bytes[&1], "seed {seed}");
        for (id, held) in bytes.iter().filter(|(id, _)| **id >= 2) {
            let in_place = files.get(&key(*id)) == Some(held);
            assert!(
                in_place || has_salvage_copy(&files, *id, held),
                "seed {seed}: segment {id} lost"
            );
        }
        if members == vec![1, 2, 5] {
            assert!(has_salvage_copy(&files, 2, &bytes[&2]), "seed {seed}");
        }
    }
}

#[test]
fn should_set_aside_again_when_power_was_lost_after_members_moved() {
    // Arrange: the dropped members moved aside, but the ledger never
    // recorded the set-aside, so it still names them.
    let device = CrashDevice::new();
    let mut history = four_segments(&device);
    let dropped = segment_bytes(&device, 3..=4);
    let fault = device.inject(Fault {
        op: FaultOp::Write,
        path: format!(
            "{}/{}",
            cntryl_midge_durability::wal::WAL_DIR,
            cntryl_midge_durability::wal::ledger_store::LEDGER_FILE
        ),
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });
    let interrupted = history.set_aside(SetAside::From(3), 0);
    device.process_crash();
    device.disarm_faults();
    let mut reopened = open(&device);

    // Act: the next salvage stops at the first missing member.
    reopened
        .set_aside(SetAside::From(3), 0)
        .expect("set aside again");

    // Assert
    assert!(device.fired(fault));
    assert!(interrupted.is_err());
    assert_eq!(members(&reopened), vec![1, 2, 5]);
    let files = device.files();
    for (id, bytes) in dropped {
        assert!(has_salvage_copy(&files, id, &bytes), "segment {id} lost");
    }
}

#[test]
fn should_retire_after_healing_when_an_earlier_ledger_write_failed() {
    // Arrange: the ledger's next append fails, as on a full disk.
    let device = CrashDevice::new();
    let mut history = four_segments(&device);
    let first = segment_bytes(&device, [1])[&1].len() as u64;
    let fault = device.inject(Fault {
        op: FaultOp::Write,
        path: format!(
            "{}/{}",
            cntryl_midge_durability::wal::WAL_DIR,
            cntryl_midge_durability::wal::ledger_store::LEDGER_FILE
        ),
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });
    let failed = history.retire_below(3);
    let kept = device.files();

    // Act
    let retried = history.retire_below(2);

    // Assert: the failed retirement removed nothing, and the next one heals
    // the ledger and goes ahead.
    assert!(device.fired(fault));
    assert!(failed.is_err());
    for id in 1..=4 {
        assert!(kept.contains_key(&key(id)), "segment {id} removed");
    }
    assert_eq!(
        retried.expect("retire after healing").pending,
        vec![(1, first)]
    );
    assert_eq!(members(&history), vec![2, 3, 4]);
}

#[test]
fn should_not_record_set_aside_when_the_cut_fails() {
    // Arrange: cutting segment 2 back to its replayed prefix fails.
    let device = CrashDevice::new();
    let mut history = four_segments(&device);
    let fault = device.inject(Fault {
        op: FaultOp::Write,
        path: key(2),
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let result = history.set_aside(
        SetAside::After(SalvageCut {
            segment: 2,
            valid_bytes: (HEADER_LEN + put_frame(2, 21).len()) as u64,
        }),
        0,
    );

    // Assert: the ledger never records a set-aside whose cut segment still
    // holds the bytes past its replayed prefix, which strict replay rejects.
    assert!(device.fired(fault));
    assert!(result.is_err());
    assert_eq!(members(&history), vec![1, 2, 3, 4]);
}

#[test]
fn should_link_catalog_head_when_rebasing() {
    // Arrange: another writer published through segment 7.
    let device = CrashDevice::new();
    let mut history = four_segments(&device);
    let kept = segment_bytes(&device, 1..=4);
    let head = ChainLink {
        id: 7,
        last_seq: 700,
        digest: [7; 16],
    };

    // Act
    history.rebase(head, 8).expect("rebase");

    // Assert
    assert_eq!(members(&history), vec![8]);
    assert_eq!(history.ledger().anchor(), head);
    let header = header_of(&device, 8);
    assert_eq!((header.prev, header.first_seq), (head, 701));
    let files = device.files();
    for (id, bytes) in kept {
        assert!(has_salvage_copy(&files, id, &bytes), "segment {id} lost");
        assert!(!files.contains_key(&key(id)));
    }
}

/// Salvage the local WAL as recovery does: replay what verifies, then settle
/// the ledger and files on it. Returns the sequences replay applied.
fn salvage_local(device: &CrashDevice, history: &mut WalHistory) -> Result<Vec<u64>, MidgeError> {
    let storage = wal(device);
    let segments = cntryl_midge_durability::wal::recovery::ReplaySegments::from_ledger(
        history.ledger(),
        |id| FsPath::new(name(id)),
    );
    let mut memtables = std::collections::HashMap::new();
    let stats = cntryl_midge_durability::wal::recovery::replay_wal_with_frontiers_within(
        storage.as_ref(),
        &segments,
        &mut memtables,
        cntryl_midge_durability::wal::recovery::ReplayPolicy::SalvageValidPrefix,
        &cntryl_midge_durability::metadata::frontiers::FlushFrontiers::default(),
        None,
    )?;
    crate::runtime::state::RuntimeState::settle_local_wal_outcome(
        storage.as_ref(),
        history,
        None,
        &stats,
    )?;
    let mut sequences: Vec<u64> = memtables
        .values()
        .flat_map(|table| table.iter_all())
        .map(|(_, _, sequence)| sequence)
        .collect();
    sequences.sort_unstable();
    Ok(sequences)
}

/// Append `11..=20` to segment 1 as strict commits do, raising the persisted
/// sync floor to the file's end.
fn write_synced_segment(device: &CrashDevice, history: &mut WalHistory) {
    write_records(wal(device).as_ref(), 1, 11..=20);
    let len = segment_bytes(device, [1])[&1].len() as u64;
    history.record_sync(len).expect("record the sync floor");
}

/// Durably flip a byte in the third record of segment 1.
fn damage_third_record(device: &CrashDevice) {
    damage(device, 1, HEADER_LEN + 2 * put_frame(1, 11).len() + 12);
}

/// Durably flip the byte at `offset` of segment `id`.
fn damage(device: &CrashDevice, id: SegmentId, offset: usize) {
    let byte = segment_bytes(device, [id])[&id][offset] ^ 0xff;
    let wal = wal(device);
    let mut file = wal
        .open(
            &FsPath::new(name(id)),
            OpenOptions {
                mode: OpenMode::ReadWrite,
                create: false,
                create_new: false,
                truncate: false,
            },
        )
        .expect("open the segment");
    file.write_at(offset as u64, bytes::Bytes::from(vec![byte]))
        .expect("damage the segment");
    file.sync(Durability::Durable).expect("sync the damage");
}

/// Salvage up to the ledger write that would record the set-aside, then stop
/// there. That write applies nothing and salvage undoes nothing after it, so
/// the files are those a crash at that instant leaves: `power_loss` picks what
/// the device kept, `None` kills only the process.
fn interrupt_salvage(device: &CrashDevice, mut history: WalHistory, power_loss: Option<u64>) {
    let fault = device.inject(Fault {
        op: FaultOp::Write,
        path: format!(
            "{}/{}",
            cntryl_midge_durability::wal::WAL_DIR,
            cntryl_midge_durability::wal::ledger_store::LEDGER_FILE
        ),
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::NoSpace,
    });
    let interrupted = salvage_local(device, &mut history);
    assert!(interrupted.is_err(), "{interrupted:?}");
    assert!(device.fired(fault));
    drop(history);
    device.disarm_faults();
    match power_loss {
        Some(seed) => device.power_loss(seed),
        None => device.process_crash(),
    }
}

/// A process kill, then seeded power losses.
fn stops() -> impl Iterator<Item = Option<u64>> {
    std::iter::once(None).chain((0..POWER_LOSS_SEEDS).map(Some))
}

/// The error of the first stop whose second salvage does not keep records
/// 11 and 12, the prefix the first salvage kept, and how many stops fail.
fn failed_second_salvages(prepare: impl Fn(&CrashDevice) -> WalHistory) -> (usize, String) {
    let mut failures = Vec::new();
    for stop in stops() {
        let device = CrashDevice::new();
        let history = prepare(&device);
        interrupt_salvage(&device, history, stop);
        let mut reopened = open(&device);
        let salvaged = salvage_local(&device, &mut reopened);
        if !matches!(&salvaged, Ok(kept) if *kept == [11, 12]) {
            failures.push(format!("{stop:?}: {salvaged:?}"));
        }
    }
    let first = failures.first().cloned().unwrap_or_default();
    (failures.len(), first)
}

#[test]
fn should_salvage_again_when_open_segment_cut_was_interrupted_before_the_ledger() {
    // Arrange: damage below the sync floor of the open segment.
    let prepare = |device: &CrashDevice| {
        let mut history = open(device);
        write_synced_segment(device, &mut history);
        damage_third_record(device);
        history
    };

    // Act: salvage, stop before the ledger records the cut, salvage again.
    let failed = failed_second_salvages(prepare);

    // Assert
    assert_eq!(failed, (0, String::new()));
}

#[test]
fn should_keep_verified_prefix_when_sealed_segment_cut_was_interrupted_before_the_ledger() {
    // Arrange: damage below the sync floor of a sealed segment.
    let prepare = |device: &CrashDevice| {
        let mut history = open(device);
        write_synced_segment(device, &mut history);
        rotate(&mut history);
        write_records(wal(device).as_ref(), 2, [21, 22]);
        damage_third_record(device);
        history
    };

    // Act: salvage, stop before the ledger records the cut, salvage again.
    let failed = failed_second_salvages(prepare);

    // Assert
    assert_eq!(failed, (0, String::new()));
}

/// A control for the test above: the same damage, salvage not stopped.
#[test]
fn should_keep_verified_prefix_when_salvage_of_damage_below_the_sync_floor_completes() {
    // Arrange
    let device = CrashDevice::new();
    let mut history = open(&device);
    write_synced_segment(&device, &mut history);
    rotate(&mut history);
    damage_third_record(&device);

    // Act
    let salvaged = salvage_local(&device, &mut history).expect("salvage");

    // Assert
    assert_eq!(salvaged, vec![11, 12]);
    assert_eq!(replayed_sequences(&device, &open(&device)), vec![11, 12]);
}

#[test]
fn should_keep_verified_prefix_when_sealed_segment_lost_its_tail_below_the_sync_floor() {
    // Arrange: a sealed segment's file ends inside its fourth record.
    let device = CrashDevice::new();
    let mut history = open(&device);
    write_synced_segment(&device, &mut history);
    rotate(&mut history);
    shorten(&device, 1, HEADER_LEN + 3 * put_frame(1, 11).len() + 5);

    // Act
    let salvaged = salvage_local(&device, &mut history).expect("salvage");

    // Assert
    assert_eq!(salvaged, vec![11, 12, 13]);
}

/// Durably cut segment `id` to its first `len` bytes.
fn shorten(device: &CrashDevice, id: SegmentId, len: usize) {
    cntryl_midge_core::io::truncate_durably(
        wal(device).as_ref(),
        &FsPath::new(name(id)),
        len as u64,
    )
    .expect("shorten the segment");
}

/// Damage an interrupted salvage must survive, and what salvage keeps of it.
struct SalvageCase {
    what: &'static str,
    damage: fn(&CrashDevice),
    kept: &'static [u64],
    /// The segments whose bytes salvage must keep aside.
    aside: &'static [SegmentId],
}

/// Where record `index` of a segment [`four_synced_segments`] wrote starts,
/// past its frame header.
fn inside_record(id: SegmentId, index: usize) -> usize {
    HEADER_LEN + index * put_frame(id, 10 * id + 1).len() + 12
}

/// [`four_segments`], with every sync recorded as strict commits do.
fn four_synced_segments(device: &CrashDevice) -> WalHistory {
    let mut history = open(device);
    for id in 1..=4 {
        if id > 1 {
            assert_eq!(rotate(&mut history), id);
        }
        write_records(wal(device).as_ref(), id, [10 * id + 1, 10 * id + 2]);
        let len = segment_bytes(device, [id])[&id].len() as u64;
        history.record_sync(len).expect("record the sync floor");
    }
    history
}

const SALVAGE_CASES: &[SalvageCase] = &[
    SalvageCase {
        what: "the last record of the open segment",
        damage: |device| damage(device, 4, inside_record(4, 1)),
        kept: &[11, 12, 21, 22, 31, 32, 41],
        aside: &[4],
    },
    SalvageCase {
        what: "the first record of the open segment",
        damage: |device| damage(device, 4, inside_record(4, 0)),
        kept: &[11, 12, 21, 22, 31, 32],
        aside: &[4],
    },
    SalvageCase {
        what: "the last record of a sealed segment",
        damage: |device| damage(device, 2, inside_record(2, 1)),
        kept: &[11, 12, 21],
        aside: &[2, 3, 4],
    },
    SalvageCase {
        what: "a sealed segment that ends inside its last record",
        damage: |device| shorten(device, 2, inside_record(2, 1)),
        kept: &[11, 12, 21],
        aside: &[2, 3, 4],
    },
    SalvageCase {
        what: "a sealed segment that ends between two records",
        damage: |device| shorten(device, 2, HEADER_LEN + put_frame(2, 21).len()),
        kept: &[11, 12, 21],
        aside: &[2, 3, 4],
    },
    SalvageCase {
        what: "a sealed segment that ends before its footer",
        damage: |device| shorten(device, 2, HEADER_LEN + 2 * put_frame(2, 21).len()),
        kept: &[11, 12, 21, 22],
        aside: &[2, 3, 4],
    },
    SalvageCase {
        what: "a sealed segment that ends inside its header",
        damage: |device| shorten(device, 2, HEADER_LEN - 1),
        kept: &[11, 12],
        aside: &[2, 3, 4],
    },
    SalvageCase {
        what: "the header of a sealed segment",
        damage: |device| damage(device, 2, 9),
        kept: &[11, 12],
        aside: &[2, 3, 4],
    },
    SalvageCase {
        what: "the first record of the first segment",
        damage: |device| damage(device, 1, inside_record(1, 0)),
        kept: &[],
        aside: &[1, 2, 3, 4],
    },
];

/// Every storage operation with which a salvage changes the WAL.
const SALVAGE_EFFECTS: [FaultOp; 7] = [
    FaultOp::Write,
    FaultOp::Sync,
    FaultOp::SyncDir,
    FaultOp::CreateDirAll,
    FaultOp::Rename,
    FaultOp::Publish,
    FaultOp::RemoveFile,
];

/// Stop a salvage of `case` at the `nth` call of `op` and return the device,
/// or `None` once the salvage makes fewer calls.
fn stop_salvage(
    case: &SalvageCase,
    op: FaultOp,
    nth: u64,
    effect: FaultEffect,
) -> Option<(CrashDevice, BTreeMap<SegmentId, Vec<u8>>, SegmentId)> {
    let device = CrashDevice::new();
    let mut history = four_synced_segments(&device);
    (case.damage)(&device);
    let originals = segment_bytes(&device, case.aside.iter().copied());
    let next = history.ledger().next_segment_id();
    let fault = device.inject(Fault {
        op,
        path: String::new(),
        nth,
        effect,
        error: FaultError::Io,
    });
    let _stopped = salvage_local(&device, &mut history);
    let fired = device.fired(fault);
    drop(history);
    device.disarm_faults();
    fired.then_some((device, originals, next))
}

/// Check both ways out of a stopped salvage: a strict open that opens has
/// the completed salvage before it, and a second salvage ends where the
/// first would have.
fn check_stopped_salvage(
    case: &SalvageCase,
    device: &CrashDevice,
    originals: &BTreeMap<SegmentId, Vec<u8>>,
    next: SegmentId,
) -> Result<(), String> {
    let strict = device.fork();
    let history = open(&strict);
    let recorded = history.ledger().next_segment_id() > next;
    match replay_strictly(&strict, &history) {
        Ok(rows) if recorded && rows == case.kept => {}
        Err(_) if !recorded => {}
        other => return Err(format!("strict, recorded={recorded}: {other:?}")),
    }
    let mut history = open(device);
    let salvaged = salvage_local(device, &mut history);
    if !matches!(&salvaged, Ok(rows) if rows == case.kept) {
        return Err(format!("second salvage: {salvaged:?}"));
    }
    let files = device.files();
    for (id, bytes) in originals {
        if !has_salvage_copy(&files, *id, bytes) {
            return Err(format!("the original bytes of segment {id} are gone"));
        }
    }
    // The next writer takes over, and the history it leaves opens strictly.
    history
        .start_epoch(1, 100)
        .map_err(|error| format!("next writer: {error}"))?;
    drop(history);
    device.process_crash();
    match WalHistory::open(wal(device), 1, 2).and_then(|history| replay_strictly(device, &history))
    {
        Ok(rows) if rows == case.kept => Ok(()),
        other => Err(format!("after the next writer: {other:?}")),
    }
}

#[test]
fn should_salvage_to_the_same_prefix_when_a_salvage_stops_at_any_storage_effect() {
    let mut failures = Vec::new();
    let mut stops = 0;
    for case in SALVAGE_CASES {
        for op in SALVAGE_EFFECTS {
            for effect in [FaultEffect::Before, FaultEffect::After] {
                // Arrange: damage, and a salvage that stops at one effect.
                for nth in 1.. {
                    let Some((device, originals, next)) = stop_salvage(case, op, nth, effect)
                    else {
                        break;
                    };
                    stops += 1;
                    let seeds = std::iter::once(None).chain((0..8).map(Some));
                    for power_loss in seeds {
                        let device = device.fork();
                        match power_loss {
                            Some(seed) => device.power_loss(seed),
                            None => device.process_crash(),
                        }

                        // Act: reopen under each policy.
                        let checked = check_stopped_salvage(case, &device, &originals, next);
                        if let Err(reason) = checked {
                            failures.push(format!(
                                "{}, {op:?} {nth} {effect:?}, power loss {power_loss:?}: {reason}",
                                case.what
                            ));
                        }
                    }
                }
            }
        }
    }

    // Assert
    assert!(stops > 60, "only {stops} stops were reached");
    assert!(
        failures.is_empty(),
        "{} of the reopens failed, first: {}",
        failures.len(),
        failures[0]
    );
}

#[test]
fn should_record_an_open_cut_only_beside_a_durable_copy_when_it_stops_at_any_storage_effect() {
    let mut unprotected = Vec::new();
    let mut stops = 0;
    for op in SALVAGE_EFFECTS {
        for nth in 1.. {
            // Arrange: damage below the sync floor, and a cloud salvage that
            // stops while it records where it will cut the segment.
            let device = CrashDevice::new();
            let mut history = open(&device);
            write_synced_segment(&device, &mut history);
            damage_third_record(&device);
            let original = segment_bytes(&device, [1])[&1].clone();
            let valid_bytes = (HEADER_LEN + 2 * put_frame(1, 11).len()) as u64;
            let fault = device.inject(Fault {
                op,
                path: String::new(),
                nth,
                effect: FaultEffect::Before,
                error: FaultError::NoSpace,
            });

            // Act
            let cut = cntryl_midge_durability::wal::planner::OpenCut {
                id: 1,
                valid_bytes,
                retain: true,
            };
            let result = history.prepare_open_cut(cut, 20);
            let stopped = device.fired(fault);
            drop(history);
            device.disarm_faults();

            // Assert: once the ledger records the cut, any open may shorten
            // the segment, so the copy must be there.
            for seed in 0..16 {
                let device = device.fork();
                device.power_loss(seed);
                let recorded = open(&device).ledger().open_member().durable_bytes;
                let files = device.files();
                let kept = files.iter().any(|(path, bytes)| {
                    path.ends_with(".wal.salvage-retained") && *bytes == original
                });
                if files[&key(1)] != original || (recorded == Some(valid_bytes) && !kept) {
                    unprotected.push(format!("{op:?} {nth}, seed {seed}: {recorded:?}"));
                }
            }
            if !stopped {
                result.expect("nothing failed");
                break;
            }
            stops += 1;
        }
    }
    assert_eq!(unprotected, Vec::<String>::new());
    assert!(stops > 3, "only {stops} stops were reached");
}
