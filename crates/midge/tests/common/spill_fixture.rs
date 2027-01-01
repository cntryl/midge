//! Shared fixtures for transaction spill and interrupted commit recovery.

use bytes::Bytes;
use cntryl_midge::{Engine, MemoryBudget, OpenOptions, Query, TransactionMode};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub fn spill_shutdown_timeout() -> Duration {
    // Windows CI runs this filesystem-heavy test binary in parallel. Leave
    // enough bounded time for durable lease cleanup under that contention.
    if cfg!(windows) {
        Duration::from_secs(10)
    } else {
        Duration::from_secs(2)
    }
}

pub fn assert_spill_members(engine: &Engine, prefix: &str, count: usize, expected: Option<&[u8]>) {
    let cf = default_cf(engine);
    let read = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("read spilled members");
    for index in 0..count {
        assert_eq!(
            read.get(format!("{prefix}-{index:03}").as_bytes())
                .unwrap()
                .as_deref(),
            expected,
            "transaction member {index}"
        );
    }
    let rows = read
        .scan(&Query::new().prefix(Bytes::from(format!("{prefix}-"))))
        .unwrap()
        .try_collect()
        .unwrap();
    assert_eq!(rows.len(), if expected.is_some() { count } else { 0 });
}

pub fn open_local(path: &Path, transaction_pool_bytes: usize) -> Engine {
    Engine::open(
        OpenOptions::local(path)
            .memory_budget(MemoryBudget::Bytes(64 * 1024 * 1024))
            .transaction_memory_pool_size_for_testing(transaction_pool_bytes)
            .background_compaction_for_testing(false)
            .build()
            .expect("build local options"),
    )
    .expect("open local engine")
}

pub fn default_cf(engine: &Engine) -> cntryl_midge::ColumnFamilyHandle {
    engine
        .get_column_family("default")
        .expect("default column family")
}

pub fn fill_transaction(
    tx: &mut cntryl_midge::Transaction,
    prefix: &str,
    count: usize,
    value_bytes: usize,
) {
    for index in 0..count {
        tx.put(
            format!("{prefix}-{index:03}").into_bytes(),
            vec![b'x'; value_bytes],
            None,
        )
        .expect("put transaction filler");
    }
}

pub fn spill_files(db_path: &Path) -> Vec<PathBuf> {
    fn collect(path: &Path, files: &mut Vec<PathBuf>) {
        let entries = match fs::read_dir(path) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
            Err(error) => panic!("list spill directory {}: {error}", path.display()),
        };
        for entry in entries {
            let entry = entry.expect("read spill directory entry");
            let path = entry.path();
            if path.is_dir() {
                collect(&path, files);
            } else {
                files.push(path);
            }
        }
    }

    let mut files = Vec::new();
    collect(&db_path.join("txn"), &mut files);
    files.sort();
    files
}

/// The single transaction these fixtures write fits in ordinary TX12
/// chunks. Check the physical envelope even when recovery ignores its tail.
#[derive(Debug, Default)]
pub struct SpillFrames {
    pub sizes: Vec<usize>,
    pub members: u32,
    pub committed: bool,
}

pub fn read_wal_frames(path: &Path) -> SpillFrames {
    use bytes::Buf;
    use cntryl_midge::__internal::wal::frame;
    use sha2::{Digest, Sha256};

    let bytes = fs::read(path).expect("read active WAL");
    let mut frames = SpillFrames::default();
    let mut offset = 0;
    let mut identity = None;
    let mut digest = Sha256::new();
    while offset < bytes.len() {
        let header_end = offset + frame::WAL_FRAME_HEADER_LEN;
        let (length, crc) = frame::decode_frame_header(&bytes[offset..header_end])
            .expect("decode WAL frame header");
        let payload = &bytes[header_end..header_end + length];
        frame::verify_frame_crc(payload, crc).expect("verify WAL frame CRC");
        let header = offset == 0;
        offset = header_end + length;
        if header {
            assert!(payload.starts_with(b"MDGEWL12"));
            continue;
        }
        assert!(!frames.committed, "unexpected data after commit");
        assert!(payload.starts_with(b"TX12"));
        let mut fields = &payload[4..];
        let family = fields.get_u32_le();
        let id = fields.get_u64_le();
        let begin = fields.get_u64_le();
        let commit = fields.get_u64_le();
        let transaction = (family, id, begin, commit);
        assert_eq!(*identity.get_or_insert(transaction), transaction);
        assert_eq!(commit - begin - 1, 12);
        assert_eq!(fields.get_u32_le(), frames.members, "chunk start");
        let count = fields.get_u32_le();
        assert!(count > 0 && count <= 12 - frames.members);
        frames.members += count;
        frames.sizes.push(length);
        if frames.members == 12 {
            let (body, mut trailer) = payload.split_at(length - 36);
            digest.update(body);
            assert_eq!(trailer.get_u32_le(), frames.members);
            assert_eq!(trailer, &digest.finalize_reset()[..], "commit digest");
            frames.committed = true;
        } else {
            digest.update(payload);
        }
    }
    frames
}
