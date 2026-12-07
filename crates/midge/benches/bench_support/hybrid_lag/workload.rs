use super::{CommitMode, KEY_SIZE, VALUE_SIZE};
use cntryl_midge::{ColumnFamilyId, Engine, TransactionMode};
use std::time::Duration;

#[derive(Clone, Copy)]
pub(crate) struct WriteWorkload {
    pub(crate) writers: usize,
    pub(crate) rows: usize,
    pub(crate) families: usize,
}

impl WriteWorkload {
    pub(super) const fn single_row(writers: usize) -> Self {
        Self {
            writers,
            rows: 1,
            families: 1,
        }
    }
}

/// Commit a fixed-size unit, keeping any admission stall in its latency.
pub(super) fn commit_value(
    engine: &Engine,
    cf_id: ColumnFamilyId,
    ordinal: usize,
    mode: CommitMode,
    rows: usize,
) -> (u64, u64) {
    let entries = (ordinal * rows..(ordinal + 1) * rows)
        .map(|row| {
            let key = format!("{row:0KEY_SIZE$}").into_bytes();
            let value = vec![u8::try_from(row % 251).expect("value byte fits in u8"); VALUE_SIZE];
            (key, value)
        })
        .collect::<Vec<_>>();
    let mut stalls = 0;
    loop {
        let mut tx = engine
            .begin_tx(cf_id, TransactionMode::ReadWrite)
            .expect("begin hybrid lag transaction");
        for (key, value) in &entries {
            tx.put(key.clone(), value.clone(), None)
                .expect("put hybrid lag value");
        }
        match tx.commit_with_sequence(mode.write_options()) {
            Ok(sequence) => return (sequence, stalls),
            Err(cntryl_midge::MidgeError::WriteStall(_)) => {
                stalls += 1;
                assert!(engine
                    .wait_for_write_stall_clear(cf_id, Duration::from_secs(30))
                    .expect("wait for hybrid lag write stall"));
            }
            Err(error) => panic!("commit hybrid lag value: {error}"),
        }
    }
}

/// Scheduler time on CPU for the one dispatcher, in nanoseconds.
pub(super) fn dispatcher_cpu_ns() -> Option<u64> {
    std::fs::read_dir("/proc/self/task")
        .ok()?
        .flatten()
        .find_map(|task| {
            let name = std::fs::read_to_string(task.path().join("comm")).ok()?;
            if name.trim() != "midge-runtime" {
                return None;
            }
            std::fs::read_to_string(task.path().join("schedstat"))
                .ok()?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
}
