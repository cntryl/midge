use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::common::{resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT};
use cntryl_midge_core::io::RealFs;
use cntryl_midge_durability::selection::{local, wal::Transaction, Root};
use cntryl_midge_durability::wal::{encoding::TxnBatchRecord, WalOpKind};
use std::path::Path;
use std::sync::Arc;

// A sealed transaction hides a value with a range deletion. Keep its WAL
// selected after flushing and put a new transaction in the active segment.
pub(super) fn selected_history(path: &Path, commit_flush: bool) -> (Root, String) {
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
