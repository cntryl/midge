//! The staged size a transaction reports, against the checks a commit runs.

use super::*;
use crate::runtime::memory::{CheckpointLimit, MemtableGrowthBound};
use crate::runtime::transaction_spill::{TransactionMemoryPool, TransactionWriteSet};
use crate::runtime::TransactionOp;
use proptest::prelude::*;

fn operation() -> impl Strategy<Value = TransactionOp> {
    // Few distinct keys, so that many operations overwrite earlier ones.
    let key = (0_u8..8, 1_usize..2048).prop_map(|(byte, len)| Bytes::from(vec![byte; len]));
    prop_oneof![
        (
            key.clone(),
            0_usize..8192,
            prop::option::of(1_u64..100),
            any::<bool>()
        )
            .prop_map(|(key, len, ttl_seconds, insert_only)| TransactionOp::Put {
                cf_id: 0,
                key,
                value: Bytes::from(vec![b'v'; len]),
                ttl_seconds,
                insert_only,
            }),
        key.clone()
            .prop_map(|key| TransactionOp::Delete { cf_id: 0, key }),
        (key, 1_usize..2048).prop_map(|(start_key, extra)| {
            let mut end_key = start_key.to_vec();
            end_key.resize(start_key.len() + extra, 0xff);
            TransactionOp::DeleteRange {
                cf_id: 0,
                start_key,
                end_key: Bytes::from(end_key),
            }
        }),
    ]
}

/// Every check a commit of `ops` runs for its size passes with the limit set
/// to `staged`.
fn check_limits(
    actor: &mut WalActor,
    write_set: &mut TransactionWriteSet,
    sum_of_rows: bool,
) -> MidgeResult<()> {
    let staged = write_set.staged_bytes();
    let checkpoint = staged + cntryl_midge_table::memtable::size_bound::FIXED_SST_BYTES;
    let checkpoint = if sum_of_rows {
        CheckpointLimit::Transaction(checkpoint)
    } else {
        CheckpointLimit::Row(checkpoint)
    };
    actor.set_max_replayable_txn_bytes(Some(staged));
    let spilled = write_set.has_spills();
    let source = write_set.take_source();

    let mut growth = MemtableGrowthBound::default();
    let mut ops = Vec::new();
    source.for_each(|_, op| {
        growth.add(&op);
        ops.push(op);
        Ok(())
    })?;
    checkpoint.check(&growth)?;
    actor.ensure_replayable_transaction(WalActor::spilled_replay_bytes(&source, None)?)?;

    if !spilled {
        let count = ops.len() as u64;
        let plan = TxnSequencePlan {
            txn_id: 7,
            cf_id: 0,
            begin_seq: 1,
            first_op_seq: 2,
            commit_seq: 2 + count,
        };
        let apply_ops = WalActor::build_apply_ops(ops, 2, 7, 1_000);
        actor.build_transaction_batch_unit(&plan, &apply_ops, true)?;
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn should_never_understate_the_replay_size_when_operations_are_random(
        ops in prop::collection::vec(operation(), 1..64),
        pool_bytes in prop_oneof![Just(16 * 1024_usize), Just(usize::MAX)],
        sum_of_rows in any::<bool>(),
    ) {
        // Arrange
        let directory = tempfile::tempdir().expect("directory");
        let state = RuntimeState::new(directory.path().to_path_buf(), true);
        let mut actor = WalActor::open(
            &state,
            DurabilityPolicy::Strict,
            BatchConfig::default(),
            1,
            cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
        ).expect("actor");
        let limit = if sum_of_rows {
            CheckpointLimit::Transaction(usize::MAX)
        } else {
            CheckpointLimit::Row(usize::MAX)
        };
        let pool = Arc::new(TransactionMemoryPool::new(pool_bytes).with_checkpoint_limit(Some(limit)));
        let mut write_set = TransactionWriteSet::new(
            pool,
            &cntryl_midge_core::io::real::test_root(directory.path()),
            false,
            7,
        );

        // Act
        for op in ops {
            write_set.push(op).expect("stage");
        }

        // Assert
        let checked = check_limits(&mut actor, &mut write_set, sum_of_rows);
        prop_assert!(checked.is_ok(), "{checked:?}");
    }
}
