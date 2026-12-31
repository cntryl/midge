//! Flushed SSTs and manifest checkpoints must preserve every published row.

mod common;

use cntryl_midge::{Engine, MidgeResult, OpenOptions, Query, TransactionMode, WriteOptions};
use cntryl_midge_core::io::RealFs;
use cntryl_midge_durability::selection::{local, Root};
use std::path::Path;
use std::time::Duration;

fn assert_rows(engine: &Engine, rounds: usize) {
    let family = engine.get_column_family("data").expect("data family");
    let read = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .unwrap();
    let rows = read
        .scan(&Query::new())
        .unwrap()
        .collect::<MidgeResult<Vec<_>>>()
        .unwrap();
    let expected: Vec<_> = (0..rounds)
        .flat_map(|round| {
            (0..4).map(move |index| {
                (
                    format!("key-{round}-{index}").into_bytes(),
                    format!("value-{round}-{index}").into_bytes(),
                )
            })
        })
        .collect();
    assert_eq!(rows.len(), expected.len());
    for ((key, value), (expected_key, expected_value)) in rows.iter().zip(expected) {
        assert_eq!(key.as_ref(), expected_key);
        assert_eq!(value.as_ref(), expected_value);
    }
}

fn durable_checkpoint(path: &Path, cloud: bool) -> Root {
    if cloud {
        return common::selected_cloud_root(path);
    }
    let fs = RealFs::open_existing(path).unwrap();
    let root = local::salvage_wal(&fs, |event| {
        assert!(matches!(event, local::WalEvidence::Record(_)));
        Ok(())
    })
    .expect("complete local WAL evidence");
    local::Catalog::read(&fs, &root).expect("verified selected manifest and intent set");
    root
}

#[test]
fn should_preserve_every_flushed_row_when_manifest_checkpoints_advance_through_compaction() {
    for cloud in [false, true] {
        // Arrange
        let directory = tempfile::tempdir().unwrap();
        let options = if cloud {
            OpenOptions::cloud_simulated(directory.path(), "bucket", "checkpoint")
        } else {
            OpenOptions::local(directory.path())
        }
        .background_compaction(false)
        .build()
        .unwrap();
        let mut engine = Engine::open(options.clone()).unwrap();
        let checkpoints = cntryl_midge::__internal::checkpoint::metrics_handle(&engine);
        let completed_before: u64 = checkpoints
            .snapshot()
            .buckets
            .iter()
            .map(|bucket| bucket.counters.checkpoint_complete_count)
            .sum();
        let family = engine.create_column_family("data").unwrap();
        let write = if cloud {
            WriteOptions::cloud_strict()
        } else {
            WriteOptions::sync()
        };
        let mut previous = durable_checkpoint(directory.path(), cloud);

        // Act: publish distinct SSTs, then replace them through compaction.
        for round in 0..8 {
            for index in 0..4 {
                let mut transaction = engine
                    .begin_tx(family.id(), TransactionMode::ReadWrite)
                    .unwrap();
                transaction
                    .put(
                        format!("key-{round}-{index}").into_bytes(),
                        format!("value-{round}-{index}").into_bytes(),
                        None,
                    )
                    .unwrap();
                transaction.commit(write).unwrap();
                engine.flush_cf(&family).unwrap();
            }
            let flushed = durable_checkpoint(directory.path(), cloud);
            assert!(flushed.generation > previous.generation, "cloud={cloud}");
            assert_ne!(flushed.manifest, previous.manifest);
            engine.compact_all().unwrap();

            // Assert: every durable checkpoint advances and retains earlier publications.
            let compacted = durable_checkpoint(directory.path(), cloud);
            assert!(compacted.generation > flushed.generation, "cloud={cloud}");
            assert_ne!(compacted.manifest, flushed.manifest);
            previous = compacted;
            assert_rows(&engine, round + 1);
        }
        let completed_after: u64 = checkpoints
            .snapshot()
            .buckets
            .iter()
            .map(|bucket| bucket.counters.checkpoint_complete_count)
            .sum();
        assert!(
            completed_after > completed_before,
            "installed checkpoints were credited"
        );
        engine.shutdown(Duration::from_secs(30)).unwrap();
        drop(engine);
        let mut reopened = Engine::open(options).unwrap();
        let recovered = durable_checkpoint(directory.path(), cloud);
        assert!(recovered.generation >= previous.generation);
        assert_eq!(recovered.manifest.digest, previous.manifest.digest);
        assert_rows(&reopened, 8);
        reopened.shutdown(Duration::from_secs(30)).unwrap();
    }
}
