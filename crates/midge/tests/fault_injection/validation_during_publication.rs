//! A checked commit must not wait for a flush or compaction to publish.

use crate::spill_fixture::{fill_transaction, spill_files};
use cntryl_midge::__internal::simulation::{Schedule, SimulatedClock, SimulatedObjectStore};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, ColumnFamilyHandle, ConflictPolicy, Engine,
    MidgeError, MidgeResult, OpenOptions, Transaction, TransactionMode, WriteOptions,
};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Only ends a hung test.
const HANG_LIMIT: Duration = Duration::from_secs(30);
const STABLE: &[u8] = b"stable";
const CONTESTED: &[u8] = b"contested";

#[derive(Clone, Copy, Debug)]
enum Publication {
    Flush,
    CloudFlush,
    Compaction,
}

impl Publication {
    fn hook(self) -> &'static str {
        match self {
            Self::Flush => "midge::selection::before_flush_wal_check",
            // Held before the worker takes the cloud catalog, which strict
            // commits need for their own upload.
            Self::CloudFlush => "midge::flush_worker::before_build",
            Self::Compaction => "slice6::after_compaction_update_before_manifest_persist",
        }
    }

    fn run(self, engine: &Engine, published: &ColumnFamilyHandle) -> MidgeResult<()> {
        match self {
            Self::Flush | Self::CloudFlush => engine.flush_cf(published),
            Self::Compaction => engine.compact_all(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Check {
    ConflictPolicy,
    Assertion,
}

/// Holds the first call of a failpoint until released or dropped.
struct Held {
    hook: &'static str,
    reached: crossbeam::channel::Receiver<()>,
    release: crossbeam::channel::Sender<()>,
}

impl Held {
    fn first(hook: &'static str) -> Self {
        let (entered, reached) = crossbeam::channel::bounded(1);
        let (release, released) = crossbeam::channel::unbounded::<()>();
        let calls = AtomicUsize::new(0);
        fail::cfg_callback(hook, move || {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                let _ = entered.send(());
                let _ = released.recv_timeout(HANG_LIMIT * 4);
            }
        })
        .expect("hold publication");
        Self {
            hook,
            reached,
            release,
        }
    }

    fn release(&self) {
        let _ = self.release.send(());
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.release();
        fail::remove(self.hook);
    }
}

enum Storage {
    Local,
    /// Simulated cloud storage, shared by every open of one scenario.
    Cloud(SimulatedObjectStore, SimulatedClock),
}

impl Storage {
    fn cloud() -> Self {
        Self::Cloud(
            SimulatedObjectStore::versioned(Schedule::Eager),
            SimulatedClock::new(),
        )
    }

    fn open(&self, path: &Path) -> MidgeResult<Engine> {
        let options = match self {
            Self::Local => OpenOptions::local(path),
            Self::Cloud(store, clock) => OpenOptions::cloud(
                path,
                CloudStorageLocation::new(
                    CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
                    "validation/",
                ),
            )
            .object_store_for_testing(Arc::new(store.process()))
            .lease_clock_for_testing(Arc::new(clock.clone())),
        };
        Engine::open(
            options
                .transaction_memory_pool_size_for_testing(8 * 1024)
                .background_compaction_for_testing(false)
                .build()?,
        )
    }

    fn durable(&self) -> WriteOptions {
        match self {
            Self::Local => WriteOptions::strict(),
            Self::Cloud(..) => WriteOptions::strict(),
        }
    }

    /// Every way a checked commit can ask to be acknowledged.
    fn acknowledgements(&self) -> Vec<(&'static str, WriteOptions)> {
        match self {
            Self::Local => vec![("sync", WriteOptions::strict())],
            Self::Cloud(..) => vec![
                ("strict", WriteOptions::strict()),
                ("async", WriteOptions::buffered()),
                ("buffered", WriteOptions::buffered()),
            ],
        }
    }

    fn put(
        &self,
        engine: &Engine,
        family: &ColumnFamilyHandle,
        key: &[u8],
        value: &[u8],
    ) -> MidgeResult<()> {
        let mut tx = begin(engine, family)?;
        tx.put(key.to_vec(), value.to_vec(), None)?;
        tx.commit(self.durable()).map(drop)
    }
}

fn begin(engine: &Engine, family: &ColumnFamilyHandle) -> MidgeResult<Transaction> {
    engine.begin_tx(family.id(), TransactionMode::ReadWrite)
}

/// A family with overlapping tables, so that its commits are checked off the
/// event loop and its compaction rewrites them.
fn seed(storage: &Storage, engine: &Engine, name: &str) -> MidgeResult<ColumnFamilyHandle> {
    let family = engine.create_column_family(name)?;
    for _ in 0..4 {
        storage.put(engine, &family, STABLE, b"value")?;
        storage.put(engine, &family, CONTESTED, b"value")?;
        engine.flush_cf(&family)?;
    }
    Ok(family)
}

fn checked(
    engine: &Engine,
    family: &ColumnFamilyHandle,
    check: Check,
    spill: Option<&Path>,
    key: &str,
) -> MidgeResult<Transaction> {
    let mut tx = begin(engine, family)?;
    match check {
        Check::ConflictPolicy => tx.set_conflict_policy(ConflictPolicy::AbortOnWriteConflict),
        Check::Assertion => tx.assert_value(STABLE.to_vec(), Some(b"value".to_vec()))?,
    }
    tx.put(key.as_bytes().to_vec(), b"committed".to_vec(), None)?;
    if let Some(path) = spill {
        fill_transaction(&mut tx, key, 4, 8 * 1024);
        assert!(!spill_files(path).is_empty(), "{key} must spill");
    }
    Ok(tx)
}

/// A transaction that loses to a delete made after it began.
fn conflicting(
    storage: &Storage,
    engine: &Engine,
    family: &ColumnFamilyHandle,
    check: Check,
) -> MidgeResult<Transaction> {
    let mut tx = begin(engine, family)?;
    match check {
        Check::ConflictPolicy => {
            tx.set_conflict_policy(ConflictPolicy::AbortOnWriteConflict);
            tx.put(CONTESTED.to_vec(), b"lost".to_vec(), None)?;
        }
        Check::Assertion => {
            tx.assert_value(CONTESTED.to_vec(), Some(b"value".to_vec()))?;
            tx.put(b"lost".to_vec(), b"lost".to_vec(), None)?;
        }
    }
    let mut delete = begin(engine, family)?;
    delete.delete(CONTESTED.to_vec())?;
    delete.commit(storage.durable())?;
    Ok(tx)
}

/// Commits on another thread and requires an answer while `held` stays held.
fn answer_while_held(
    tx: Transaction,
    opts: WriteOptions,
    held: &Held,
    case: &str,
) -> MidgeResult<()> {
    let (answer, answered) = crossbeam::channel::bounded(1);
    std::thread::scope(|scope| {
        scope.spawn(move || answer.send(tx.commit(opts).map(drop)));
        answered.recv_timeout(HANG_LIMIT).unwrap_or_else(|_| {
            held.release();
            panic!("{case}: no answer while the publication was held")
        })
    })
}

/// Commits every kind of check while held, and returns what was acknowledged.
fn commit_checked_while_held(
    storage: &Storage,
    engine: &Engine,
    families: &[(&str, &ColumnFamilyHandle)],
    path: &Path,
    held: &Held,
) -> MidgeResult<Vec<(ColumnFamilyHandle, String)>> {
    let mut committed = Vec::new();
    for &(name, family) in families {
        for check in [Check::ConflictPolicy, Check::Assertion] {
            for spill in [false, true] {
                for (mode, opts) in storage.acknowledgements() {
                    let key = format!("{name}-{check:?}-{spill}-{mode}");
                    let tx = checked(engine, family, check, spill.then_some(path), &key)?;
                    answer_while_held(tx, opts, held, &key)
                        .unwrap_or_else(|error| panic!("{key}: {error}"));
                    committed.push((family.clone(), key));
                }
            }
        }
    }
    Ok(committed)
}

fn complete_checked_commits_while_held(
    storage: &Storage,
    publication: Publication,
) -> MidgeResult<()> {
    // Arrange
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let mut engine = storage.open(path)?;
    let published = seed(storage, &engine, "published")?;
    let other = seed(storage, &engine, "other")?;
    let families = [("published", &published), ("other", &other)];
    // One transaction per family, as its delete would fail a second one.
    let losers = [
        conflicting(storage, &engine, &published, Check::ConflictPolicy)?,
        conflicting(storage, &engine, &other, Check::Assertion)?,
    ];
    if !matches!(publication, Publication::Compaction) {
        storage.put(&engine, &published, b"unflushed", b"value")?;
    }

    let committed = std::thread::scope(|scope| -> MidgeResult<_> {
        let held = Held::first(publication.hook());
        let publishing = scope.spawn(|| publication.run(&engine, &published));
        held.reached
            .recv_timeout(HANG_LIMIT)
            .expect("publication reached");

        // Act and assert
        let committed = commit_checked_while_held(storage, &engine, &families, path, &held)?;
        for loser in losers {
            let result = answer_while_held(loser, storage.durable(), &held, "conflict");
            assert!(
                matches!(result, Err(MidgeError::WriteConflict(_))),
                "{result:?}"
            );
        }
        held.release();
        publishing.join().expect("publication thread")?;
        Ok(committed)
    })?;
    engine.shutdown(HANG_LIMIT)?;
    drop(engine);
    drop(scenario);

    // Assert: a cloud engine must recover from the provider alone.
    let empty_cache = tempfile::tempdir()?;
    let mut reopened = storage.open(match storage {
        Storage::Local => path,
        Storage::Cloud(..) => empty_cache.path(),
    })?;
    for (family, key) in committed {
        let read = reopened.begin_tx(family.id(), TransactionMode::ReadOnly)?;
        assert_eq!(
            read.get(key.as_bytes())?.as_deref(),
            Some(&b"committed"[..]),
            "{key}"
        );
        assert_eq!(read.get(CONTESTED)?, None);
    }
    reopened.shutdown(HANG_LIMIT)
}

/// The publication may end before or after the answer. Either way the delete
/// that the transaction lost to must still refuse it.
fn refuse_a_real_conflict_around_a_publication(publication: Publication) -> MidgeResult<()> {
    for check in [Check::ConflictPolicy, Check::Assertion] {
        // Arrange
        let scenario = fail::FailScenario::setup();
        let directory = tempfile::tempdir()?;
        let storage = Storage::Local;
        let mut engine = storage.open(directory.path())?;
        let published = seed(&storage, &engine, "published")?;
        let loser = conflicting(&storage, &engine, &published, check)?;
        let (validating, validation) = crossbeam::channel::unbounded();
        fail::cfg_callback("midge::validation::before_snapshot_reads", move || {
            let _ = validating.send(());
        })
        .expect("observe validation");

        // Act
        let result = std::thread::scope(|scope| -> MidgeResult<MidgeResult<()>> {
            let held = Held::first(publication.hook());
            let publishing = scope.spawn(|| publication.run(&engine, &published));
            held.reached
                .recv_timeout(HANG_LIMIT)
                .expect("publication reached");
            let commit = scope.spawn(|| loser.commit(WriteOptions::strict()));
            validation
                .recv_timeout(HANG_LIMIT)
                .expect("commit in validation");
            held.release();
            publishing.join().expect("publication thread")?;
            Ok(commit.join().expect("commit thread").map(drop))
        })?;
        fail::remove("midge::validation::before_snapshot_reads");
        drop(scenario);

        // Assert
        assert!(
            matches!(result, Err(MidgeError::WriteConflict(_))),
            "{publication:?} {check:?}: {result:?}"
        );
        engine.shutdown(HANG_LIMIT)?;
    }
    Ok(())
}

#[test]
fn should_complete_a_checked_commit_when_a_flush_is_publishing() -> MidgeResult<()> {
    complete_checked_commits_while_held(&Storage::Local, Publication::Flush)
}

#[test]
fn should_complete_a_checked_commit_when_a_cloud_flush_is_publishing() -> MidgeResult<()> {
    complete_checked_commits_while_held(&Storage::cloud(), Publication::CloudFlush)
}

#[test]
fn should_complete_a_checked_commit_when_a_compaction_is_publishing() -> MidgeResult<()> {
    complete_checked_commits_while_held(&Storage::Local, Publication::Compaction)
}

#[test]
fn should_refuse_a_real_conflict_when_a_flush_is_publishing() -> MidgeResult<()> {
    refuse_a_real_conflict_around_a_publication(Publication::Flush)
}

#[test]
fn should_refuse_a_real_conflict_when_a_compaction_is_publishing() -> MidgeResult<()> {
    refuse_a_real_conflict_around_a_publication(Publication::Compaction)
}
