//! Remote SST blocks are cached on local disk (#938): a working set larger than
//! the block cache stops paying a provider range read per miss once warm.
//! Opening the selected view pins each generation before the first lookup.

use cntryl_midge::__internal::simulation::{Operation, Schedule, SimulatedObjectStore};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, MemoryBudget, MidgeError, OpenOptions,
    TransactionMode, WriteOptions,
};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const VALUE_BYTES: usize = 4096;
const KEYS_PER_SST: usize = 256;
const SST_COUNT: usize = 4;
/// Commits stay under the WAL replay bound of the small memory budget.
const KEYS_PER_COMMIT: usize = 32;

fn key(index: usize) -> Vec<u8> {
    format!("key:{index:06}").into_bytes()
}

/// Incompressible, so each block holds a few values and the SSTs really span
/// four times the block cache; a constant fill would compress to nothing.
fn value(index: usize) -> Vec<u8> {
    let mut state = u64::try_from(index).expect("index fits") ^ 0x9e37_79b9_7f4a_7c15;
    (0..VALUE_BYTES)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            u8::try_from(state & 0xff).expect("one byte")
        })
        .collect()
}

fn provider_options(cache: &Path, store: &SimulatedObjectStore) -> OpenOptions {
    OpenOptions::cloud(
        cache,
        CloudStorageLocation::new(
            CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
            "block-cache/",
        ),
    )
    .object_store_for_testing(Arc::new(store.process()))
    // About 1 MiB of block cache under 4 MiB of published data.
    .memory_budget(MemoryBudget::Bytes(8 * 1024 * 1024))
    .background_compaction(false)
    .build()
    .expect("provider options")
}

/// Publish four SSTs to the simulated provider and reopen cold, so every block
/// read goes to the provider.
fn cold_engine(dir: &Path, store: &SimulatedObjectStore) -> Engine {
    let mut engine = Engine::open(provider_options(dir, store)).expect("seed engine");
    let cf = engine.create_column_family("data").expect("create CF");
    for sst in 0..SST_COUNT {
        for chunk in 0..KEYS_PER_SST / KEYS_PER_COMMIT {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("write transaction");
            for index in 0..KEYS_PER_COMMIT {
                let global = sst * KEYS_PER_SST + chunk * KEYS_PER_COMMIT + index;
                tx.put(key(global), value(global), None).expect("put");
            }
            tx.commit(WriteOptions::cloud_strict())
                .expect("cloud commit");
        }
        engine.flush_cf(&cf).expect("flush");
    }
    engine.shutdown(Duration::from_secs(30)).expect("shutdown");
    drop(engine);
    Engine::open(provider_options(dir, store)).expect("cold engine")
}

fn range_reads(store: &SimulatedObjectStore) -> u64 {
    store
        .request_counts()
        .get(&Operation::RangeRead)
        .copied()
        .unwrap_or(0)
}

#[test]
fn should_preserve_foreign_files_when_reopening_a_cloud_cache() {
    // Arrange
    let seed = tempfile::tempdir().expect("initial cache");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    Engine::open(provider_options(seed.path(), &store))
        .expect("seed database")
        .shutdown(Duration::from_secs(10))
        .expect("close seed");
    let dir = tempfile::tempdir().expect("new cache");
    let cache = dir.path().join("sst-cache");
    std::fs::create_dir(&cache).expect("pre-existing directory");
    let file = cache.join("notes.txt");
    std::fs::write(&file, b"user data").expect("pre-existing file");

    // Act
    let before = store.image();
    let result = Engine::open(provider_options(dir.path(), &store));

    // Assert
    assert!(matches!(result, Err(MidgeError::CompatibilityError(_))));
    assert_eq!(std::fs::read(&file).expect("retained file"), b"user data");
    assert_eq!(store.image().objects, before.objects);
}

fn requests(store: &SimulatedObjectStore) -> BTreeMap<Operation, u64> {
    store.request_counts()
}

fn read_working_set(engine: &Engine, cf_id: u32) {
    let tx = engine
        .begin_tx(cf_id, TransactionMode::ReadOnly)
        .expect("read transaction");
    for step in 0..1_024_usize {
        let index = (step * 97) % (SST_COUNT * KEYS_PER_SST);
        let actual = tx.get(&key(index)).expect("get").expect("key present");
        assert_eq!(actual.as_ref(), value(index).as_slice(), "key {index}");
    }
}

#[test]
fn should_cut_provider_range_reads_tenfold_given_working_set_four_times_block_cache_when_warm() {
    // Arrange: a cold engine whose working set is four times its block cache.
    let dir = tempfile::tempdir().expect("database directory");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let mut engine = cold_engine(dir.path(), &store);
    let cf = engine.get_column_family("data").expect("recovered CF");
    let before_cold = range_reads(&store);
    read_working_set(&engine, cf.id());
    let cold_reads = range_reads(&store) - before_cold;

    // Act: the same reads again, now with the disk cache warm.
    let before_warm = range_reads(&store);
    read_working_set(&engine, cf.id());
    let warm_reads = range_reads(&store) - before_warm;

    // Assert: four 1 MiB SSTs of 64 KiB blocks, so the cold pass fetched most
    // of their blocks and the warm pass almost none.
    assert!(
        cold_reads >= 48,
        "cold pass issued {cold_reads} range reads"
    );
    assert!(
        warm_reads * 10 <= cold_reads,
        "warm pass issued {warm_reads} range reads against {cold_reads} cold"
    );
    engine.shutdown(Duration::from_secs(30)).expect("shutdown");
}

#[test]
fn should_open_cold_reader_with_at_most_two_provider_requests_given_published_sst_when_read() {
    // Arrange
    let dir = tempfile::tempdir().expect("database directory");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let mut engine = cold_engine(dir.path(), &store);
    let cf = engine.get_column_family("data").expect("recovered CF");
    let before = requests(&store);

    // Act: the selected reader is already pinned at startup.
    let tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("read transaction");
    assert_eq!(
        tx.get(&key(0)).unwrap().as_deref(),
        Some(value(0).as_slice())
    );
    let after = requests(&store);

    // Assert: the first lookup reuses the pin and reads only relevant pages.
    let delta = |operation: Operation| {
        after.get(&operation).copied().unwrap_or(0) - before.get(&operation).copied().unwrap_or(0)
    };
    assert_eq!(delta(Operation::Head), 0, "redundant HEAD after startup");
    assert!(
        (1..=2).contains(&delta(Operation::RangeRead)),
        "{} range reads for a cold open plus one block",
        delta(Operation::RangeRead)
    );
    drop(tx);
    engine.shutdown(Duration::from_secs(30)).expect("shutdown");
}

fn cache_files(dir: &Path) -> Vec<std::path::PathBuf> {
    let cache_dir = dir.join("sst-cache");
    match std::fs::read_dir(&cache_dir) {
        Ok(entries) => entries
            .map(|entry| entry.expect("cache entry").path())
            .collect(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => panic!("list {}: {error}", cache_dir.display()),
    }
}

#[test]
fn should_fall_through_to_provider_given_corrupted_cache_files_when_read() {
    // Arrange: a warm cache, then every cached entry is corrupted on disk.
    let dir = tempfile::tempdir().expect("database directory");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let mut engine = cold_engine(dir.path(), &store);
    let cf = engine.get_column_family("data").expect("recovered CF");
    read_working_set(&engine, cf.id());
    let files = cache_files(dir.path());
    assert!(!files.is_empty(), "the warm pass left cache entries");
    for path in &files {
        let mut bytes = std::fs::read(path).expect("read cache entry");
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        std::fs::write(path, bytes).expect("corrupt cache entry");
    }

    // Act: reads verify every value; corrupt entries fall through and are
    // replaced, so a further pass is cheap again.
    let before_corrupt = range_reads(&store);
    read_working_set(&engine, cf.id());
    let corrupt_pass = range_reads(&store) - before_corrupt;
    let before_repaired = range_reads(&store);
    read_working_set(&engine, cf.id());
    let repaired_pass = range_reads(&store) - before_repaired;

    // Assert
    assert!(
        corrupt_pass >= 48,
        "corrupt pass fell through {corrupt_pass} times"
    );
    assert!(
        repaired_pass * 10 <= corrupt_pass,
        "repaired pass issued {repaired_pass} range reads against {corrupt_pass}"
    );
    engine.shutdown(Duration::from_secs(30)).expect("shutdown");
}

#[test]
fn should_bound_cache_bytes_to_its_share_given_small_local_budget_when_working_set_exceeds_it() {
    // Arrange: a 32 MiB local budget gives the cache an 8 MiB share under 12 MiB
    // of published data. Spread the SSTs across families to stay below the L0
    // pressure threshold and keep compaction from racing cache measurement.
    const LOCAL_BUDGET: u64 = 32 * 1024 * 1024;
    const CACHE_SHARE: u64 = LOCAL_BUDGET / 4;
    const FAMILIES: [&str; 3] = ["data-a", "data-b", "data-c"];
    const KEYS_PER_FAMILY: usize = SST_COUNT * KEYS_PER_SST;
    let dir = tempfile::tempdir().expect("database directory");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let options = |cache: &Path| {
        OpenOptions::cloud(
            cache,
            CloudStorageLocation::new(
                CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
                "block-cache-budget/",
            ),
        )
        .object_store_for_testing(Arc::new(store.process()))
        .memory_budget(MemoryBudget::Bytes(8 * 1024 * 1024))
        .local_storage_budget(LOCAL_BUDGET)
        .background_compaction(false)
        .build()
        .expect("provider options")
    };
    let mut engine = Engine::open(options(dir.path())).expect("seed engine");
    for (family, name) in FAMILIES.into_iter().enumerate() {
        let cf = engine.create_column_family(name).expect("create CF");
        for sst in 0..SST_COUNT {
            let first = family * KEYS_PER_FAMILY + sst * KEYS_PER_SST;
            for offset in (0..KEYS_PER_SST).step_by(KEYS_PER_COMMIT) {
                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("write transaction");
                for index in first + offset..first + offset + KEYS_PER_COMMIT {
                    tx.put(key(index), value(index), None).expect("put");
                }
                tx.commit(WriteOptions::cloud_strict())
                    .expect("cloud commit");
            }
            engine.flush_cf(&cf).expect("flush");
        }
    }
    engine.shutdown(Duration::from_secs(30)).expect("shutdown");
    drop(engine);
    let mut engine = Engine::open(options(dir.path())).expect("cold engine");

    // Act: read every key once, then publish one more SST.
    for (family, name) in FAMILIES.into_iter().enumerate() {
        let cf = engine.get_column_family(name).expect("recovered CF");
        let tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("read transaction");
        let first = family * KEYS_PER_FAMILY;
        for index in first..first + KEYS_PER_FAMILY {
            let actual = tx.get(&key(index)).expect("get").expect("key present");
            assert_eq!(actual.as_ref(), value(index).as_slice(), "key {index}");
        }
    }
    let cached_bytes: u64 = cache_files(dir.path())
        .iter()
        .map(|path| std::fs::metadata(path).expect("entry metadata").len())
        .sum();
    let cf = engine.get_column_family(FAMILIES[0]).expect("recovered CF");
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("write transaction");
    tx.put(key(usize::MAX / 2), value(7), None).expect("put");
    tx.commit(WriteOptions::cloud_strict())
        .expect("commit with a full cache");
    engine.flush_cf(&cf).expect("flush with a full cache");

    // Assert: the cache stayed within its quarter and never starved the flush.
    assert!(
        cached_bytes > CACHE_SHARE / 2,
        "cache holds only {cached_bytes} bytes"
    );
    assert!(
        cached_bytes <= CACHE_SHARE,
        "cache holds {cached_bytes} bytes against a {CACHE_SHARE}-byte share"
    );
    engine.shutdown(Duration::from_secs(30)).expect("shutdown");
}

#[test]
fn should_preserve_the_local_copy_when_remote_sst_damage_is_detected() {
    // Arrange: four published SSTs; the remote copy of one is corrupted while
    // a verified local copy survives. Strict writable startup refuses the
    // remote damage and retains the local bytes for read-only inspection.
    let dir = tempfile::tempdir().expect("database directory");
    let seed = SimulatedObjectStore::versioned(Schedule::Eager);
    let mut seeded = cold_engine(dir.path(), &seed);
    seeded
        .shutdown(Duration::from_secs(30))
        .expect("release the seed lease");
    drop(seeded);
    let mut image = seed.image();
    let remote_sst = image
        .objects
        .keys()
        .find(|key| {
            std::path::Path::new(key)
                .extension()
                .is_some_and(|extension| extension == "sst")
        })
        .cloned()
        .expect("a published SST");
    let basename = remote_sst.rsplit('/').next().expect("object basename");
    let local = dir.path().join(basename);
    let original = image.objects[&remote_sst].clone();
    std::fs::write(&local, &original).expect("preserve the local copy");
    image.objects.get_mut(&remote_sst).expect("remote copy")[0] ^= 1;
    let store = SimulatedObjectStore::from_image(Schedule::Eager, &image);
    let options = OpenOptions::cloud(
        dir.path(),
        CloudStorageLocation::new(
            CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
            "block-cache/",
        ),
    )
    .object_store_for_testing(Arc::new(store.process()))
    .memory_budget(MemoryBudget::Bytes(8 * 1024 * 1024))
    .background_compaction(false)
    .build()
    .expect("strict options");

    // Act
    let result = Engine::open(options);

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert_eq!(std::fs::read(&local).unwrap(), original);
}
