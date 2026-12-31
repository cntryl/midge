//! Publication of one table output by the production factory on a real
//! filesystem: shared write pacing and refusal of symlinked targets.
use super::{FsLeaderStore, LeaderStore, LeaseClock, Namespace, Roles, DATABASE, WRITER};
use crate::selection::local::{self, TableFactory};
use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT;
use cntryl_midge_core::common::{
    resource_budget::ResourceBudget, write_rate::BackgroundWriteLimiter,
};
use cntryl_midge_core::io::{real::test_root, Fs};
use cntryl_midge_core::types::{EntryType, KeyState};
use cntryl_midge_table::sst::traits::{DynSstWriter, SstFactory};
use cntryl_midge_table::sst::v12::Reader;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn journal(fs: &Arc<dyn Fs>) -> local::Journal {
    let owner = Namespace::new(DATABASE, [6; 16], Roles::ALL).unwrap();
    let claim = owner.claim_local(fs.as_ref()).unwrap();
    let lease = Arc::new(FsLeaderStore::new(Arc::clone(fs), LeaseClock::default()));
    let epoch = lease
        .acquire_leadership(&hex::encode(WRITER))
        .unwrap()
        .epoch;
    let genesis = local::Genesis {
        database: DATABASE,
        owner: WRITER,
        epoch,
        publication: [3; 16],
        sequence_limit: 16,
        segment_limit: 4,
    };
    local::Journal::initialize(Arc::clone(fs), lease, claim, genesis).unwrap()
}

#[test]
#[cfg(any(unix, windows))]
fn should_discard_only_owned_partial_files_when_an_sst_build_is_abandoned() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let fs = test_root(directory.path());
    let journal = journal(&fs);
    let factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None).unwrap();
    let partial = || {
        let mut writer = factory
            .create_for_compaction(ResourceBudget::new(8 * 1024 * 1024))
            .unwrap();
        for key in 0_u32..128 {
            writer
                .add_sorted_with_meta(
                    &key.to_be_bytes(),
                    Some(&[7; 2048]),
                    1,
                    EntryType::Put,
                    None,
                )
                .unwrap();
        }
        let path = directory.path().join(writer.output_name().unwrap());
        assert!(path.metadata().unwrap().len() > 0);
        (writer, path)
    };
    let (owned, owned_path) = partial();
    let (displaced, replaced_path) = partial();
    let original = directory.path().join("old");
    std::fs::rename(&replaced_path, &original).unwrap();
    let contents = std::fs::read(&original).unwrap();
    std::fs::write(&replaced_path, &contents).unwrap();

    // Act
    drop(displaced);
    drop(owned);

    // Assert
    assert_eq!(std::fs::read(replaced_path).unwrap(), contents);
    assert_eq!(std::fs::read(original).unwrap(), contents);
    assert!(!owned_path.try_exists().unwrap());
}

#[test]
fn should_share_one_rate_schedule_across_background_sst_writers() {
    // Arrange: flush and compaction outputs come from the same factory.
    let directory = tempfile::tempdir().unwrap();
    let fs = test_root(directory.path());
    let journal = journal(&fs);
    let admitted = Arc::new(AtomicU64::new(0));
    let rate = 4 * 1024 * 1024;
    let limiter = Arc::new(BackgroundWriteLimiter::new(
        rate,
        Arc::new(AtomicBool::new(false)),
        admitted.clone(),
    ));
    let factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None)
        .unwrap()
        .with_write_limiter(Some(limiter));
    let budget = ResourceBudget::new(8 * 1024 * 1024);
    let writers = [
        factory.create_for_compaction(budget.clone()).unwrap(),
        factory.create_for_compaction(budget.clone()).unwrap(),
    ];
    let started = Instant::now();

    // Act: concurrent writers must not each receive an independent allowance.
    let names = std::thread::scope(|scope| {
        let handles = writers
            .into_iter()
            .map(|mut writer| {
                scope.spawn(move || {
                    for index in 0_u32..64 {
                        writer
                            .add_sorted_with_meta(
                                &index.to_be_bytes(),
                                Some(&[b'x'; 1024]),
                                u64::from(index) + 1,
                                EntryType::Put,
                                None,
                            )
                            .unwrap();
                    }
                    let name = writer.output_name().unwrap();
                    writer.finish_to_path(Path::new(&name)).unwrap();
                    name
                })
            })
            .collect::<Vec<_>>();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>()
    });

    // Assert: all output is charged to the one schedule.
    let charged = admitted.load(Ordering::Relaxed);
    let elapsed = started.elapsed();
    let minimum = Duration::from_nanos(charged.saturating_mul(1_000_000_000) / rate);
    assert!(elapsed >= minimum.saturating_sub(Duration::from_millis(2)));
    let mut written = 0;
    for name in names {
        let evidence = factory.verify_output(&name, budget.clone()).unwrap();
        let bytes = std::fs::read(directory.path().join(&name)).unwrap();
        written += bytes.len() as u64;
        let table = bytes[bytes.len() - 32..bytes.len() - 16]
            .try_into()
            .unwrap();
        let file = fs
            .open_read(&cntryl_midge_core::io::FsPath::new(&name))
            .unwrap();
        let reader = Reader::open(file, table, 0, budget.clone().into()).unwrap();
        assert!(
            matches!(reader.get(&63_u32.to_be_bytes(), u64::MAX, 0).unwrap(), KeyState::Value(value, ..) if value.as_ref() == [b'x'; 1024])
        );
        drop(evidence);
    }
    assert!(charged >= written, "charged {charged} < written {written}");
}

#[test]
fn should_charge_each_output_byte_once_when_a_value_spans_write_chunks() {
    // Arrange: one value far larger than the file writer's chunk.
    let directory = tempfile::tempdir().unwrap();
    let journal = journal(&test_root(directory.path()));
    let admitted = Arc::new(AtomicU64::new(0));
    let limiter = Arc::new(BackgroundWriteLimiter::new(
        1024 * 1024 * 1024,
        Arc::new(AtomicBool::new(false)),
        admitted.clone(),
    ));
    let factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None)
        .unwrap()
        .with_write_limiter(Some(limiter));
    let mut writer = factory
        .create_for_compaction(ResourceBudget::new(32 * 1024 * 1024))
        .unwrap();
    writer
        .add_sorted_with_meta(
            b"key",
            Some(&vec![b'v'; 1024 * 1024]),
            1,
            EntryType::Put,
            None,
        )
        .unwrap();
    let name = writer.output_name().unwrap();

    // Act
    writer.finish_to_path(Path::new(&name)).unwrap();

    // Assert
    let written = std::fs::metadata(directory.path().join(name))
        .unwrap()
        .len();
    assert_eq!(admitted.load(Ordering::Relaxed), written);
}

/// Stage one output whose final name the arrangement may occupy first.
#[cfg(unix)]
fn publish_over(
    root: &Path,
    occupy: impl Fn(&Path) + Send + Sync + 'static,
) -> (String, cntryl_midge_core::common::MidgeResult<()>) {
    let journal = journal(&test_root(root));
    let real = root.join("real");
    std::fs::create_dir(&real).unwrap();
    std::fs::write(real.join("linked.sst"), b"untouched").unwrap();
    let target_root = root.to_path_buf();
    let factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None)
        .unwrap()
        .observe_candidates(move |id| occupy(&target_root.join(id.name())));
    let mut writer = factory
        .create_for_compaction(ResourceBudget::new(1024 * 1024))
        .unwrap();
    writer
        .add_sorted_with_meta(b"key", Some(b"value"), 1, EntryType::Put, None)
        .unwrap();
    let name = writer.output_name().unwrap();
    let result = writer.finish_to_path(Path::new(&name));
    (name, result)
}

#[cfg(unix)]
#[test]
fn should_reject_sst_publish_when_target_name_is_an_in_root_symlink() {
    // Arrange
    let root = tempfile::tempdir().unwrap();
    let destination = root.path().join("real").join("linked.sst");
    let linked = destination.clone();

    // Act
    let (name, result) = publish_over(root.path(), move |target| {
        std::os::unix::fs::symlink(&linked, target).unwrap();
    });

    // Assert
    let error = result.expect_err("a symlinked SST target must be rejected");
    assert!(
        error.to_string().contains("symlink"),
        "unexpected error: {error}"
    );
    assert_eq!(std::fs::read(&destination).unwrap(), b"untouched");
    assert_eq!(
        std::fs::read_link(root.path().join(name)).unwrap(),
        destination
    );
}

#[cfg(unix)]
#[test]
fn should_reject_sst_publish_when_target_symlink_resolves_outside_the_root() {
    // Arrange
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let destination = outside.path().join("x.sst");
    std::fs::write(&destination, b"untouched").unwrap();
    let linked = destination.clone();

    // Act
    let (_, result) = publish_over(root.path(), move |target| {
        std::os::unix::fs::symlink(&linked, target).unwrap();
    });

    // Assert
    assert!(result.is_err());
    assert_eq!(std::fs::read(&destination).unwrap(), b"untouched");
}

#[cfg(unix)]
#[test]
fn should_reject_sst_publish_when_target_symlink_is_dangling() {
    // Arrange
    let root = tempfile::tempdir().unwrap();
    let missing = root.path().join("missing.sst");
    let linked = missing.clone();

    // Act
    let (_, result) = publish_over(root.path(), move |target| {
        std::os::unix::fs::symlink(&linked, target).unwrap();
    });

    // Assert
    assert!(result.is_err());
    assert!(!missing.exists());
}

/// Table names are flat, so a publication has no directory component of its
/// own. A writer must refuse to be steered through one.
#[cfg(unix)]
fn publish_through(root: &Path, destination: &str) -> cntryl_midge_core::common::MidgeResult<()> {
    let journal = journal(&test_root(root));
    std::fs::create_dir(root.join("real")).unwrap();
    std::os::unix::fs::symlink(root.join(destination), root.join("sst")).unwrap();
    let factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None).unwrap();
    let mut writer: Box<dyn DynSstWriter> = factory
        .create_for_compaction(ResourceBudget::new(1024 * 1024))
        .unwrap();
    writer
        .add_sorted_with_meta(b"key", Some(b"value"), 1, EntryType::Put, None)
        .unwrap();
    let name = writer.output_name().unwrap();
    writer.finish_to_path(&Path::new("sst").join(name))
}

#[cfg(unix)]
#[test]
fn should_reject_sst_publish_when_an_ancestor_component_is_a_symlink() {
    // Arrange
    let root = tempfile::tempdir().unwrap();

    // Act
    let result = publish_through(root.path(), "real");

    // Assert
    assert!(result.is_err());
    assert_eq!(
        std::fs::read_dir(root.path().join("real")).unwrap().count(),
        0
    );
}

#[cfg(unix)]
#[test]
fn should_reject_sst_publish_when_an_ancestor_symlink_is_dangling() {
    // Arrange
    let root = tempfile::tempdir().unwrap();

    // Act
    let result = publish_through(root.path(), "missing");

    // Assert
    assert!(result.is_err());
    assert!(!root.path().join("missing").exists());
}

#[test]
#[cfg(any(unix, windows))]
fn should_decode_the_output_once_when_publishing_a_built_flush() {
    use crate::selection::table::decodes;
    use cntryl_midge_table::memtable::SkipListMemtable;

    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let fs = test_root(directory.path());
    let budget = ResourceBudget::new(8 * 1024 * 1024);
    let (writer, handle) = journal(&fs)
        .into_writer_with_catalog(budget.clone())
        .unwrap();
    let source = Arc::new(SkipListMemtable::new());
    source
        .put_with_seq(b"key".to_vec(), b"value".to_vec(), 2, None)
        .unwrap();
    let selected = handle.selected(TIMEOUT).unwrap();
    let factory =
        TableFactory::from_selection(&selected, 0, 4096, CompressionPolicy::None).unwrap();
    decodes::COUNT.set(0);

    // Act
    let built = factory
        .flush(&source, 3, &budget)
        .unwrap()
        .retain(source.clone())
        .unwrap();
    let edit = local::CatalogEdit::PrepareFlush { built, through: 3 };
    let outcome = handle.publish(selected.root(), [10; 16], edit, TIMEOUT);

    // Assert
    assert_eq!(outcome.unwrap(), local::CatalogOutcome::Published);
    assert_eq!(decodes::COUNT.get(), 1);
    drop(writer);
}
