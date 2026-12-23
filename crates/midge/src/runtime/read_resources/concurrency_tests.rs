use super::*;
use cntryl_midge_core::io::traits::{DirEntry, Metadata};
use cntryl_midge_core::io::{Durability, File, FsPath, FsResult, OpenOptions, ReadFs};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::time::Duration;

struct ControlledFs {
    inner: Arc<dyn Fs>,
    blocked_name: String,
    block_next: AtomicBool,
    next_failure: AtomicU8,
    blocked_opens: AtomicUsize,
    entered: crossbeam::channel::Sender<()>,
    release: crossbeam::channel::Receiver<()>,
}

impl ReadFs for ControlledFs {
    fn open_read(&self, path: &FsPath) -> FsResult<Box<dyn cntryl_midge_core::io::ReadFile + '_>> {
        self.open(path, OpenOptions::READ_ONLY)
            .map(|file| file as Box<dyn cntryl_midge_core::io::ReadFile>)
    }

    fn exists(&self, path: &FsPath) -> FsResult<bool> {
        self.inner.exists(path)
    }

    fn metadata(&self, path: &FsPath) -> FsResult<Metadata> {
        self.inner.metadata(path)
    }

    fn list_dir(&self, path: &FsPath) -> FsResult<Vec<DirEntry>> {
        self.inner.list_dir(path)
    }
}

impl Fs for ControlledFs {
    fn try_lock_exclusive(
        &self,
        path: &FsPath,
    ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::FsLock>> {
        self.inner.try_lock_exclusive(path)
    }

    fn host_addressing(&self) -> Option<cntryl_midge_core::io::HostAddressing<'_>> {
        self.inner.host_addressing()
    }

    fn immutable_read_view(&self, path: &FsPath) -> FsResult<Option<Arc<dyn Fs>>> {
        if path.0 == self.blocked_name {
            self.blocked_opens.fetch_add(1, Ordering::SeqCst);
            if self.block_next.swap(false, Ordering::SeqCst) {
                self.entered.send(()).expect("announce blocked open");
                self.release.recv().expect("release blocked open");
            }
            match self.next_failure.swap(0, Ordering::SeqCst) {
                1 => {
                    return Err(cntryl_midge_core::io::FsError::Unavailable(
                        "injected open failure".into(),
                    ))
                }
                2 => panic!("injected open cancellation"),
                _ => {}
            }
        }
        self.inner.immutable_read_view(path)
    }
    fn open(&self, path: &FsPath, opts: OpenOptions) -> FsResult<Box<dyn File + '_>> {
        self.inner.open(path, opts)
    }
    fn remove_file(&self, path: &FsPath) -> FsResult<()> {
        self.inner.remove_file(path)
    }
    fn create_dir_all(&self, path: &FsPath) -> FsResult<()> {
        self.inner.create_dir_all(path)
    }
    fn remove_dir_all(&self, path: &FsPath) -> FsResult<()> {
        self.inner.remove_dir_all(path)
    }
    fn sync_dir(&self, path: &FsPath, dur: Durability) -> FsResult<()> {
        self.inner.sync_dir(path, dur)
    }
    fn rename_atomic(&self, from: &FsPath, to: &FsPath) -> FsResult<()> {
        self.inner.rename_atomic(from, to)
    }
}

fn controlled(
    directory: &tempfile::TempDir,
) -> (
    Arc<ControlledFs>,
    crossbeam::channel::Receiver<()>,
    crossbeam::channel::Sender<()>,
) {
    let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
    let (release_tx, release_rx) = crossbeam::channel::bounded(1);
    let fs = Arc::new(ControlledFs {
        inner: Arc::new(cntryl_midge_core::io::RealFs::new(directory.path()).expect("filesystem")),
        blocked_name: "slow.sst".into(),
        block_next: AtomicBool::new(true),
        next_failure: AtomicU8::new(0),
        blocked_opens: AtomicUsize::new(0),
        entered: entered_tx,
        release: release_rx,
    });
    (fs, entered_rx, release_tx)
}

#[test]
fn should_open_unrelated_cold_sst_while_another_open_is_blocked() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let slow = tests::write_test_sst(&directory, "slow.sst")?;
    let other = tests::write_test_sst(&directory, "other.sst")?;
    let hot = tests::write_test_sst(&directory, "hot.sst")?;
    let (fs, entered, release) = controlled(&directory);
    let resources = Arc::new(ReadResources::new(
        fs,
        PathBuf::new(),
        1024 * 1024,
        CachePolicyType::Lru,
    ));
    let hot_reader = resources.reader_for(&hot)?;
    // Act
    let slow_resources = Arc::clone(&resources);
    let slow_thread = std::thread::spawn(move || slow_resources.reader_for(&slow));
    entered
        .recv_timeout(Duration::from_secs(2))
        .expect("slow reader entered filesystem");
    let hot_hit = resources.reader_for(&hot)?;
    let (finished_tx, finished_rx) = crossbeam::channel::bounded(1);
    let other_resources = Arc::clone(&resources);
    let other_thread = std::thread::spawn(move || {
        finished_tx
            .send(other_resources.reader_for(&other))
            .expect("other reader completion");
    });
    let independent = finished_rx.recv_timeout(Duration::from_secs(2));
    release
        .send(())
        .expect("release slow read even on regression");
    slow_thread.join().expect("slow reader thread")?;
    other_thread.join().expect("other reader thread");
    // Assert
    assert!(Arc::ptr_eq(&hot_reader, &hot_hit));
    assert!(
        independent.is_ok_and(|result| result.is_ok()),
        "unrelated cold SST must complete before slow SST is released"
    );
    assert!(resources.metadata_budget.share().peak() <= resources.metadata_budget.share().limit());
    Ok(())
}

#[test]
fn should_share_one_reader_when_concurrent_requests_open_same_sst() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let meta = tests::write_test_sst(&directory, "slow.sst")?;
    let (fs, entered, release) = controlled(&directory);
    let resources = Arc::new(ReadResources::new(
        fs.clone(),
        PathBuf::new(),
        1024 * 1024,
        CachePolicyType::Lru,
    ));
    // Act
    let first_resources = Arc::clone(&resources);
    let first_meta = meta.clone();
    let first = std::thread::spawn(move || first_resources.reader_for(&first_meta));
    entered
        .recv_timeout(Duration::from_secs(2))
        .expect("first open entered");
    let second_resources = Arc::clone(&resources);
    let second = std::thread::spawn(move || second_resources.reader_for(&meta));
    release.send(()).expect("release first open");
    let first = first.join().expect("first reader thread")?;
    let second = second.join().expect("second reader thread")?;
    // Assert
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(fs.blocked_opens.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn should_allow_new_open_after_owner_fails_or_unwinds() -> MidgeResult<()> {
    for failure in [1, 2] {
        // Arrange
        let directory = tempfile::tempdir()?;
        let meta = tests::write_test_sst(&directory, "slow.sst")?;
        let (fs, _, _) = controlled(&directory);
        fs.block_next.store(false, Ordering::SeqCst);
        fs.next_failure.store(failure, Ordering::SeqCst);
        let resources = ReadResources::new(
            fs.clone(),
            PathBuf::new(),
            1024 * 1024,
            CachePolicyType::Lru,
        );
        // Act
        let failed =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| resources.reader_for(&meta)));
        let retry = resources.reader_for(&meta);
        // Assert
        assert!(failed.is_err() || failed.is_ok_and(|result| result.is_err()));
        assert!(
            retry.is_ok(),
            "failed open must release ownership, including unwind"
        );
        assert_eq!(fs.blocked_opens.load(Ordering::SeqCst), 2);
        assert!(
            resources.metadata_budget.share().peak() <= resources.metadata_budget.share().limit()
        );
    }
    Ok(())
}

/// The coordination allowance is refused by an ancestor pool although
/// no open is in flight, and the memory is released afterwards.
#[test]
fn should_finish_reader_open_when_parent_pool_is_full_then_released() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let meta = super::tests::write_test_sst(&directory, "cold.sst")?;
    let foreground = ResourceBudget::new(1024 * 1024);
    let reads = foreground.child(512 * 1024);
    let resources = Arc::new(ReadResources::with_budget(
        Arc::new(
            cntryl_midge_core::io::RealFs::new(directory.path())
                .map_err(cntryl_midge_core::io::FsError::into_midge)?,
        ),
        PathBuf::new(),
        &reads,
        None,
        CachePolicyType::Lru,
        Arc::default(),
    ));
    let memtables = foreground.reserve(foreground.limit(), "memtables")?;

    // Act
    let (sender, receiver) = std::sync::mpsc::channel();
    let opener = Arc::clone(&resources);
    std::thread::spawn(move || {
        let _ = sender.send(opener.reader_for(&meta).map(|_| ()));
    });
    let while_full = receiver.recv_timeout(Duration::from_secs(1));
    drop(memtables);
    let result = while_full.or_else(|_| receiver.recv_timeout(Duration::from_secs(5)));

    // Assert
    match result {
        Ok(Ok(()) | Err(MidgeError::ResourceLimit(_))) => Ok(()),
        Ok(Err(error)) => Err(error),
        Err(wait) => {
            panic!("the open still waited 5 seconds after the memory was released: {wait}")
        }
    }
}

/// Concurrent cold opens choose the same idle reader to evict.
#[test]
fn should_open_cold_ssts_when_concurrent_opens_evict_idle_readers() -> MidgeResult<()> {
    // Arrange: many more files than the metadata budget holds readers for.
    const FILES: usize = 1200;
    const THREADS: usize = 8;
    let directory = tempfile::tempdir()?;
    let first = super::tests::write_test_sst(&directory, "0000.sst")?;
    let files: Vec<FileMeta> = (0..FILES)
        .map(|index| {
            let name = format!("{index:04}.sst");
            if index > 0 {
                std::fs::copy(
                    directory.path().join("0000.sst"),
                    directory.path().join(&name),
                )?;
            }
            Ok(FileMeta {
                name,
                ..first.clone()
            })
        })
        .collect::<MidgeResult<_>>()?;
    let resources = ReadResources::new(
        Arc::new(
            cntryl_midge_core::io::RealFs::new(directory.path())
                .map_err(cntryl_midge_core::io::FsError::into_midge)?,
        ),
        PathBuf::new(),
        1024 * 1024,
        CachePolicyType::Lru,
    );
    for file in &files {
        resources.reader_for(file)?;
    }
    let idle = resources.cached_reader_count();
    assert!(
        idle > 8 * THREADS && idle < FILES / 2,
        "{idle} cached readers"
    );

    // Act: every thread opens its own cold files; no reader is kept.
    let refused = std::sync::Mutex::new(Vec::new());
    let barrier = std::sync::Barrier::new(THREADS);
    std::thread::scope(|scope| {
        for thread in 0..THREADS {
            let (files, resources, refused, barrier) = (&files, &resources, &refused, &barrier);
            scope.spawn(move || {
                barrier.wait();
                for _ in 0..4 {
                    for file in files.iter().skip(thread).step_by(THREADS) {
                        if let Err(error) = resources.reader_for(file) {
                            refused
                                .lock()
                                .unwrap()
                                .push((error.to_string(), resources.cached_reader_count()));
                        }
                    }
                }
            });
        }
    });

    // Assert: idle readers were always there to evict, so no open may fail.
    let refused = refused.into_inner().unwrap();
    assert!(
        refused.is_empty(),
        "{} of {} opens failed, with idle readers cached; first: {:?}",
        refused.len(),
        4 * FILES,
        refused.first()
    );
    Ok(())
}
