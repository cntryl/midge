use super::*;
use crate::runtime::event_loop::flush::FlushCoordinator;
use bytes::Bytes;
use cntryl_midge_core::io::{Durability, File, FsResult, ReadFile};
use cntryl_midge_table::sst::read_path_metrics::SstReadObserver as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

mod restarted_payload;
mod settle;
mod spilled_tests;

/// Only ends a test that hangs.
const HANG_LIMIT: Duration = Duration::from_mins(2);

struct HeldCallback {
    release: Sender<()>,
    reached: Receiver<()>,
    calls: Arc<AtomicUsize>,
    hook: &'static str,
}

impl HeldCallback {
    fn first(hook: &'static str) -> Self {
        let (entered, reached) = crossbeam::channel::bounded(1);
        let (release, released) = crossbeam::channel::unbounded();
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&calls);
        fail::cfg_callback(hook, move || {
            if observed.fetch_add(1, Ordering::SeqCst) == 0 {
                let _ = entered.send(());
                released
                    .recv_timeout(Duration::from_secs(30))
                    .expect("release held validation test stage");
            }
        })
        .expect("hold first validation test stage");
        Self {
            release,
            reached,
            calls,
            hook,
        }
    }
}

impl Drop for HeldCallback {
    fn drop(&mut self) {
        let _ = self.release.send(());
        fail::remove(self.hook);
    }
}

fn request(request_id: u64, key: &'static [u8], checked: bool) -> ApplyTransactionRequest {
    ApplyTransactionRequest {
        charge: None,
        request_id,
        ops: vec![TransactionOp::Put {
            cf_id: 0,
            key: Bytes::from_static(key),
            value: Bytes::from_static(b"value"),
            ttl_seconds: None,
            insert_only: false,
        }],
        assertions: Vec::new(),
        durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::Strict),
        start_sequence: checked.then_some(0),
        conflict_policy: if checked {
            ConflictPolicy::AbortOnWriteConflict
        } else {
            ConflictPolicy::LastWriteWins
        },
        validation: None,
        caller: cntryl_midge_core::telemetry::CallerSpan::default(),
    }
}

fn apply_and_flush(event_loop: &mut EventLoop, request: ApplyTransactionRequest) {
    apply_and_flush_family(event_loop, request, 0);
}

fn apply_and_flush_family(
    event_loop: &mut EventLoop,
    request: ApplyTransactionRequest,
    cf_id: u32,
) {
    let request_id = request.request_id;
    let response = event_loop
        .routing
        .router
        .register(request_id, "validation fixture write");
    WalCoordinator::apply_transaction(event_loop, &crossbeam::channel::never(), request, None);
    let write_result = response.recv_timeout(HANG_LIMIT);
    assert!(
        matches!(write_result, Ok(RuntimeResponse::TransactionApplied { .. })),
        "unexpected validation fixture write result: {write_result:?}"
    );
    let flush = event_loop
        .routing
        .router
        .register(request_id + 100, "validation fixture flush");
    FlushCoordinator::flush_memtable(event_loop, request_id + 100, cf_id);
    let flush_result = flush.recv_timeout(HANG_LIMIT);
    assert!(
        matches!(flush_result, Ok(RuntimeResponse::Ok { .. })),
        "unexpected validation fixture flush result: {flush_result:?}"
    );
    assert!(!event_loop.state.manifest.files.is_empty());
}

const LARGE_VALUE_BYTES: usize = 2 * cntryl_midge_table::sst::v12::TAIL_BYTES;

fn flush_large_validation_value(
    event_loop: &mut EventLoop,
    mut request: ApplyTransactionRequest,
    cf_id: u32,
) {
    // Leave the data page outside the tail that the selected SST reader pins.
    event_loop.pipeline.compression = cntryl_midge_core::codec::CompressionPolicy::None;
    let [TransactionOp::Put { value, .. }] = request.ops.as_mut_slice() else {
        panic!("large value fixture requires one put");
    };
    *value = Bytes::from(vec![b'v'; LARGE_VALUE_BYTES]);
    apply_and_flush_family(event_loop, request, cf_id);
}

struct SstReadCounter {
    inner: cntryl_midge_core::io::RealFs,
    reads: Arc<SstReads>,
}

struct SstReads {
    event_loop_thread: std::thread::ThreadId,
    event_loop: AtomicUsize,
    worker: AtomicUsize,
}

impl cntryl_midge_core::io::ReadFs for SstReadCounter {
    fn open_read(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::ReadFile + '_>> {
        cntryl_midge_core::io::Fs::open(self, path, cntryl_midge_core::io::OpenOptions::READ_ONLY)
            .map(|file| file as Box<dyn cntryl_midge_core::io::ReadFile>)
    }

    fn exists(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<bool> {
        self.inner.exists(path)
    }

    fn metadata(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<cntryl_midge_core::io::traits::Metadata> {
        self.inner.metadata(path)
    }

    fn list_dir(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<Vec<cntryl_midge_core::io::traits::DirEntry>> {
        self.inner.list_dir(path)
    }
}

impl SstReadCounter {
    fn wrap_read<'a>(
        &self,
        path: &cntryl_midge_core::io::FsPath,
        options: cntryl_midge_core::io::OpenOptions,
        file: Box<dyn File + 'a>,
    ) -> Box<dyn File + 'a> {
        if options.mode == cntryl_midge_core::io::OpenMode::ReadOnly
            && std::path::Path::new(&path.0)
                .extension()
                .is_some_and(|extension| extension.eq_ignore_ascii_case("sst"))
        {
            Box::new(CountedSstRead {
                file,
                reads: Arc::clone(&self.reads),
            })
        } else {
            file
        }
    }
}

struct CountedSstRead<'a> {
    file: Box<dyn File + 'a>,
    reads: Arc<SstReads>,
}

impl ReadFile for CountedSstRead<'_> {
    fn read_at(&self, offset: u64, len: u64) -> FsResult<Bytes> {
        let thread = std::thread::current();
        if thread.id() == self.reads.event_loop_thread {
            self.reads.event_loop.fetch_add(1, Ordering::SeqCst);
        } else if thread
            .name()
            .is_some_and(|name| name.starts_with("midge-commit-validation-"))
        {
            self.reads.worker.fetch_add(1, Ordering::SeqCst);
            cntryl_midge_core::failpoints::fail_point!("midge::validation_test::sst_read");
        }
        self.file.read_at(offset, len)
    }

    fn len(&self) -> FsResult<u64> {
        self.file.len()
    }
}

impl File for CountedSstRead<'_> {
    fn write_at(&mut self, offset: u64, data: Bytes) -> FsResult<()> {
        self.file.write_at(offset, data)
    }

    fn truncate(&mut self, len: u64) -> FsResult<()> {
        self.file.truncate(len)
    }

    fn append(&mut self, data: Bytes) -> FsResult<u64> {
        self.file.append(data)
    }

    fn sync(&mut self, durability: Durability) -> FsResult<()> {
        self.file.sync(durability)
    }
}

impl cntryl_midge_core::io::Fs for SstReadCounter {
    fn persistent_handle_capability(
        &self,
    ) -> Option<&dyn cntryl_midge_core::io::PersistentHandleFs> {
        Some(self)
    }

    fn try_lock_exclusive(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::FsLock>> {
        self.inner.try_lock_exclusive(path)
    }

    fn open(
        &self,
        path: &cntryl_midge_core::io::FsPath,
        options: cntryl_midge_core::io::OpenOptions,
    ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::File + '_>> {
        let file = self.inner.open(path, options)?;
        Ok(self.wrap_read(path, options, file))
    }

    fn remove_file(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.remove_file(path)
    }

    fn create_dir_all(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.create_dir_all(path)
    }

    fn remove_dir_all(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.remove_dir_all(path)
    }

    fn sync_dir(
        &self,
        path: &cntryl_midge_core::io::FsPath,
        durability: cntryl_midge_core::io::Durability,
    ) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.sync_dir(path, durability)
    }

    fn rename_atomic(
        &self,
        from: &cntryl_midge_core::io::FsPath,
        to: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.rename_atomic(from, to)
    }
}

impl cntryl_midge_core::io::PersistentHandleFs for SstReadCounter {
    fn open_persistent(
        &self,
        path: &cntryl_midge_core::io::FsPath,
        options: cntryl_midge_core::io::OpenOptions,
    ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::File>> {
        let file = self.inner.open_persistent(path, options)?;
        Ok(self.wrap_read(path, options, file))
    }
}

fn create_counted_event_loop(
) -> cntryl_midge_core::common::MidgeResult<(tempfile::TempDir, EventLoop, Arc<SstReads>)> {
    let directory = tempfile::tempdir()?;
    let reads = Arc::new(SstReads {
        event_loop_thread: std::thread::current().id(),
        event_loop: AtomicUsize::new(0),
        worker: AtomicUsize::new(0),
    });
    let fs = Arc::new(SstReadCounter {
        inner: cntryl_midge_core::io::RealFs::new(directory.path())
            .map_err(cntryl_midge_core::io::FsError::into_midge)?,
        reads: Arc::clone(&reads),
    });
    let state = crate::runtime::RuntimeState::try_from(crate::runtime::state::LocalStartup {
        db_path: directory.path(),
        fs: fs.clone(),
        owner: [1; 16],
        memory: &ResourceBudget::new(64 * 1024 * 1024),
        timeout: cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
    })?;
    let writer_epoch = state.writer_epoch;
    let event_loop = EventLoop::new(
        state,
        false,
        Arc::new(crate::runtime::ResponseRouter::new()),
        &crate::runtime::RuntimeConfig {
            writer_epoch,
            retry_policy: crate::runtime::RuntimeRetryPolicy::fast_for_testing(),
            ..crate::runtime::RuntimeConfig::default()
        },
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )?;
    Ok((directory, event_loop, reads))
}

#[test]
fn should_retry_detached_validation_when_intervening_conflicting_write_is_flushed(
) -> MidgeResult<()> {
    // Arrange
    let checked = request(94_601, b"conflict", true);
    // Act
    assert_intervening_flushed_write_is_seen(checked, |error| {
        matches!(error, MidgeError::WriteConflict(_))
    })?;
    // Assert: the shared schedule requires the original typed conflict.
    Ok(())
}

#[test]
fn should_respond_to_stale_validation_when_compaction_empties_the_dropped_family() -> MidgeResult<()>
{
    use crate::runtime::event_loop::manifest::ManifestCoordinator;

    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    // Arrange: a checked transaction pins two SSTs containing only obsolete
    // tombstones. An unrelated write will invalidate its read cut.
    let (_directory, mut event_loop, _) = create_counted_event_loop()?;
    let messages = crossbeam::channel::never();
    let created = event_loop
        .routing
        .router
        .register(94_700, "family for stale validation");
    ManifestCoordinator::create_column_family(&mut event_loop, &messages, 94_700, "validated");
    let RuntimeResponse::ColumnFamilyCreated { cf_id, .. } = created.try_recv().unwrap() else {
        panic!("create validation family");
    };
    for request_id in [94_701, 94_706] {
        let mut tombstone = request(request_id, b"obsolete", false);
        tombstone.ops = vec![TransactionOp::Delete {
            cf_id,
            key: Bytes::from_static(b"obsolete"),
        }];
        apply_and_flush_family(&mut event_loop, tombstone, cf_id);
    }
    let sources: Vec<_> = event_loop
        .state
        .manifest
        .files
        .iter()
        .filter(|file| file.cf_id == cf_id)
        .map(|file| file.name.clone())
        .collect();
    assert_eq!(sources.len(), 2);
    let mut checked = request(94_702, b"new-key", true);
    checked.start_sequence = Some(event_loop.state.applied_sequence);
    let TransactionOp::Put {
        cf_id: checked_family,
        ..
    } = &mut checked.ops[0]
    else {
        panic!("test request is a put");
    };
    *checked_family = cf_id;
    let held = HeldCallback::first("midge::validation::before_snapshot_reads");
    let committed = event_loop
        .routing
        .router
        .register(94_702, "stale checked commit");
    WalCoordinator::apply_transaction(&mut event_loop, &messages, checked, None);
    held.reached
        .recv_timeout(Duration::from_secs(5))
        .expect("validation worker held");
    apply_and_flush(&mut event_loop, request(94_703, b"unrelated", false));
    compact_validation_tombstones(&mut event_loop, cf_id, sources)?;
    assert!(!event_loop
        .state
        .manifest
        .files
        .iter()
        .any(|file| file.cf_id == cf_id));
    let dropped = event_loop
        .routing
        .router
        .register(94_704, "drop empty validation family");
    ManifestCoordinator::drop_column_family(&mut event_loop, &messages, 94_704, cf_id, false);
    assert!(matches!(dropped.try_recv(), Ok(RuntimeResponse::Ok { .. })));
    let before = event_loop.state.applied_sequence;

    // Act
    held.release.send(()).expect("release stale validation");
    let completion = event_loop
        .validation_completion_receiver()
        .expect("validation receiver")
        .recv_timeout(Duration::from_secs(5))
        .expect("completed stale validation");
    event_loop.handle_validation_completion(completion, &messages);

    // Assert
    let outcome = committed.try_recv();
    assert!(
        matches!(&outcome, Ok(RuntimeResponse::Error { error: MidgeError::InvalidArgument(message), .. })
            if message.contains(&format!("column family {cf_id} does not exist"))),
        "expected the definite dropped-family error, got {outcome:?}"
    );
    assert_eq!(event_loop.state.applied_sequence, before);
    Ok(())
}

fn compact_validation_tombstones(
    event_loop: &mut EventLoop,
    cf_id: u32,
    sources: Vec<String>,
) -> MidgeResult<()> {
    // The two overlapping sources require a rewrite instead of an identity move.
    let mut plan = crate::compaction::CompactionPlan::new(cf_id, 0, 1)
        .with_tombstone_gc_eligibility(true, false);
    for source in sources {
        plan.add_test_source(source);
    }
    let messages = crossbeam::channel::never();
    let (worker_messages, notifications) = crossbeam::channel::unbounded();
    event_loop.pipeline.worker_msg_tx = Some(worker_messages);
    event_loop.launch_compaction(plan)?;
    let deadline = Instant::now() + Duration::from_secs(5);
    while event_loop.actors.compaction_actor.active_count() != 0 {
        assert!(
            Instant::now() < deadline,
            "remove-only compaction did not finish"
        );
        while let Ok(message) = notifications.try_recv() {
            event_loop.process_one(message, &messages);
        }
        event_loop.progress_pass(&messages);
        std::thread::sleep(Duration::from_millis(1));
    }
    event_loop.pipeline.worker_msg_tx = None;
    Ok(())
}

#[test]
fn should_select_detached_validation_completion_without_event_loop_sst_reads() -> MidgeResult<()> {
    // Arrange
    let (_directory, mut event_loop, sst_reads) = create_counted_event_loop()?;
    flush_large_validation_value(&mut event_loop, request(94_600, b"seed", false), 0);
    sst_reads.event_loop.store(0, Ordering::SeqCst);
    let mut checked = request(94_601, b"seed", true);
    checked.start_sequence = Some(event_loop.state.applied_sequence);
    checked.durability_policy = Some(cntryl_midge_durability::wal::DurabilityPolicy::BestEffort);
    let router = Arc::clone(&event_loop.routing.router);
    let client_router = Arc::clone(&router);
    let (msg_tx, msg_rx) = crossbeam::channel::unbounded();
    let (worker_msg_tx, worker_msg_rx) = crossbeam::channel::unbounded();
    event_loop.pipeline.worker_msg_tx = Some(worker_msg_tx);
    let client_thread = std::thread::spawn(move || {
        let response = client_router.register(94_601, "detached validation completion select");
        msg_tx
            .send(RuntimeMsg::ApplyTransaction {
                charge: None,
                request_id: checked.request_id,
                ops: checked.ops,
                assertions: checked.assertions,
                durability_policy: checked.durability_policy,
                start_sequence: checked.start_sequence,
                conflict_policy: checked.conflict_policy,
                response_tx: None,
                caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
            })
            .expect("submit checked transaction to event loop");
        let result = response.recv_timeout(Duration::from_secs(10));
        let loop_reads = sst_reads.event_loop.load(Ordering::SeqCst);
        let worker_reads = sst_reads.worker.load(Ordering::SeqCst);
        msg_tx
            .send(RuntimeMsg::Shutdown)
            .expect("request event loop shutdown after validation completion");
        (result, loop_reads, worker_reads)
    });

    // Act
    event_loop.run(&msg_rx, &worker_msg_rx);
    let (result, loop_reads, worker_reads) = client_thread
        .join()
        .expect("validation client exits after receiving the response");

    // Assert
    assert!(matches!(
        result,
        Ok(RuntimeResponse::TransactionApplied { .. })
    ));
    assert_eq!(router.pending_len(), 0);
    assert_eq!(loop_reads, 0);
    assert!(
        worker_reads > 0,
        "the validation worker must read the SST page"
    );
    Ok(())
}

#[test]
fn should_reuse_detached_proof_when_other_family_validates_during_held_sst_read() -> MidgeResult<()>
{
    // Arrange: both families have a real SST that their checked writes must read.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let (_directory, mut event_loop, sst_reads) = create_counted_event_loop()?;
    let other = event_loop.state.create_cf("other".into())?;
    flush_large_validation_value(&mut event_loop, request(94_610, b"seed", false), 0);
    flush_large_validation_value(&mut event_loop, family_request(94_611, other, false), other);
    let held = HeldCallback::first("midge::validation_test::sst_read");
    let passes = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&passes);
    fail::cfg_callback("midge::validation::before_snapshot_reads", move || {
        count.fetch_add(1, Ordering::SeqCst);
    })
    .unwrap();
    let first = start_family_validation(&mut event_loop, 94_612, 0);
    held.reached.recv_timeout(Duration::from_secs(5)).unwrap();

    // Act: hold the first SST page read while another family writes and validates.
    let messages = crossbeam::channel::never();
    let blind = event_loop
        .routing
        .router
        .register(94_613, "unrelated blind write");
    let mut blind_request = family_request(94_613, other, false);
    if let TransactionOp::Put { key, .. } = &mut blind_request.ops[0] {
        *key = Bytes::from_static(b"blind");
    }
    WalCoordinator::apply_transaction(&mut event_loop, &messages, blind_request, None);
    let blind = blind.recv_timeout(Duration::from_secs(5));
    let second = start_family_validation(&mut event_loop, 94_614, other);
    let other_completion = event_loop
        .validation_completion_receiver()
        .unwrap()
        .recv_timeout(Duration::from_secs(2));
    let other_result = other_completion.ok().map(|completion| {
        event_loop.handle_validation_completion(completion, &messages);
        second.try_recv()
    });
    held.release.send(()).unwrap();
    let first_result = settle_validation_request(&mut event_loop, &first);

    // Assert: the second lane finished first, and each request read its snapshot once.
    assert!(matches!(
        blind,
        Ok(RuntimeResponse::TransactionApplied { .. })
    ));
    assert!(matches!(
        other_result,
        Some(Ok(RuntimeResponse::TransactionApplied { .. }))
    ));
    assert!(matches!(
        first_result,
        RuntimeResponse::TransactionApplied { .. }
    ));
    assert_eq!(passes.load(Ordering::SeqCst), 2);
    assert!(sst_reads.worker.load(Ordering::SeqCst) >= 2);
    Ok(())
}

fn family_request(request_id: u64, family: u32, checked: bool) -> ApplyTransactionRequest {
    let mut request = request(request_id, b"seed", checked);
    if let TransactionOp::Put { cf_id, .. } = &mut request.ops[0] {
        *cf_id = family;
    }
    request
}

fn start_family_validation(
    event_loop: &mut EventLoop,
    id: u64,
    family: u32,
) -> Receiver<RuntimeResponse> {
    let mut request = family_request(id, family, true);
    request.start_sequence = Some(event_loop.state.applied_sequence);
    let response = event_loop.routing.router.register(id, "family validation");
    WalCoordinator::apply_transaction(event_loop, &crossbeam::channel::never(), request, None);
    response
}

#[test]
fn should_keep_resident_validation_worker_running_between_completed_jobs() -> MidgeResult<()> {
    // Arrange
    let (_directory, mut event_loop, _) = create_counted_event_loop()?;
    apply_and_flush(&mut event_loop, request(94_619, b"seed", false));
    let first_reservation = event_loop
        .pipeline
        .validation
        .memory
        .reserve(1024, "resident validation worker test")?;
    let first = event_loop
        .capture_validation_job(request(94_620, b"first-key", true), first_reservation)?;
    let second_reservation = event_loop
        .pipeline
        .validation
        .memory
        .reserve(1024, "resident validation worker test")?;
    let second = event_loop
        .capture_validation_job(request(94_621, b"second-key", true), second_reservation)?;
    let (completed, completions) = crossbeam::channel::unbounded();
    let worker = ValidationWorker::new(&completed, 1, "commit")?;
    let requests = worker.requests.as_ref().expect("validation worker open");
    requests
        .send(ValidationTask::Resident(first))
        .expect("send first resident validation");
    requests
        .send(ValidationTask::Resident(second))
        .expect("send second resident validation");

    // Act: leave the first completion unread while the worker processes the second job.
    let first = completions
        .recv_timeout(HANG_LIMIT)
        .expect("first resident validation completion");
    let second = completions
        .recv_timeout(HANG_LIMIT)
        .expect("resident worker continues without a completion acknowledgement");

    // Assert
    assert_eq!(first.request_id(), 94_620);
    assert_eq!(second.request_id(), 94_621);
    Ok(())
}

#[test]
fn should_retry_detached_insert_only_validation_when_intervening_write_is_flushed(
) -> MidgeResult<()> {
    // Arrange
    let mut insert = request(94_601, b"conflict", false);
    if let TransactionOp::Put { insert_only, .. } = &mut insert.ops[0] {
        *insert_only = true;
    }
    // Act
    assert_intervening_flushed_write_is_seen(
        insert,
        |error| matches!(error, MidgeError::InvalidArgument(message) if message == "key already exists"),
    )?;
    // Assert: the shared schedule requires the existing duplicate outcome.
    Ok(())
}

#[test]
fn should_retry_detached_assertion_validation_when_intervening_write_is_flushed() -> MidgeResult<()>
{
    // Arrange
    let mut asserting = request(94_601, b"unrelated", false);
    asserting.assertions.push(crate::runtime::KeyAssertion {
        cf_id: 0,
        key: Bytes::from_static(b"conflict"),
    });
    // Act
    assert_intervening_flushed_write_is_seen(asserting, |error| {
        matches!(error, MidgeError::WriteConflict(_))
    })?;
    // Assert: the shared schedule rejects the stale assertion before allocation.
    Ok(())
}

#[test]
fn should_retry_detached_range_validation_when_intervening_write_is_flushed() -> MidgeResult<()> {
    // Arrange
    let mut deleting = request(94_601, b"unused", true);
    deleting.ops = vec![TransactionOp::DeleteRange {
        cf_id: 0,
        start_key: Bytes::from_static(b"a"),
        end_key: Bytes::from_static(b"z"),
    }];
    // Act
    assert_intervening_flushed_write_is_seen(deleting, |error| {
        matches!(error, MidgeError::WriteConflict(_))
    })?;
    // Assert: the shared schedule detects the whole intervening range conflict.
    Ok(())
}

fn assert_intervening_flushed_write_is_seen(
    mut checked: ApplyTransactionRequest,
    expected_error: fn(&MidgeError) -> bool,
) -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let (_directory, mut event_loop, sst_reads) = create_counted_event_loop()?;
    apply_and_flush(&mut event_loop, request(94_600, b"seed", false));
    checked.start_sequence = Some(event_loop.state.applied_sequence);
    sst_reads.event_loop.store(0, Ordering::SeqCst);
    let diagnostics = Arc::clone(&event_loop.state.diagnostics);
    let initial_block_reads = diagnostics.sst_metrics().data_blocks_read();
    let held = HeldCallback::first("midge::validation::before_snapshot_reads");
    let response = event_loop
        .routing
        .router
        .register(94_601, "conflict checked commit");

    // Act: no SST reads on the loop while the read worker is held. A blind
    // write and its flush progress, removing the intervening active memtable.
    WalCoordinator::apply_transaction(&mut event_loop, &crossbeam::channel::never(), checked, None);
    held.reached
        .recv_timeout(Duration::from_secs(10))
        .expect("read worker reached hold");
    assert_eq!(
        sst_reads.event_loop.load(Ordering::SeqCst),
        0,
        "conflict-checked dispatch must not read an SST on the event loop"
    );
    assert_eq!(
        sst_reads.worker.load(Ordering::SeqCst),
        0,
        "the held validation worker has not started SST reads"
    );
    flush_large_validation_value(&mut event_loop, request(94_602, b"conflict", false), 0);
    assert_eq!(
        diagnostics.sst_metrics().data_blocks_read(),
        initial_block_reads
    );
    held.release.send(()).expect("release first read pass");
    let deadline = Instant::now() + Duration::from_secs(10);
    let result = loop {
        event_loop.drain_validation_results(&crossbeam::channel::never());
        if let Ok(response) = response.try_recv() {
            break response;
        }
        assert!(Instant::now() < deadline, "validation did not settle");
        std::thread::sleep(Duration::from_millis(1));
    };

    // Assert: the stale negative read cannot authorize the write. The new
    // source generation detects the conflicting version after its flush.
    assert!(
        matches!(&result, RuntimeResponse::Error { error, .. } if expected_error(error)),
        "unexpected validation result: {result:?}"
    );
    assert!(held.calls.load(Ordering::SeqCst) >= 2);
    assert!(diagnostics.sst_metrics().data_blocks_read() > initial_block_reads);
    assert!(
        sst_reads.worker.load(Ordering::SeqCst) > 0,
        "the detached validation worker must read a V12 block after release"
    );
    assert_eq!(event_loop.state.applied_sequence, 6);
    assert_eq!(event_loop.state.sequence, 6);
    let snapshot = event_loop.create_read_snapshot(0).expect("current family");
    assert_eq!(snapshot.get(b"unrelated", 6)?, None);
    assert_eq!(snapshot.get(b"seed", 6)?, Some(b"value".to_vec()));
    assert_eq!(
        snapshot.get(b"conflict", 6)?,
        Some(vec![b'v'; LARGE_VALUE_BYTES])
    );
    Ok(())
}

#[test]
fn should_retry_detached_validation_after_earlier_pending_group_becomes_visible() -> MidgeResult<()>
{
    // Arrange
    let checked = request(94_601, b"conflict", true);

    // Act
    // Assert: the shared helper checks that the earlier pending write wins.
    assert_pending_group_validation_rejects(checked, |error| {
        matches!(error, MidgeError::WriteConflict(_))
    })
}

#[test]
fn should_retry_detached_insert_only_check_after_earlier_pending_group_becomes_visible(
) -> MidgeResult<()> {
    // Arrange
    let mut checked = request(94_601, b"conflict", false);
    if let TransactionOp::Put { insert_only, .. } = &mut checked.ops[0] {
        *insert_only = true;
    }

    // Act
    // Assert: the shared helper checks insert-only behavior after visibility.
    assert_pending_group_validation_rejects(
        checked,
        |error| matches!(error, MidgeError::InvalidArgument(message) if message == "key already exists"),
    )
}

#[test]
fn should_retry_detached_assertion_after_earlier_pending_group_becomes_visible() -> MidgeResult<()>
{
    // Arrange
    let mut checked = request(94_601, b"unrelated", false);
    checked.assertions.push(crate::runtime::KeyAssertion {
        cf_id: 0,
        key: Bytes::from_static(b"conflict"),
    });

    // Act
    // Assert: the shared helper checks the detached assertion after visibility.
    assert_pending_group_validation_rejects(checked, |error| {
        matches!(error, MidgeError::WriteConflict(_))
    })
}

fn assert_pending_group_validation_rejects(
    mut checked: ApplyTransactionRequest,
    expected_error: fn(&MidgeError) -> bool,
) -> MidgeResult<()> {
    // Arrange: a caller's detached read starts at the fully applied seed cut.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = super::super::tests::create_test_local_event_loop()?;
    let checked_id = checked.request_id;
    apply_and_flush(&mut event_loop, request(checked_id - 1, b"seed", false));
    event_loop.pipeline.inline_flush_worker = false;
    let validation = HeldCallback::first("midge::validation::before_snapshot_reads");
    let sync = HeldCallback::first("midge::wal::before_physical_sync");
    let checked_response = event_loop
        .routing
        .router
        .register(checked_id, "pending checked transaction");
    checked.start_sequence = Some(3);
    WalCoordinator::apply_transaction(&mut event_loop, &crossbeam::channel::never(), checked, None);
    validation
        .reached
        .recv_timeout(Duration::from_secs(10))
        .expect("held validation");
    let writer_response = event_loop
        .routing
        .router
        .register(checked_id + 1, "earlier strict group");

    // Act: the blind writer allocates the earlier WAL unit and waits in sync.
    // The completed old proof must queue without acknowledging the caller.
    WalCoordinator::apply_transaction(
        &mut event_loop,
        &crossbeam::channel::never(),
        request(checked_id + 1, b"conflict", false),
        None,
    );
    wait_for_stage(&mut event_loop, &sync.reached);
    validation.release.send(()).expect("release old validation");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !event_loop.pipeline.validation.has_ready_result() {
        assert!(Instant::now() < deadline, "validation read did not finish");
        std::thread::sleep(Duration::from_millis(1));
    }
    event_loop.drain_validation_results(&crossbeam::channel::never());
    assert!(checked_response.try_recv().is_err());
    assert!(writer_response.try_recv().is_err());
    assert_eq!(event_loop.state.applied_sequence, 3);
    let old = event_loop.create_read_snapshot(0).expect("old family view");
    assert_eq!(old.get(b"conflict", 3)?, None);
    sync.release.send(()).expect("release earlier strict unit");
    let writer = settle_validation_request(&mut event_loop, &writer_response);
    let checked = settle_validation_request(&mut event_loop, &checked_response);

    // Assert: the earlier group is whole before retry; rejection allocates no
    // later sequence and preserves the typed outcome for this check.
    assert!(matches!(
        writer,
        RuntimeResponse::TransactionApplied {
            last_sequence: 6,
            ..
        }
    ));
    assert!(
        matches!(&checked, RuntimeResponse::Error { error, .. } if expected_error(error)),
        "unexpected checked transaction response: {checked:?}"
    );
    assert!(validation.calls.load(Ordering::SeqCst) >= 2);
    assert_eq!(event_loop.state.applied_sequence, 6);
    assert_eq!(event_loop.state.sequence, 6);
    assert_eq!(old.get(b"conflict", 3)?, None);
    assert_eq!(old.get(b"conflict", 6)?, Some(b"value".to_vec()));
    Ok(())
}

#[test]
fn should_retry_detached_range_validation_after_earlier_pending_group_becomes_visible(
) -> MidgeResult<()> {
    // Arrange: the range proof starts at the applied seed cut and sees no later key.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = super::super::tests::create_test_local_event_loop()?;
    apply_and_flush(&mut event_loop, request(94_610, b"seed", false));
    event_loop.pipeline.inline_flush_worker = false;
    let validation = HeldCallback::first("midge::validation::before_snapshot_reads");
    let sync = HeldCallback::first("midge::wal::before_physical_sync");
    let checked_response = event_loop
        .routing
        .router
        .register(94_611, "pending range check");
    let mut checked = request(94_611, b"unused", true);
    checked.start_sequence = Some(3);
    checked.ops = vec![TransactionOp::DeleteRange {
        cf_id: 0,
        start_key: Bytes::from_static(b"a"),
        end_key: Bytes::from_static(b"z"),
    }];
    WalCoordinator::apply_transaction(&mut event_loop, &crossbeam::channel::never(), checked, None);
    validation
        .reached
        .recv_timeout(Duration::from_secs(10))
        .expect("held range validation");
    let writer_response = event_loop
        .routing
        .router
        .register(94_612, "earlier in-range write");

    // Act: allocate the earlier conflicting write, hold its sync, then finish
    // the stale empty-range proof against the still-applied seed cut.
    WalCoordinator::apply_transaction(
        &mut event_loop,
        &crossbeam::channel::never(),
        request(94_612, b"inside", false),
        None,
    );
    wait_for_stage(&mut event_loop, &sync.reached);
    validation
        .release
        .send(())
        .expect("release old range proof");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !event_loop.pipeline.validation.has_ready_result() {
        assert!(Instant::now() < deadline, "range proof did not finish");
        std::thread::sleep(Duration::from_millis(1));
    }
    event_loop.drain_validation_results(&crossbeam::channel::never());
    assert!(checked_response.try_recv().is_err());
    assert!(writer_response.try_recv().is_err());
    assert_eq!(event_loop.state.applied_sequence, 3);
    let old = event_loop.create_read_snapshot(0).expect("old family view");
    assert_eq!(old.get(b"inside", 3)?, None);

    sync.release.send(()).expect("release earlier strict group");
    let writer = settle_validation_request(&mut event_loop, &writer_response);
    let checked = settle_validation_request(&mut event_loop, &checked_response);

    // Assert: refreshed range validation rejects the whole delete without
    // allocating any sequence after the earlier write.
    assert!(matches!(
        writer,
        RuntimeResponse::TransactionApplied {
            last_sequence: 6,
            ..
        }
    ));
    assert!(matches!(
        checked,
        RuntimeResponse::Error {
            error: MidgeError::WriteConflict(_),
            ..
        }
    ));
    assert!(validation.calls.load(Ordering::SeqCst) >= 2);
    assert_eq!(event_loop.state.applied_sequence, 6);
    assert_eq!(event_loop.state.sequence, 6);
    assert_eq!(old.get(b"inside", 3)?, None);
    let current = event_loop
        .create_read_snapshot(0)
        .expect("current family view");
    assert_eq!(current.get(b"inside", 6)?, Some(b"value".to_vec()));
    assert_eq!(current.get(b"seed", 6)?, Some(b"value".to_vec()));
    Ok(())
}

fn wait_for_stage(event_loop: &mut EventLoop, reached: &Receiver<()>) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        event_loop.progress_wal_pipeline();
        if reached.try_recv().is_ok() {
            return;
        }
        assert!(Instant::now() < deadline, "WAL did not reach held stage");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn settle_validation_request(
    event_loop: &mut EventLoop,
    response: &Receiver<RuntimeResponse>,
) -> RuntimeResponse {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        event_loop.progress_wal_pipeline();
        event_loop.drain_validation_results(&crossbeam::channel::never());
        event_loop.process_pending_message(&crossbeam::channel::never());
        if let Ok(response) = response.try_recv() {
            return response;
        }
        assert!(Instant::now() < deadline, "validation did not settle");
        std::thread::sleep(Duration::from_millis(1));
    }
}
