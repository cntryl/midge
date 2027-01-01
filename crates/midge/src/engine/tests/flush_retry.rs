//! Public flush barriers over a genuinely held cloud publication worker.

use super::selected_cloud_recovery::selected;
use super::*;
use cntryl_midge_core::simulation::{clock::SimulatedClock, crash_fs::CrashDevice};
use cntryl_midge_storage::{
    cloud::{self, forward_cloud_backend},
    simulation::{Schedule, SimulatedObjectStore},
};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::Instant;

const CALLER_WAIT: Duration = Duration::from_millis(200);
const WORKER_WAIT: Duration = Duration::from_secs(5);
// Fencing tests keep the publication held for the whole observation, so every
// timeout the caller could legitimately wait on is far beyond `HANG_BOUND`.
// A fenced flush that returns inside the bound therefore cannot have waited on
// the held publication; the bound only detects a hang and never decides timing.
const HANG_BOUND: Duration = Duration::from_secs(30);
const HELD_STORAGE_TIMEOUT: Duration = Duration::from_secs(120);
const HELD_RUNTIME_TIMEOUT: Duration = Duration::from_secs(240);

#[derive(Clone, Debug)]
struct Publication {
    key: String,
    len: u64,
    crc32c: u32,
    if_absent: bool,
    started: Instant,
    completed: bool,
}

#[derive(Default)]
struct PublicationState {
    requests: Vec<Publication>,
    released: bool,
}

#[derive(Default)]
struct PublicationGate {
    state: Mutex<PublicationState>,
    changed: Condvar,
}

impl PublicationGate {
    fn lock(&self) -> MutexGuard<'_, PublicationState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn enter(&self, publication: Publication, timeout: Duration) -> Option<usize> {
        let mut state = self.lock();
        let index = state.requests.len();
        state.requests.push(publication);
        self.changed.notify_all();
        if index == 0 {
            let (observed, _) = self
                .changed
                .wait_timeout_while(state, timeout, |state| !state.released)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state = observed;
            if !state.released {
                return None;
            }
        }
        Some(index)
    }

    fn release(&self) {
        self.lock().released = true;
        self.changed.notify_all();
    }

    fn wait_for_start(&self) -> bool {
        let (state, _) = self
            .changed
            .wait_timeout_while(self.lock(), HANG_BOUND, |state| state.requests.is_empty())
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        !state.requests.is_empty()
    }

    fn publications(&self) -> Vec<Publication> {
        self.lock().requests.clone()
    }
}

struct HeldTable {
    inner: SimulatedObjectStore,
    gate: Arc<PublicationGate>,
}

impl cloud::CloudBackend for HeldTable {}
impl cloud::CloudHeadCapability for HeldTable {
    forward_cloud_backend!(inner; submit_head);
}
impl cloud::CloudDeleteCapability for HeldTable {
    forward_cloud_backend!(inner; submit_delete);
}
impl cloud::CloudReadCapability for HeldTable {
    forward_cloud_backend!(inner; submit_get, submit_get_with_metadata, submit_get_range, submit_get_range_with_identity);
}
impl cloud::CloudListCapability for HeldTable {
    forward_cloud_backend!(inner; submit_list);

    fn list_page(
        &self,
        prefix: &str,
        page: cloud::CloudListPageRequest,
        options: cloud::CloudRequestOptions,
        callback: cloud::CloudListPageCallback,
    ) {
        self.inner.list_page(prefix, page, options, callback);
    }
}

impl cloud::CloudWriteCapability for HeldTable {
    fn submit_put(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: cloud::CloudCallback,
    ) {
        if !key.starts_with("sst/") {
            return self.inner.submit_put(key, data, headers, callback);
        }
        let publication = Publication {
            key: key.into(),
            len: u64::try_from(data.len()).unwrap(),
            crc32c: crc32c::crc32c(&data),
            if_absent: headers
                .iter()
                .any(|(name, value)| name.eq_ignore_ascii_case("if-none-match") && value == "*"),
            started: Instant::now(),
            completed: false,
        };
        let Some(index) = self.gate.enter(publication, HELD_STORAGE_TIMEOUT) else {
            let _ = callback.send(cloud::CloudEvent::Put {
                key: key.into(),
                result: Err(cloud::CloudError::Timeout("table gate expired".into())),
            });
            return;
        };
        self.inner.submit_put(key, data, headers, callback);
        self.gate.lock().requests[index].completed = self.inner.object(key).is_some();
    }
}

struct RetryFixture {
    engine: Engine,
    objects: SimulatedObjectStore,
    empty: cntryl_midge_durability::selection::Root,
    options: OpenOptions,
    gate: Arc<PublicationGate>,
    clock: SimulatedClock,
    cache: Option<CrashDevice>,
    _directory: tempfile::TempDir,
}

impl RetryFixture {
    fn new() -> MidgeResult<Self> {
        Self::with_timeouts(WORKER_WAIT, WORKER_WAIT * 2, None)
    }

    fn with_held_timeouts(loss: LeaseLoss) -> MidgeResult<Self> {
        Self::with_timeouts(HELD_STORAGE_TIMEOUT, HELD_RUNTIME_TIMEOUT, loss.device())
    }

    fn with_timeouts(
        storage_io: Duration,
        runtime_response: Duration,
        cache: Option<CrashDevice>,
    ) -> MidgeResult<Self> {
        let directory = tempfile::tempdir()?;
        let objects = SimulatedObjectStore::versioned(Schedule::Eager);
        let gate = Arc::new(PublicationGate::default());
        let clock = SimulatedClock::new();
        let mut builder = OpenOptions::cloud_simulated(directory.path(), "flush-retry", "db")
            .lease_clock_for_testing(Arc::new(clock.clone()))
            .object_store_for_testing(Arc::new(HeldTable {
                inner: objects.process(),
                gate: Arc::clone(&gate),
            }))
            .background_compaction_for_testing(false)
            .storage_io_timeout_for_testing(storage_io)
            .runtime_response_timeout_for_testing(runtime_response);
        if let Some(cache) = &cache {
            builder = builder.filesystem_for_testing(Arc::new(cache.fs()));
        }
        let options = builder.build()?;
        let engine = Engine::open(options.clone())?;
        let empty = selected(&objects)?;
        Ok(Self {
            engine,
            objects,
            empty,
            options,
            gate,
            clock,
            cache,
            _directory: directory,
        })
    }

    /// Whether the selected manifest is still the one that names no table.
    fn selects_no_table(&self) -> MidgeResult<bool> {
        Ok(selected(&self.objects)?.manifest == self.empty.manifest)
    }

    fn lose_lease(&self, loss: LeaseLoss) -> bool {
        let was_healthy = self.engine.is_primary_lease_healthy();
        match loss {
            LeaseLoss::CacheLock => self
                .cache
                .as_ref()
                .expect("crashable cache")
                .process_crash(),
            LeaseLoss::Expiry => self.clock.advance(Duration::from_hours(1)),
        }
        was_healthy
    }
}

impl Drop for RetryFixture {
    fn drop(&mut self) {
        // A failed assertion must not strand the real flush worker in Drop.
        self.gate.release();
    }
}

fn acknowledge_rows(engine: &Engine, cf: &ColumnFamilyHandle) -> MidgeResult<()> {
    let mut write = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    for index in 0..8 {
        write.put(
            format!("key-{index:02}").into_bytes(),
            format!("value-{index:02}").into_bytes(),
            None,
        )?;
    }
    write.commit(WriteOptions::buffered())?;
    Ok(())
}

fn assert_acknowledged_rows(engine: &Engine, cf: &ColumnFamilyHandle) -> MidgeResult<()> {
    let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
    for index in 0..8 {
        assert_eq!(
            read.get(format!("key-{index:02}").as_bytes())?,
            Some(bytes::Bytes::from(format!("value-{index:02}").into_bytes()))
        );
    }
    assert_eq!(read.get(b"not-acknowledged")?, None);
    Ok(())
}

fn abandon_accepted_flush(engine: &Engine, gate: &PublicationGate, cf: &ColumnFamilyHandle) {
    // Seed the real pipeline without assuming scheduling and SST construction
    // finish inside a short caller wait under a parallel runner.
    let submitted = engine.flush_cf_with_timeout(cf, CALLER_WAIT);
    assert!(gate.wait_for_start(), "real SST publication never entered");
    // This caller starts only after the actual worker owns a held publication.
    let caller_started = Instant::now();
    let result = engine.flush_cf_with_timeout(cf, CALLER_WAIT);
    let returned = Instant::now();
    let publications = gate.publications();
    assert!(
        publications[0].started <= caller_started && caller_started <= returned,
        "short barrier began before actual publication acceptance"
    );
    assert!(
        !publications[0].completed,
        "held publication completed without release"
    );
    assert!(
        matches!(submitted, Err(MidgeError::Timeout(_))),
        "held pipeline's initial caller unexpectedly settled: {submitted:?}"
    );
    assert!(matches!(result, Err(MidgeError::Timeout(_))), "{result:?}");
}

#[derive(Clone, Copy)]
enum LeaseLoss {
    CacheLock,
    Expiry,
}

impl LeaseLoss {
    fn device(self) -> Option<CrashDevice> {
        matches!(self, Self::CacheLock).then(CrashDevice::new)
    }
}

fn assert_terminal_flush_retry(loss: LeaseLoss) -> MidgeResult<()> {
    let mut fixture = RetryFixture::with_held_timeouts(loss)?;
    let cf = fixture.engine.get_column_family("default").unwrap();
    acknowledge_rows(&fixture.engine, &cf)?;
    abandon_accepted_flush(&fixture.engine, &fixture.gate, &cf);
    let was_healthy = fixture.lose_lease(loss);
    let (prompt, terminal, completed, held_empty) = std::thread::scope(|scope| {
        let (sender, receiver) = std::sync::mpsc::channel();
        let engine = &fixture.engine;
        let cf = &cf;
        scope.spawn(move || {
            let _ = sender.send(engine.flush_cf(cf));
        });
        let prompt = receiver.recv_timeout(HANG_BOUND);
        let completed = fixture.gate.publications()[0].completed;
        let held_empty = fixture.selects_no_table();
        // Release and join even on RED, before assertions or propagated errors.
        fixture.gate.release();
        let responded_promptly = prompt.is_ok();
        let terminal = prompt.or_else(|_| receiver.recv_timeout(WORKER_WAIT * 2));
        (responded_promptly, terminal, completed, held_empty)
    });

    assert!(
        was_healthy,
        "the selected grant must be healthy before the loss"
    );
    assert!(
        matches!(terminal, Ok(Err(MidgeError::Fenced(_)))),
        "terminal lease loss must preserve fencing: {terminal:?}"
    );
    assert!(
        prompt,
        "normal public flush waited for held publication after terminal lease loss"
    );
    assert!(!fixture.engine.is_primary_lease_healthy());
    assert!(!completed);
    assert!(held_empty?);
    let _ = fixture.engine.shutdown(WORKER_WAIT);
    assert!(
        fixture.selects_no_table()?,
        "lost lease installed accepted output into manifest authority"
    );
    Ok(())
}

fn assert_accepted_flush_fences_after_lease_loss(loss: LeaseLoss) -> MidgeResult<()> {
    let mut fixture = RetryFixture::with_held_timeouts(loss)?;
    let cf = fixture.engine.get_column_family("default").unwrap();
    acknowledge_rows(&fixture.engine, &cf)?;
    let (accepted, was_healthy, prompt, terminal, completed, held_empty) =
        std::thread::scope(|scope| {
            let (sender, receiver) = std::sync::mpsc::channel();
            let engine = &fixture.engine;
            let cf = &cf;
            scope.spawn(move || {
                let _ = sender.send(engine.flush_cf(cf));
            });
            // This real write starts only after the healthy barrier is registered.
            let accepted = fixture.gate.wait_for_start();
            let was_healthy = accepted && fixture.lose_lease(loss);
            let prompt = receiver.recv_timeout(HANG_BOUND);
            let completed = fixture
                .gate
                .publications()
                .first()
                .is_some_and(|publication| publication.completed);
            let held_empty = fixture.selects_no_table();
            // The scoped public call always joins after release, including RED.
            fixture.gate.release();
            let responded_promptly = prompt.is_ok();
            let terminal = prompt.or_else(|_| receiver.recv_timeout(WORKER_WAIT * 2));
            (
                accepted,
                was_healthy,
                responded_promptly,
                terminal,
                completed,
                held_empty,
            )
        });

    assert!(
        accepted,
        "healthy public flush never entered real publication"
    );
    assert!(
        was_healthy,
        "accepted barrier did not retain a healthy lease"
    );
    assert!(
        matches!(terminal, Ok(Err(MidgeError::Fenced(_)))),
        "accepted caller must preserve terminal fencing: {terminal:?}"
    );
    assert!(
        prompt,
        "already accepted public flush waited for held publication after terminal lease loss"
    );
    assert!(!fixture.engine.is_primary_lease_healthy());
    assert!(!completed);
    assert!(held_empty?);
    let _ = fixture.engine.shutdown(WORKER_WAIT);
    assert!(
        fixture.selects_no_table()?,
        "lost lease installed accepted output into manifest authority"
    );
    Ok(())
}

fn assert_empty_flush_fences_after_lease_loss(loss: LeaseLoss) -> MidgeResult<()> {
    let mut fixture = RetryFixture::with_timeouts(WORKER_WAIT, WORKER_WAIT * 2, loss.device())?;
    let cf = fixture.engine.get_column_family("default").unwrap();
    fixture.engine.flush_cf(&cf)?;
    assert!(fixture.engine.is_primary_lease_healthy());
    assert!(fixture.gate.publications().is_empty());
    assert!(fixture.selects_no_table()?);

    let was_healthy = fixture.lose_lease(loss);
    let result = fixture.engine.flush_cf(&cf);

    assert!(
        was_healthy,
        "empty barrier must initially have a healthy lease"
    );
    assert!(
        matches!(result, Err(MidgeError::Fenced(_))),
        "empty frontier success must not hide terminal lease loss: {result:?}"
    );
    assert!(!fixture.engine.is_primary_lease_healthy());
    assert!(fixture.gate.publications().is_empty());
    assert!(fixture.selects_no_table()?);
    let _ = fixture.engine.shutdown(WORKER_WAIT);
    assert!(fixture.gate.publications().is_empty());
    assert!(fixture.selects_no_table()?);
    Ok(())
}

#[test]
fn should_fence_flush_retry_when_the_private_cache_loses_its_lock() -> MidgeResult<()> {
    // Arrange: an accepted CloudAsync flush remains genuinely held.
    // Act: its private-cache lock is lost before normal retry.
    // Assert: no waiter timeout, premature publication, or manifest authority.
    assert_terminal_flush_retry(LeaseLoss::CacheLock)
}

#[test]
fn should_fence_flush_retry_when_the_selected_grant_expires() -> MidgeResult<()> {
    // Arrange: accepted publication is held in the provider.
    // Act: the grant expires while the publication remains blocked.
    // Assert: normal public retry discovers terminal expiry before waiting.
    assert_terminal_flush_retry(LeaseLoss::Expiry)
}

#[test]
fn should_fence_accepted_flush_when_the_private_cache_loses_its_lock() -> MidgeResult<()> {
    // Arrange: an ordinary public barrier enters real publication while healthy.
    // Act: its private-cache lock is lost while the accepted worker stays held.
    // Assert: the existing caller receives Fenced before release, preserving ownership.
    assert_accepted_flush_fences_after_lease_loss(LeaseLoss::CacheLock)
}

#[test]
fn should_fence_accepted_flush_when_the_selected_grant_expires() -> MidgeResult<()> {
    // Arrange: a healthy ordinary public barrier owns a held real publication.
    // Act: expire the grant without unblocking the provider.
    // Assert: the existing caller discovers expiry without a retry or worker completion.
    assert_accepted_flush_fences_after_lease_loss(LeaseLoss::Expiry)
}

#[test]
fn should_fence_empty_flush_when_the_private_cache_loses_its_lock() -> MidgeResult<()> {
    // Arrange: a genuinely healthy empty public flush succeeds without an SST.
    // Act: lose the lock guarding the writer's private cache.
    // Assert: another empty public flush returns Fenced without publication.
    assert_empty_flush_fences_after_lease_loss(LeaseLoss::CacheLock)
}

#[test]
fn should_fence_empty_flush_when_the_selected_grant_expires() -> MidgeResult<()> {
    // Arrange: a healthy empty public flush succeeds without immutable work.
    // Act: expire the grant before publishing any table.
    // Assert: empty-frontier success cannot bypass fencing or create an SST.
    assert_empty_flush_fences_after_lease_loss(LeaseLoss::Expiry)
}

fn write_row(engine: &Engine, cf: &ColumnFamilyHandle, key: &[u8]) -> MidgeResult<()> {
    let mut write = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    write.put(key.to_vec(), b"value".to_vec(), None)?;
    write.commit(WriteOptions::buffered())?;
    Ok(())
}

/// Freeze two generations of `cf`: the first is held in its SST upload, the
/// second is queued behind it.
fn queue_second_generation(fixture: &RetryFixture, cf: &ColumnFamilyHandle) -> MidgeResult<()> {
    for key in [b"first".as_slice(), b"second".as_slice()] {
        write_row(&fixture.engine, cf, key)?;
        let flushed = fixture.engine.flush_cf_with_timeout(cf, CALLER_WAIT);
        assert!(
            matches!(flushed, Err(MidgeError::Timeout(_))),
            "{flushed:?}"
        );
        assert!(fixture.gate.wait_for_start());
    }
    Ok(())
}

#[test]
fn should_keep_flushing_others_when_queued_generation_finished_before_the_drop() -> MidgeResult<()>
{
    // Arrange: the control for the drop test below.
    let fixture = RetryFixture::new()?;
    let victim = fixture.engine.create_column_family("victim")?;
    let bystander = fixture.engine.create_column_family("bystander")?;
    queue_second_generation(&fixture, &victim)?;

    // Act
    fixture.gate.release();
    let flushed = fixture.engine.flush_cf(&victim);
    let dropped = fixture.engine.drop_column_family(victim.id());
    write_row(&fixture.engine, &bystander, b"later")?;
    let other = fixture.engine.flush_cf(&bystander);

    // Assert
    assert!(
        flushed.is_ok() && dropped.is_ok() && other.is_ok(),
        "flush {flushed:?}; drop {dropped:?}; other family {other:?}"
    );
    Ok(())
}

#[test]
fn should_keep_flushing_others_when_the_drop_waits_for_a_queued_generation() -> MidgeResult<()> {
    // Arrange
    let fixture = RetryFixture::new()?;
    let victim = fixture.engine.create_column_family("victim")?;
    let bystander = fixture.engine.create_column_family("bystander")?;
    queue_second_generation(&fixture, &victim)?;

    // Act: storage is healthy again as soon as the drop waits.
    let dropped = std::thread::scope(|scope| {
        let drop = scope.spawn(|| fixture.engine.drop_column_family(victim.id()));
        std::thread::sleep(CALLER_WAIT);
        fixture.gate.release();
        drop.join().expect("drop caller")
    });
    write_row(&fixture.engine, &bystander, b"later")?;
    let other = fixture.engine.flush_cf(&bystander);

    // Assert
    assert!(
        dropped.is_ok() && other.is_ok(),
        "drop {dropped:?}; other family {other:?}"
    );
    Ok(())
}

fn assert_one_publication(
    engine: &Engine,
    objects: &SimulatedObjectStore,
    gate: &PublicationGate,
) -> MidgeResult<()> {
    let publications = gate.publications();
    assert_eq!(publications.len(), 1, "retry duplicated SST publication");
    let publication = &publications[0];
    assert!(publication.completed);
    assert!(publication.if_absent);
    let bytes = objects.object(&publication.key).expect("published table");
    assert_eq!(u64::try_from(bytes.len()).unwrap(), publication.len);
    assert_eq!(crc32c::crc32c(&bytes), publication.crc32c);
    assert_eq!(objects.stored_bytes_under("sst/"), publication.len);
    let verified = engine.storage_verifier().verify_storage(WORKER_WAIT)?;
    assert_eq!(verified.manifest_files_verified, 1);
    assert_eq!(verified.sst_files_verified, 1);
    Ok(())
}

#[test]
fn should_complete_one_cloud_flush_when_abandoned_barrier_callers_retry() -> MidgeResult<()> {
    // Arrange
    let mut fixture = RetryFixture::new()?;
    let RetryFixture {
        engine,
        objects,
        empty,
        options,
        gate,
        ..
    } = &mut fixture;
    let cf = engine.get_column_family("default").unwrap();
    acknowledge_rows(engine, &cf)?;

    // Act: abandoning three response routes must leave the accepted job intact.
    abandon_accepted_flush(engine, gate, &cf);
    let second = engine.flush_cf_with_timeout(&cf, CALLER_WAIT);
    assert!(matches!(second, Err(MidgeError::Timeout(_))), "{second:?}");
    assert!(engine.is_primary_lease_healthy());
    assert_eq!(gate.publications().len(), 1);
    assert_eq!(selected(objects)?.manifest, empty.manifest);
    assert_acknowledged_rows(engine, &cf)?;
    gate.release();
    engine.flush_cf(&cf)?;
    engine.flush_cf(&cf)?;

    // Assert: retries converge on the same immutable table through reopen.
    assert_ne!(selected(objects)?.manifest, empty.manifest);
    assert_one_publication(engine, objects, gate)?;
    assert_acknowledged_rows(engine, &cf)?;
    assert!(engine.is_primary_lease_healthy());
    engine.shutdown(WORKER_WAIT)?;
    let mut reopened = Engine::open(options.clone())?;
    let reopened_cf = reopened.get_column_family("default").unwrap();
    assert_acknowledged_rows(&reopened, &reopened_cf)?;
    reopened.flush_cf(&reopened_cf)?;
    assert_one_publication(&reopened, objects, gate)?;
    reopened.shutdown(WORKER_WAIT)
}
