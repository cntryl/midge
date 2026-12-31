//! Lease control for campaigns (#835): a test takes a lease over by advancing
//! the lease clock a process reads, never by rewriting the lease document,
//! and the next holder acquires the next epoch through the normal path.

use cntryl_midge::__internal::io::Fs;
use cntryl_midge::__internal::simulation::{
    CrashDevice, Schedule, SimulatedClock, SimulatedObjectStore,
};
use cntryl_midge::__internal::startup::{StartupEvent, StartupObserver};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, MidgeError, OpenOptions, TransactionMode,
    WriteOptions,
};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Long enough that no lease expires by itself while a test runs; cloud
/// leases need two thirds of it to exceed the provider write margin.
const LEASE_TTL: Duration = Duration::from_secs(30);
/// Past the TTL and the default skew allowance, half the TTL.
const PAST_EXPIRY: Duration = Duration::from_secs(46);
/// Past the TTL but within the default skew allowance, with seconds to spare
/// for the real time a test takes.
const SHORT_OF_EXPIRY: Duration = Duration::from_secs(40);

#[derive(Debug, Clone, Copy)]
enum Mode {
    Local,
    SimulatedCloud,
    ProviderCloud,
}

/// The epoch each open acquired.
#[derive(Debug, Default)]
struct Epoch(AtomicU64);

impl StartupObserver for Epoch {
    fn observe(&self, event: StartupEvent) {
        if let StartupEvent::LeaseAcquired { epoch } = event {
            self.0.store(epoch, Ordering::SeqCst);
        }
    }
}

/// One process: its cache device, its view of the shared store, its lease
/// clock, and what it observed.
struct Process {
    device: CrashDevice,
    store: SimulatedObjectStore,
    clock: SimulatedClock,
    epoch: Arc<Epoch>,
    lost_lease: Arc<AtomicBool>,
}

impl Process {
    fn new(device: CrashDevice, store: &SimulatedObjectStore, clock: SimulatedClock) -> Self {
        Self {
            device,
            store: store.process(),
            clock,
            epoch: Arc::default(),
            lost_lease: Arc::default(),
        }
    }

    /// The process dies: it reaches neither its cache nor the store again.
    fn crash(&self) {
        self.device.process_crash();
        self.store.process_crash();
    }

    fn options(&self, mode: Mode, named: &Path) -> OpenOptions {
        self.builder(mode, named).build().expect("open options")
    }

    fn builder(&self, mode: Mode, named: &Path) -> cntryl_midge::OpenOptionsBuilder {
        let builder = match mode {
            Mode::Local => OpenOptions::local(named),
            Mode::SimulatedCloud => OpenOptions::cloud_simulated(named, "bucket", "lease"),
            Mode::ProviderCloud => OpenOptions::cloud(
                named,
                CloudStorageLocation::new(
                    CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
                    "lease/",
                ),
            ),
        };
        let builder = match mode {
            Mode::Local => builder,
            Mode::SimulatedCloud | Mode::ProviderCloud => {
                builder.object_store_for_testing(Arc::new(self.store.clone()))
            }
        };
        let root: Arc<dyn Fs> = Arc::new(self.device.fs());
        let lost_lease = Arc::clone(&self.lost_lease);
        builder
            .background_compaction(false)
            .lease_ttl(LEASE_TTL)
            .lease_clock_for_testing(Arc::new(self.clock.clone()))
            .startup_observer_for_testing(self.epoch.clone())
            .on_lease_loss(move || lost_lease.store(true, Ordering::SeqCst))
            .filesystem_for_testing(root)
    }

    fn epoch(&self) -> u64 {
        self.epoch.0.load(Ordering::SeqCst)
    }
}

impl Mode {
    /// A write that survives a process crash.
    fn durable(self) -> WriteOptions {
        match self {
            Self::Local => WriteOptions::sync(),
            Self::SimulatedCloud | Self::ProviderCloud => WriteOptions::cloud_strict(),
        }
    }
}

fn put(engine: &Engine, key: &[u8], options: WriteOptions) -> Result<(), MidgeError> {
    let cf = engine.get_column_family("default").expect("default");
    let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    tx.put(key.to_vec(), b"v".to_vec(), None)?;
    tx.commit(options)
}

fn get(engine: &Engine, key: &[u8]) -> Option<Vec<u8>> {
    let cf = engine.get_column_family("default").expect("default");
    let tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("read");
    tx.get(key).expect("get").map(|value| value.to_vec())
}

/// What a restart after a process crash observed.
struct Takeover {
    first_epoch: u64,
    restarted: Result<(u64, Option<Vec<u8>>), MidgeError>,
    waited: Duration,
}

/// Crash a holder, advance the restarted process's lease clock by
/// `advance`, and reopen.
fn restart_after_crash(mode: Mode, advance: Duration) -> Takeover {
    let named = tempfile::tempdir().expect("named directory");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let first = Process::new(CrashDevice::new(), &store, SimulatedClock::new());
    let engine = Engine::open(first.options(mode, named.path())).expect("first open");
    put(&engine, b"k", mode.durable()).expect("put");
    first.crash();
    drop(engine);
    let restarted = Process::new(first.device.clone(), &store, first.clock.clone());
    restarted.clock.advance(advance);
    let started = Instant::now();
    let reopened = Engine::open(restarted.options(mode, named.path()));
    let waited = started.elapsed();
    if reopened.is_err() {
        assert_eq!(restarted.epoch(), 0, "a refused takeover obtained a lease");
    }
    Takeover {
        first_epoch: first.epoch(),
        restarted: reopened.map(|mut engine| {
            let value = get(&engine, b"k");
            engine
                .shutdown(Duration::from_secs(10))
                .expect("shutdown restarted engine");
            (restarted.epoch(), value)
        }),
        waited,
    }
}

fn assert_taken_over_without_waiting(takeover: &Takeover) {
    let (epoch, value) = takeover
        .restarted
        .as_ref()
        .expect("the restarted process takes the lease over");
    assert_eq!(*epoch, takeover.first_epoch + 1);
    assert_eq!(value.as_deref(), Some(b"v".as_slice()));
    assert!(
        takeover.waited < LEASE_TTL / 3,
        "the takeover waited {:?}",
        takeover.waited
    );
}

#[test]
fn should_take_over_crashed_local_holder_without_waiting_when_lease_clock_advances() {
    // Arrange
    let mode = Mode::Local;

    // Act
    let takeover = restart_after_crash(mode, PAST_EXPIRY);

    // Assert
    assert_taken_over_without_waiting(&takeover);
}

#[test]
fn should_take_over_crashed_simulated_cloud_holder_without_waiting_when_lease_clock_advances() {
    // Arrange
    let mode = Mode::SimulatedCloud;

    // Act
    let takeover = restart_after_crash(mode, PAST_EXPIRY);

    // Assert
    assert_taken_over_without_waiting(&takeover);
}

#[test]
fn should_take_over_crashed_provider_holder_without_waiting_when_lease_clock_advances() {
    // Arrange
    let mode = Mode::ProviderCloud;

    // Act
    let takeover = restart_after_crash(mode, PAST_EXPIRY);

    // Assert
    assert_taken_over_without_waiting(&takeover);
}

#[test]
fn should_refuse_crashed_holder_lease_when_lease_clock_stops_short_of_expiry() {
    // Arrange: past the TTL but inside the skew allowance, the dead holder's
    // lease still stands.
    let modes = [Mode::Local, Mode::SimulatedCloud, Mode::ProviderCloud];

    // Act
    let takeovers: Vec<_> = modes
        .iter()
        .map(|mode| (mode, restart_after_crash(*mode, SHORT_OF_EXPIRY)))
        .collect();

    // Assert
    for (mode, takeover) in takeovers {
        assert!(
            matches!(takeover.restarted, Err(MidgeError::LeaseHeld(_))),
            "{mode:?}: {:?}",
            takeover.restarted.as_ref().map(|(epoch, _)| epoch)
        );
    }
}

#[test]
fn should_not_signal_lease_loss_when_a_cloud_writer_releases_cleanly() {
    // Arrange
    let named = tempfile::tempdir().unwrap();
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let holder = Process::new(CrashDevice::new(), &store, SimulatedClock::new());
    let mut engine = Engine::open(holder.options(Mode::ProviderCloud, named.path())).unwrap();
    put(&engine, b"before", WriteOptions::cloud_strict()).unwrap();

    // Act
    engine.shutdown(Duration::from_secs(10)).unwrap();
    drop(engine);

    // Assert
    assert!(!holder.lost_lease.load(Ordering::SeqCst));
    let next = Process::new(CrashDevice::new(), &store, holder.clock.fork());
    let successor = Engine::open(next.options(Mode::ProviderCloud, named.path())).unwrap();
    assert_eq!(next.epoch(), holder.epoch() + 1);
    assert_eq!(get(&successor, b"before").as_deref(), Some(b"v".as_slice()));
}

#[test]
fn should_fence_running_holder_when_a_process_with_a_later_clock_takes_over() {
    // Arrange: two hosts share the provider store, each with its own cache;
    // the second host's clock runs past the first holder's expiry.
    let named = tempfile::tempdir().expect("named directory");
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let old = Process::new(CrashDevice::new(), &store, SimulatedClock::new());
    let engine =
        Engine::open(old.options(Mode::ProviderCloud, named.path())).expect("old holder opens");
    put(&engine, b"before", WriteOptions::cloud_async()).expect("old holder writes");
    let competitor = Process::new(CrashDevice::new(), &store, old.clock.fork());
    competitor.clock.advance(PAST_EXPIRY);

    // Act: the competitor takes over while the old holder still runs.
    let mut successor = Engine::open(competitor.options(Mode::ProviderCloud, named.path()))
        .expect("competitor takes over");
    let deadline = Instant::now() + LEASE_TTL;
    while !old.lost_lease.load(Ordering::SeqCst) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    let after_loss = put(&engine, b"after", WriteOptions::cloud_async());

    // Assert
    assert_eq!(competitor.epoch(), old.epoch() + 1);
    assert!(
        old.lost_lease.load(Ordering::SeqCst),
        "the old holder's renewal was not fenced"
    );
    assert!(
        matches!(after_loss, Err(MidgeError::Fenced(_))),
        "a fenced holder must report its stale authority: {after_loss:?}"
    );
    put(&successor, b"successor", WriteOptions::cloud_strict())
        .expect("successor remains writable");
    assert_eq!(
        get(&successor, b"after"),
        None,
        "rejected predecessor write must remain absent"
    );
    assert_eq!(get(&successor, b"successor"), Some(b"v".to_vec()));
    successor
        .shutdown(Duration::from_secs(10))
        .expect("successor shutdown");
}

#[test]
fn should_report_retired_when_writer_loses_its_lease_outside_a_handoff() {
    // Arrange
    let named = tempfile::tempdir().unwrap();
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let owner = Process::new(CrashDevice::new(), &store, SimulatedClock::new());
    let rival = Process::new(CrashDevice::new(), &store, owner.clock.fork());
    let (observer, states) = std::sync::mpsc::sync_channel(4);
    let (tx, loss) = std::sync::mpsc::sync_channel(1);
    let opts = owner
        .builder(Mode::ProviderCloud, named.path())
        .writer_handoff(cntryl_midge::WriterHandoffConfig::new(1).state_observer(observer))
        .on_lease_loss(move || {
            let _ = tx.try_send(());
        })
        .build()
        .unwrap();
    let engine = Engine::open(opts).unwrap();
    assert_eq!(
        states.try_recv().unwrap().state,
        cntryl_midge::WriterState::Serving
    );

    // Act
    rival.clock.advance(PAST_EXPIRY);
    let next = Engine::open(rival.options(Mode::ProviderCloud, named.path())).unwrap();
    assert_eq!(rival.epoch(), owner.epoch() + 1);
    loss.recv_timeout(LEASE_TTL)
        .expect("owner detects the competing writer");

    // Assert
    assert!(!engine.is_primary_lease_healthy());
    assert!(matches!(
        put(&engine, b"fenced", WriteOptions::cloud_async()),
        Err(MidgeError::Fenced(_))
    ));
    assert_eq!(engine.writer_state(), cntryl_midge::WriterState::Retired);
    assert_eq!(
        states.try_recv().unwrap().state,
        cntryl_midge::WriterState::Retired
    );
    assert!(loss.try_recv().is_err(), "duplicate lease-loss callback");
    assert_eq!(get(&next, b"fenced"), None);
}

fn handoff_options(
    process: &Process,
    named: &Path,
    generation: u64,
) -> cntryl_midge::OpenOptionsBuilder {
    process
        .builder(Mode::ProviderCloud, named)
        .writer_handoff(cntryl_midge::WriterHandoffConfig::new(generation))
}

fn incumbent_and_stale_cache(named: &Path, store: &SimulatedObjectStore) -> (Engine, Process) {
    let first = Process::new(CrashDevice::new(), store, SimulatedClock::new());
    let original = Engine::open(handoff_options(&first, named, 1).build().unwrap()).unwrap();
    put(&original, b"old tail", WriteOptions::cloud_async()).unwrap();
    first.crash();
    drop(original);
    let live = Process::new(CrashDevice::new(), store, first.clock.fork());
    live.clock.advance(PAST_EXPIRY);
    let incumbent = Engine::open(handoff_options(&live, named, 2).build().unwrap()).unwrap();
    let other = incumbent.create_column_family("second").unwrap();
    let mut tx = incumbent
        .begin_tx(other.id(), TransactionMode::ReadWrite)
        .unwrap();
    tx.put(b"live".to_vec(), b"present".to_vec(), None).unwrap();
    tx.commit(WriteOptions::best_effort()).unwrap();
    assert_eq!(get(&incumbent, b"old tail"), None);
    let back = Process::new(first.device.clone(), store, live.clock.fork());
    (incumbent, back)
}

fn retry_with_fresh_cache(named: &Path, store: &SimulatedObjectStore, stale: &Process) -> Process {
    let files = stale.device.files();
    assert!(files.keys().any(|name| name.starts_with("WAL-")));
    let rejected = Engine::prepare_replacement(
        handoff_options(stale, named, 3).build().unwrap(),
        Duration::from_secs(10),
    );
    assert!(
        matches!(rejected, Err(MidgeError::LeaseHeld(message)) if message.contains("fresh private cache"))
    );
    assert_eq!(
        stale.device.files(),
        files,
        "a refused replacement changed the stale cache"
    );
    Process::new(CrashDevice::new(), store, stale.clock.fork())
}

#[test]
fn should_keep_the_incumbents_absent_key_absent_when_retrying_a_rejected_precrash_cache() {
    // Arrange
    let named = tempfile::tempdir().unwrap();
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let (_incumbent, stale) = incumbent_and_stale_cache(named.path(), &store);

    // Act
    let back = retry_with_fresh_cache(named.path(), &store, &stale);
    let replacement = Engine::prepare_replacement(
        handoff_options(&back, named.path(), 3).build().unwrap(),
        Duration::from_secs(10),
    )
    .unwrap();
    let mut next = replacement.promote(Duration::from_secs(10)).unwrap();

    // Assert
    let verify = |engine: &Engine| {
        assert_eq!(get(engine, b"old tail"), None);
        let other = engine.get_column_family("second").unwrap();
        let read = engine
            .begin_tx(other.id(), TransactionMode::ReadOnly)
            .unwrap();
        assert_eq!(
            read.get(b"live").unwrap().as_deref(),
            Some(b"present".as_slice())
        );
    };
    verify(&next);
    put(&next, b"successor", WriteOptions::cloud_strict()).unwrap();
    next.shutdown(Duration::from_secs(10)).unwrap();
    let fresh = Process::new(CrashDevice::new(), &store, back.clock.fork());
    let reopened = Engine::open(handoff_options(&fresh, named.path(), 3).build().unwrap()).unwrap();
    verify(&reopened);
    assert_eq!(
        get(&reopened, b"successor").as_deref(),
        Some(b"v".as_slice())
    );
}

#[test]
fn should_exclude_stale_wal_when_assigned_replacement_crashes_before_recovery() {
    struct CrashOnAcquire(Arc<Process>);
    impl std::fmt::Debug for CrashOnAcquire {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_tuple("CrashOnAcquire")
                .field(&self.0.epoch)
                .finish()
        }
    }
    impl StartupObserver for CrashOnAcquire {
        fn observe(&self, event: StartupEvent) {
            if let StartupEvent::LeaseAcquired { epoch } = event {
                self.0.epoch.0.store(epoch, Ordering::SeqCst);
                self.0.crash();
            }
        }
    }

    // Arrange
    let named = tempfile::tempdir().unwrap();
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let (_incumbent, stale) = incumbent_and_stale_cache(named.path(), &store);
    let back = Arc::new(retry_with_fresh_cache(named.path(), &store, &stale));
    let opts = handoff_options(&back, named.path(), 3)
        .startup_observer_for_testing(Arc::new(CrashOnAcquire(Arc::clone(&back))))
        .build()
        .unwrap();
    let replacement = Engine::prepare_replacement(opts, Duration::from_secs(10)).unwrap();

    // Act
    let promoted = replacement.promote(Duration::from_secs(10)).map(drop);
    assert!(promoted.is_err());
    assert!(
        back.epoch() >= 3,
        "the replacement never acquired the assignment: {promoted:?}"
    );
    let restart = Process::new(back.device.clone(), &store, back.clock.fork());
    restart.clock.advance(PAST_EXPIRY);
    let recovered = Engine::open(restart.options(Mode::ProviderCloud, named.path())).unwrap();

    // Assert
    assert_eq!(get(&recovered, b"old tail"), None);
    let other = recovered.get_column_family("second").unwrap();
    let read = recovered
        .begin_tx(other.id(), TransactionMode::ReadOnly)
        .unwrap();
    assert_eq!(
        read.get(b"live").unwrap().as_deref(),
        Some(b"present".as_slice())
    );
    drop(read);
    put(&recovered, b"post-recovery", WriteOptions::cloud_async()).unwrap();
    restart.crash();
    drop(recovered);
    let again = Process::new(restart.device.clone(), &store, restart.clock.fork());
    again.clock.advance(PAST_EXPIRY);
    let reopened = Engine::open(again.options(Mode::ProviderCloud, named.path())).unwrap();
    assert_eq!(
        get(&reopened, b"post-recovery").as_deref(),
        Some(b"v".as_slice())
    );
}

/// Startup holds the lease this long after acquiring it, as it does while it
/// reads a large history again. A second writer tries to open meanwhile.
#[derive(Debug)]
struct SlowActivation {
    path: std::path::PathBuf,
    contender: std::sync::Mutex<Option<MidgeError>>,
}

impl StartupObserver for SlowActivation {
    fn observe(&self, event: StartupEvent) {
        if matches!(event, StartupEvent::LeaseAcquired { .. }) {
            std::thread::sleep(SHORT_TTL * 3);
            let contender = OpenOptions::local(&self.path)
                .build()
                .and_then(Engine::open);
            *self.contender.lock().unwrap() = contender.err();
        }
    }
}

const SHORT_TTL: Duration = Duration::from_secs(1);

#[test]
fn should_open_when_local_verification_outlasts_the_lease_ttl() {
    // Arrange
    let directory = tempfile::tempdir().expect("database directory");
    let mut seeded = Engine::open(OpenOptions::local(directory.path()).build().unwrap())
        .expect("seed the database");
    put(&seeded, b"k", WriteOptions::sync()).expect("put");
    seeded.shutdown(Duration::from_secs(5)).expect("shutdown");
    let slow = std::sync::Arc::new(SlowActivation {
        path: directory.path().to_path_buf(),
        contender: std::sync::Mutex::default(),
    });
    let options = OpenOptions::local(directory.path())
        .lease_ttl(SHORT_TTL)
        .startup_observer_for_testing(slow.clone())
        .build()
        .unwrap();

    // Act
    let opened = Engine::open(options);

    // Assert
    let mut engine = opened.expect("the lease must be renewed during startup");
    put(&engine, b"later", WriteOptions::sync()).expect("the writer still owns its lease");
    let contender = slow.contender.lock().unwrap().take();
    assert!(
        matches!(contender, Some(MidgeError::LeaseHeld(_))),
        "{contender:?}"
    );
    engine.shutdown(Duration::from_secs(5)).expect("shutdown");
}
