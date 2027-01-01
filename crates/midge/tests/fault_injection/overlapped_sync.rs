//! Buffered commits keep flowing while a batched WAL sync runs (#1554), and
//! ROOT still names only the exact prefix that the sync covered.
use cntryl_midge::__internal::simulation::{CrashDevice, SimulatedClock};
use cntryl_midge::{
    Engine, MidgeResult, OpenOptions, TransactionMode, WriteOptions, WriterHandoffConfig,
};
use crossbeam::channel::{bounded, unbounded, Receiver, Sender};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const BARRIER: &str = "midge::wal::before_physical_sync";
const ROOT_REPLACE: &str = "midge::selection::before_root_replace";
/// Keeps a lease renewal from landing inside a held sync.
const LEASE_TTL: Duration = Duration::from_secs(600);
const WAIT: Duration = Duration::from_secs(10);
/// Above the default 64 KiB batch threshold, so one commit makes a sync due.
const VALUE_BYTES: usize = 96 * 1024;

/// Stops every thread that reaches a failpoint until the test lets it pass.
/// Dropping the hold lets all of them go.
struct Hold {
    point: &'static str,
    entered: Receiver<()>,
    pass: Option<Sender<()>>,
}

impl Hold {
    fn at(point: &'static str) -> Self {
        let (report, entered) = unbounded();
        let (pass, held) = unbounded::<()>();
        fail::cfg_callback(point, move || {
            let _ = report.send(());
            let _ = held.recv_timeout(Duration::from_mins(1));
        })
        .expect("configure hold");
        Self {
            point,
            entered,
            pass: Some(pass),
        }
    }

    fn wait_until_held(&self) {
        self.entered
            .recv_timeout(WAIT)
            .unwrap_or_else(|_| panic!("no thread reached {}", self.point));
    }

    fn pass_one(&self) {
        self.pass
            .as_ref()
            .expect("hold is active")
            .send(())
            .expect("hold callback is configured");
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.pass = None;
        fail::remove(self.point);
    }
}

struct Failpoints {
    _scenario: fail::FailScenario<'static>,
    _gate: cntryl_midge_core::failpoints::TestFailpointGuard,
}

fn failpoints() -> Failpoints {
    let gate = cntryl_midge_core::failpoints::test_failpoint_guard();
    Failpoints {
        _scenario: fail::FailScenario::setup(),
        _gate: gate,
    }
}

struct Database {
    directory: tempfile::TempDir,
    device: CrashDevice,
    clock: SimulatedClock,
}

impl Database {
    fn new() -> Self {
        Self {
            directory: tempfile::tempdir().expect("database directory"),
            device: CrashDevice::new(),
            clock: SimulatedClock::new(),
        }
    }

    fn open_on(path: &Path, device: &CrashDevice, clock: &SimulatedClock) -> Engine {
        Engine::open(
            OpenOptions::local(path)
                .background_compaction(false)
                .lease_ttl(LEASE_TTL)
                .lease_clock_skew_tolerance(Duration::ZERO)
                .lease_clock_for_testing(Arc::new(clock.clone()))
                .filesystem_for_testing(Arc::new(device.fs()))
                .build()
                .expect("crash-device options"),
        )
        .expect("open database")
    }

    fn open(&self) -> Engine {
        Self::open_on(self.directory.path(), &self.device, &self.clock)
    }

    /// The disk as a power loss at this instant would leave it.
    fn power_loss(&self, seed: Option<u64>) -> CrashDevice {
        let image = self.device.fork();
        match seed {
            Some(seed) => image.power_loss(seed),
            // Nothing that was not synced survives.
            None => image.power_loss_with(|_| 0),
        }
        image
    }

    /// Reopen a crash image after its writer's lease has expired.
    fn recovered_keys(&self, image: &CrashDevice, keys: &[&str]) -> Vec<String> {
        let clock = self.clock.fork();
        clock.advance(LEASE_TTL * 2);
        let engine = Self::open_on(self.directory.path(), image, &clock);
        let family = engine.get_column_family("default").expect("default").id();
        let read = engine
            .begin_tx(family, TransactionMode::ReadOnly)
            .expect("begin read");
        keys.iter()
            .filter(|key| read.get(key.as_bytes()).expect("get").is_some())
            .map(ToString::to_string)
            .collect()
    }
}

fn commit(engine: &Engine, key: &str, bytes: usize, options: WriteOptions) -> MidgeResult<()> {
    let family = engine.get_column_family("default").expect("default").id();
    let mut transaction = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    transaction.put(key.as_bytes().to_vec(), vec![7; bytes], None)?;
    transaction.commit(options)
}

fn buffered(engine: &Engine, key: &str) -> MidgeResult<()> {
    commit(engine, key, VALUE_BYTES, WriteOptions::buffered())
}

/// Commit on another thread and report each acknowledgement, so that a
/// blocked commit fails the test instead of hanging it.
fn commit_in_background<'scope>(
    threads: &'scope std::thread::Scope<'scope, '_>,
    engine: &'scope Engine,
    keys: &'scope [&'scope str],
) -> Receiver<MidgeResult<()>> {
    let (acknowledge, acknowledged) = bounded(keys.len());
    threads.spawn(move || {
        for key in keys {
            let _ = acknowledge.send(buffered(engine, key));
        }
    });
    acknowledged
}

fn expect_acknowledged(acknowledged: &Receiver<MidgeResult<()>>, count: usize) {
    for index in 0..count {
        acknowledged
            .recv_timeout(WAIT)
            .unwrap_or_else(|_| panic!("commit {index} was not acknowledged during the held sync"))
            .expect("buffered commit");
    }
}

#[test]
fn should_commit_buffered_writes_while_a_batched_sync_is_held() {
    for point in [BARRIER, ROOT_REPLACE] {
        // Arrange
        let _failpoints = failpoints();
        let database = Database::new();
        let engine = database.open();

        std::thread::scope(|threads| {
            let hold = Hold::at(point);
            buffered(&engine, "first").expect("first commit");
            hold.wait_until_held();

            // Act
            let acknowledged = commit_in_background(threads, &engine, &["second", "third"]);

            // Assert: both finish while the first sync is still held.
            expect_acknowledged(&acknowledged, 2);
        });
    }
}

#[test]
fn should_keep_accepting_every_writer_when_a_batched_sync_is_held() {
    // Arrange
    let _failpoints = failpoints();
    let database = Database::new();
    let engine = database.open();

    std::thread::scope(|threads| {
        let hold = Hold::at(BARRIER);
        buffered(&engine, "first").expect("first commit");
        hold.wait_until_held();
        // Act
        let (acknowledge, acknowledged) = unbounded();
        for writer in 0..8 {
            let (engine, acknowledge) = (&engine, acknowledge.clone());
            threads.spawn(move || {
                for round in 0..3 {
                    let key = format!("writer-{writer}-{round}");
                    let _ = acknowledge.send(buffered(engine, &key));
                }
            });
        }

        // Assert: every commit finishes while the sync is still held.
        expect_acknowledged(&acknowledged, 24);
    });
}

#[test]
fn should_wait_for_the_held_sync_when_unsynced_bytes_reach_the_cap() {
    // Arrange
    const MIB: usize = 1024 * 1024;
    let _failpoints = failpoints();
    let database = Database::new();
    let engine = database.open();

    std::thread::scope(|threads| {
        let hold = Hold::at(BARRIER);
        buffered(&engine, "first").expect("first commit");
        hold.wait_until_held();
        let (acknowledge, acknowledged) = unbounded();
        let writer = &engine;
        threads.spawn(move || {
            for round in 0..8 {
                let key = format!("large-{round}");
                let result = commit(writer, &key, MIB, WriteOptions::buffered());
                let _ = acknowledge.send(result);
            }
        });

        // Act
        expect_acknowledged(&acknowledged, 4);
        let beyond_cap = acknowledged.recv_timeout(Duration::from_millis(500));
        drop(hold);

        // Assert
        assert!(beyond_cap.is_err(), "a commit passed the unsynced cap");
        expect_acknowledged(&acknowledged, 4);
    });
}

#[test]
fn should_recover_a_selected_prefix_when_power_fails_with_appends_past_the_in_flight_sync() {
    // Arrange
    let _failpoints = failpoints();
    let database = Database::new();
    let engine = database.open();
    commit(&engine, "seed", 8, WriteOptions::sync()).expect("seed");

    let image = std::thread::scope(|threads| {
        let hold = Hold::at(ROOT_REPLACE);
        buffered(&engine, "covered").expect("first commit");
        hold.wait_until_held();
        let acknowledged = commit_in_background(threads, &engine, &["later", "latest"]);
        expect_acknowledged(&acknowledged, 2);

        // Act: publish the first prefix, then lose power before the next one.
        // The later appends are in the file, past the end that ROOT names.
        hold.pass_one();
        hold.wait_until_held();
        database.power_loss(None)
    });

    // Assert
    assert_eq!(
        database.recovered_keys(&image, &["seed", "covered", "later", "latest"]),
        ["seed", "covered"]
    );
}

#[test]
fn should_ignore_a_torn_tail_when_power_fails_during_an_overlapped_sync() {
    // Arrange
    let _failpoints = failpoints();
    let database = Database::new();
    let engine = database.open();
    commit(&engine, "seed", 8, WriteOptions::sync()).expect("seed");

    let images = std::thread::scope(|threads| {
        let hold = Hold::at(BARRIER);
        buffered(&engine, "covered").expect("first commit");
        hold.wait_until_held();
        let acknowledged = commit_in_background(threads, &engine, &["later"]);
        expect_acknowledged(&acknowledged, 1);
        hold.pass_one();
        hold.wait_until_held();
        let acknowledged = commit_in_background(threads, &engine, &["unsynced"]);
        expect_acknowledged(&acknowledged, 1);

        // Act: tear the unsynced tail in several ways.
        (0..16)
            .map(|seed| database.power_loss(Some(seed)))
            .collect::<Vec<_>>()
    });

    // Assert
    for image in images {
        assert_eq!(
            database.recovered_keys(&image, &["seed", "covered", "later", "unsynced"]),
            ["seed", "covered"]
        );
    }
}

#[test]
fn should_fence_the_writer_when_an_overlapped_sync_fails_after_later_appends() {
    // Arrange
    let _failpoints = failpoints();
    let database = Database::new();
    let engine = database.open();
    commit(&engine, "seed", 8, WriteOptions::sync()).expect("seed");
    fail::cfg("midge::wal::inject_overlapped_sync_failure", "return").expect("fail the sync");

    let (strict, afterwards) = std::thread::scope(|threads| {
        let hold = Hold::at(BARRIER);
        buffered(&engine, "covered").expect("first commit");
        hold.wait_until_held();
        let acknowledged = commit_in_background(threads, &engine, &["later"]);
        expect_acknowledged(&acknowledged, 1);

        // Act
        drop(hold);
        let strict = commit(&engine, "strict", 8, WriteOptions::sync());
        let afterwards = buffered(&engine, "afterwards");
        (strict, afterwards)
    });
    fail::remove("midge::wal::inject_overlapped_sync_failure");

    // Assert
    assert!(strict.is_err(), "{strict:?}");
    assert!(afterwards.is_err(), "{afterwards:?}");
    let image = database.power_loss(None);
    assert_eq!(
        database.recovered_keys(&image, &["seed", "covered", "later", "strict"]),
        ["seed"]
    );
}

#[test]
fn should_return_a_sync_commit_only_after_it_is_covered_when_a_batched_sync_is_held() {
    // Arrange
    let _failpoints = failpoints();
    let database = Database::new();
    let engine = database.open();

    let image = std::thread::scope(|threads| {
        let hold = Hold::at(ROOT_REPLACE);
        buffered(&engine, "covered").expect("first commit");
        hold.wait_until_held();

        // Act
        let (acknowledge, acknowledged) = bounded(1);
        let writer = &engine;
        threads.spawn(move || {
            let _ = acknowledge.send(commit(writer, "strict", 8, WriteOptions::sync()));
        });
        let early = acknowledged.recv_timeout(Duration::from_millis(200));
        assert!(early.is_err(), "sync commit returned during the held sync");
        drop(hold);
        acknowledged
            .recv_timeout(WAIT)
            .expect("sync commit after release")
            .expect("sync commit");
        database.power_loss(None)
    });

    // Assert
    assert_eq!(
        database.recovered_keys(&image, &["covered", "strict"]),
        ["covered", "strict"]
    );
}

#[test]
fn should_finish_waiting_operations_when_a_batched_sync_is_held() {
    // Arrange
    let _failpoints = failpoints();
    let database = Database::new();
    for operation in ["flush", "create", "shutdown"] {
        let mut engine = database.open();
        let family = engine.get_column_family("default").expect("default");
        let key = format!("held-{operation}");

        let result = std::thread::scope(|threads| {
            let hold = Hold::at(BARRIER);
            buffered(&engine, &key).expect("first commit");
            hold.wait_until_held();

            // Act: the operation waits for the sync instead of failing.
            let (finished, result) = bounded(1);
            let engine = &mut engine;
            let family = &family;
            threads.spawn(move || {
                let outcome = match operation {
                    "flush" => engine.flush_cf(family),
                    "create" => engine.create_column_family("other").map(drop),
                    _ => engine.shutdown(WAIT),
                };
                let _ = finished.send(outcome);
            });
            let early = result.recv_timeout(Duration::from_millis(200));
            drop(hold);
            early.or_else(|_| result.recv_timeout(WAIT))
        });

        // Assert
        result
            .unwrap_or_else(|_| panic!("{operation} did not finish"))
            .unwrap_or_else(|error| panic!("{operation} failed: {error}"));
        drop(engine);
        let image = database.power_loss(None);
        assert_eq!(database.recovered_keys(&image, &[&key]), [key.clone()]);
    }
}

#[test]
fn should_accept_every_commit_when_buffered_writers_overlap_real_syncs() {
    // Arrange
    let _failpoints = failpoints();
    let directory = tempfile::tempdir().expect("database directory");
    let engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction(false)
            .build()
            .expect("options"),
    )
    .expect("open database");

    // Act
    let failures = std::thread::scope(|threads| {
        let writers = (0..4)
            .map(|writer| {
                let engine = &engine;
                threads.spawn(move || {
                    (0..60)
                        .filter_map(|round| {
                            buffered(engine, &format!("writer-{writer}-{round}")).err()
                        })
                        .map(|error| error.to_string())
                        .collect::<Vec<_>>()
                })
            })
            .collect::<Vec<_>>();
        writers
            .into_iter()
            .flat_map(|writer| writer.join().expect("writer thread"))
            .collect::<Vec<_>>()
    });

    // Assert
    assert_eq!(failures, Vec::<String>::new());
}

#[test]
fn should_keep_the_writer_when_a_lease_renewal_lands_during_a_held_sync() {
    // Arrange: a handoff writer renews as a transition, which waits for the
    // sync's writer effect and holds off new ones.
    const TTL: Duration = Duration::from_secs(15);
    let _failpoints = failpoints();
    let directory = tempfile::tempdir().expect("database directory");
    let engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction(false)
            .writer_handoff(WriterHandoffConfig::new(1))
            .lease_ttl(TTL)
            .build()
            .expect("options"),
    )
    .expect("open database");
    // Each renewal rewrites the time in the lease record.
    let record = || std::fs::read(directory.path().join(".midge_leader")).expect("lease record");

    let held = std::thread::scope(|threads| {
        let hold = Hold::at(ROOT_REPLACE);
        buffered(&engine, "first").expect("first commit");
        hold.wait_until_held();
        // A renewal is due every third of the lease.
        std::thread::sleep(TTL / 3 + Duration::from_millis(500));

        // Act
        let acknowledged = commit_in_background(threads, &engine, &["second", "third"]);
        std::thread::sleep(Duration::from_millis(100));
        let held = record();
        drop(hold);

        // Assert
        expect_acknowledged(&acknowledged, 2);
        held
    });
    let deadline = std::time::Instant::now() + Duration::from_mins(1);
    while record() == held {
        assert!(
            std::time::Instant::now() < deadline,
            "the lease was not renewed"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    commit(&engine, "after", 8, WriteOptions::sync()).expect("commit after the renewal");
}

#[test]
fn should_acknowledge_buffered_commits_when_a_flush_holds_its_seal() {
    // Arrange
    let _failpoints = failpoints();
    let database = Database::new();
    let engine = database.open();
    let family = engine.get_column_family("default").expect("default");
    commit(&engine, "seed", 8, WriteOptions::sync()).expect("seed");

    let during_seal = std::thread::scope(|threads| {
        let hold = Hold::at(ROOT_REPLACE);
        let flush = threads.spawn(|| engine.flush_cf(&family));
        hold.wait_until_held();

        // Act
        let acknowledged = commit_in_background(threads, &engine, &["during"]);
        expect_acknowledged(&acknowledged, 1);
        let image = database.power_loss(None);
        drop(hold);
        flush.join().expect("flush thread").expect("flush");
        image
    });
    commit(&engine, "after", 8, WriteOptions::sync()).expect("strict commit after the seal");
    let after_seal = database.power_loss(None);

    // Assert
    let keys = ["seed", "during", "after"];
    assert_eq!(database.recovered_keys(&during_seal, &keys), ["seed"]);
    assert_eq!(database.recovered_keys(&after_seal, &keys), keys);
}

#[test]
fn should_shut_down_promptly_when_a_flush_loses_its_seal() {
    // Arrange
    const SEGMENTS_DURABLE: &str = "midge::wal::after_replacement_writer";
    let _failpoints = failpoints();
    let database = Database::new();
    let mut engine = database.open();
    let family = engine.get_column_family("default").expect("default");
    commit(&engine, "seed", 8, WriteOptions::sync()).expect("seed");
    fail::cfg(SEGMENTS_DURABLE, "return").expect("fail the seal");

    // Act
    let flushed = engine.flush_cf(&family);
    let later = buffered(&engine, "later");
    fail::remove(SEGMENTS_DURABLE);
    let started = std::time::Instant::now();
    let _ = engine.shutdown(WAIT);
    let elapsed = started.elapsed();
    drop(engine);

    // Assert
    assert!(flushed.is_err(), "{flushed:?}");
    assert!(later.is_err(), "{later:?}");
    assert!(elapsed < WAIT, "shutdown waited for the lost seal");
    let image = database.power_loss(None);
    assert_eq!(
        database.recovered_keys(&image, &["seed", "later"]),
        ["seed"]
    );
}

#[test]
fn should_accept_every_commit_when_flushes_switch_segments_under_steady_writes() {
    // Arrange: a slow switch leaves time for commits to arrive during it.
    const SWITCH: &str = "midge::wal::before_replacement_writer";
    let _failpoints = failpoints();
    let database = Database::new();
    let engine = database.open();
    let family = engine.get_column_family("default").expect("default");
    commit(&engine, "seed", 8, WriteOptions::sync()).expect("seed");
    fail::cfg(SWITCH, "sleep(50)").expect("slow the switch");

    // Act
    let commits = std::thread::scope(|threads| {
        let flushes = threads.spawn(|| {
            (0..3).try_for_each(|round| {
                commit(
                    &engine,
                    &format!("round-{round}"),
                    8,
                    WriteOptions::buffered(),
                )?;
                engine.flush_cf(&family)
            })
        });
        let mut commits = Vec::new();
        while !flushes.is_finished() {
            let key = format!("steady-{}", commits.len());
            commits.push((commit(&engine, &key, 8, WriteOptions::buffered()), key));
        }
        flushes.join().expect("flush thread").expect("flushes");
        commits
    });
    fail::remove(SWITCH);
    commit(&engine, "last", 8, WriteOptions::sync()).expect("strict commit");

    // Assert
    let keys: Vec<&str> = commits.iter().map(|(_, key)| key.as_str()).collect();
    for (result, key) in &commits {
        assert!(result.is_ok(), "{key}: {result:?}");
    }
    let image = database.power_loss(None);
    assert_eq!(database.recovered_keys(&image, &keys), keys);
}

#[test]
fn should_publish_a_sealed_flush_before_later_syncs_when_every_commit_makes_one_due() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    // Arrange: count the syncs that start once the flush's seal is durable.
    const SEGMENTS_DURABLE: &str = "midge::wal::after_replacement_writer";
    let _failpoints = failpoints();
    let database = Database::new();
    let engine = database.open();
    let family = engine.get_column_family("default").expect("default");
    let sealed = Arc::new(AtomicBool::new(false));
    let syncs = Arc::new(AtomicUsize::new(0));
    let (seen, counted) = (Arc::clone(&sealed), Arc::clone(&syncs));
    fail::cfg_callback(BARRIER, move || {
        if seen.load(Ordering::SeqCst) {
            counted.fetch_add(1, Ordering::SeqCst);
        }
        std::thread::sleep(Duration::from_millis(5));
    })
    .expect("count syncs");
    let seen = Arc::clone(&sealed);
    fail::cfg_callback(SEGMENTS_DURABLE, move || seen.store(true, Ordering::SeqCst))
        .expect("watch the seal");
    buffered(&engine, "first").expect("first commit");

    // Act
    let waited = std::thread::scope(|threads| {
        let flush = threads.spawn(|| {
            engine.flush_cf(&family).expect("flush");
            syncs.load(Ordering::SeqCst)
        });
        for index in 0.. {
            if flush.is_finished() {
                break;
            }
            buffered(&engine, &format!("steady-{index}")).expect("steady commit");
        }
        flush.join().expect("flush thread")
    });
    fail::remove(BARRIER);
    fail::remove(SEGMENTS_DURABLE);

    // Assert
    assert!(sealed.load(Ordering::SeqCst), "the flush sealed its WAL");
    assert!(
        waited <= 5,
        "{waited} syncs started before the flush finished"
    );
}
