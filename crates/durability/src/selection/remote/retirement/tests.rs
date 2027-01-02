use super::{
    sweep::{Outcome, Sweep},
    Tier, Writer,
};
use crate::selection::{
    remote::{ControlStore, CONTROL},
    Genesis,
};
use cntryl_midge_core::common::{resource_budget::ResourceBudget, MidgeResult, OperationDeadline};
use cntryl_midge_core::simulation::clock::SimulatedClock;
use cntryl_midge_storage::cloud::{BlockingCloud, CloudStorage};
use cntryl_midge_storage::object_store::{
    Failure, Fate, Operation, RequestId, Schedule, SimulatedObjectStore,
};
use cntryl_midge_storage::StoragePrecondition;
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};

const TABLE: [u8; 16] = [5; 16];
const KEY: &str = "sst/retired.sst";
const OBJECT: &str = "db/sst/retired.sst";
const PINNED: &str = "sst/pinned.sst";
const PAYLOAD: usize = 1024 * 1024 + 1024;

struct Fixture {
    provider: SimulatedObjectStore,
    cloud: Arc<CloudStorage>,
    memory: ResourceBudget,
    writer: Writer,
}

impl Fixture {
    fn new() -> MidgeResult<Self> {
        let provider = SimulatedObjectStore::versioned(Schedule::Eager);
        let cloud = Arc::new(CloudStorage::new(Arc::new(provider.process()), "db".into()));
        let memory = ResourceBudget::new(32 * 1024 * 1024);
        let store = ControlStore::new(
            cloud.clone(),
            [1; 16],
            Arc::new(SimulatedClock::new()),
            Duration::from_secs(30),
            Duration::ZERO,
        )?
        .with_catalog_budget(&memory);
        let writer = store.initialize(
            [2; 16],
            Genesis {
                database: [1; 16],
                owner: [3; 16],
                epoch: 1,
                publication: [4; 16],
                sequence_limit: 16,
                segment_limit: 4,
            },
            &Self::deadline(),
        )?;
        Ok(Self {
            provider,
            cloud,
            memory,
            writer,
        })
    }

    fn deadline() -> OperationDeadline {
        OperationDeadline::from_budget(Duration::from_secs(5))
    }

    fn retire(
        &mut self,
        key: &str,
        table: [u8; 16],
        mut bytes: Vec<u8>,
        reader: &Arc<()>,
    ) -> MidgeResult<()> {
        *bytes.last_mut().unwrap() ^= 1;
        let digest = Sha256::digest(&bytes).into();
        let deadline = Self::deadline();
        let io = BlockingCloud::new(&self.cloud, &deadline);
        io.put_with_precondition(key, bytes, &StoragePrecondition::IfAbsent)?;
        let metadata = io.range_identity(key)?.expect("retired generation");
        self.writer.retirement.defer(
            0,
            Tier::Table(table, Arc::downgrade(reader)),
            key.into(),
            metadata,
            digest,
        );
        Ok(())
    }

    fn sweep(&mut self) -> Outcome {
        let generation = self.writer.selected.generation;
        let ready = self.writer.retirement.take_ready(generation);
        Sweep::start(
            self.writer.store.clone(),
            self.writer.current.clone(),
            generation,
            ready,
            self.writer.retirement.windows.clone(),
            Self::deadline(),
        )
        .expect("retirement sweep")
        .finish()
    }

    fn requests(&self, key: &str, operation: Operation) -> usize {
        self.provider
            .trace()
            .into_iter()
            .filter(|(id, _)| id.key == key && id.operation == operation)
            .count()
    }
}

#[test]
fn should_resume_interrupted_retirement_without_deleting_a_pinned_or_changed_object(
) -> MidgeResult<()> {
    for replace in [false, true] {
        // Arrange: another candidate stays pinned while the provider
        // interrupts the second conditional range for this one.
        let mut fixture = Fixture::new()?;
        let reader = Arc::new(());
        fixture.retire(PINNED, [6; 16], vec![6; 1024], &reader)?;
        fixture.retire(KEY, TABLE, vec![5; PAYLOAD], &Arc::new(()))?;
        fixture.provider.set_schedule(Schedule::Scripted(
            [(
                RequestId {
                    operation: Operation::RangeRead,
                    key: OBJECT.into(),
                    occurrence: 1,
                },
                Fate::FailBefore(Failure::Timeout),
            )]
            .into(),
        ));

        // Act: requeue the interrupted candidate under fresh authority,
        // optionally after the provider generation has changed.
        let first = fixture.sweep();
        assert_eq!(first.deleted, [] as [[u8; 16]; 0]);
        assert_eq!(first.retry.len(), 1);
        assert!(fixture.provider.object(OBJECT).is_some());
        let replacement = vec![9; PAYLOAD];
        if replace {
            BlockingCloud::new(&fixture.cloud, &Fixture::deadline()).put_with_precondition(
                KEY,
                replacement.clone(),
                &StoragePrecondition::None,
            )?;
        }
        fixture.writer.retirement.pending.extend(first.retry);
        let second = fixture.sweep();

        // Assert: the pin survives both passes and the resumed attempt checks
        // the exact version. A successful retry needs only the remaining tail.
        assert!(fixture.provider.object("db/sst/pinned.sst").is_some());
        assert_eq!(
            fixture.requests("db/sst/pinned.sst", Operation::RangeRead),
            0
        );
        assert_eq!(fixture.requests(OBJECT, Operation::Head), 3);
        assert!(second.retry.is_empty());
        if replace {
            assert_eq!(second.deleted, [] as [[u8; 16]; 0]);
            assert_eq!(fixture.requests(OBJECT, Operation::RangeRead), 2);
            assert_eq!(fixture.requests(OBJECT, Operation::Delete), 0);
            assert_eq!(fixture.provider.object(OBJECT), Some(replacement));
        } else {
            assert_eq!(second.deleted, [TABLE]);
            assert_eq!(fixture.requests(OBJECT, Operation::RangeRead), 3);
            assert_eq!(fixture.requests(OBJECT, Operation::Delete), 1);
            assert!(fixture.provider.object(OBJECT).is_none());
        }
        drop((reader, fixture.writer));
        assert_eq!(fixture.memory.used(), 0);
    }
    Ok(())
}

#[test]
fn should_reclaim_a_large_object_when_only_small_range_buffers_fit() -> MidgeResult<()> {
    // Arrange: keep enough space for one 32 KiB window and its copies.
    let mut fixture = Fixture::new()?;
    let initial = fixture.memory.used();
    fixture.retire(KEY, TABLE, vec![5; PAYLOAD], &Arc::new(()))?;
    let pressure = fixture.memory.reserve(
        fixture.memory.limit() - fixture.memory.used() - 128 * 1024,
        "held by another operation",
    )?;

    // Act
    let outcome = fixture.sweep();

    // Assert
    assert!(outcome.retry.is_empty());
    assert_eq!(outcome.deleted, [TABLE]);
    assert!(fixture.provider.object(OBJECT).is_none());
    assert_eq!(fixture.requests(OBJECT, Operation::RangeRead), 33);
    drop(pressure);
    assert_eq!(fixture.memory.used(), initial);
    Ok(())
}

#[test]
fn should_keep_an_object_without_failing_when_its_cleanup_record_does_not_fit() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new()?;
    let (key, bytes) = ("wal/retired", vec![7; 64]);
    let digest = Sha256::digest(&bytes).into();
    let deadline = Fixture::deadline();
    let io = BlockingCloud::new(&fixture.cloud, &deadline);
    io.put_with_precondition(key, bytes.clone(), &StoragePrecondition::IfAbsent)?;
    let metadata = io.range_identity(key)?.expect("retired generation");
    let prepare = |metadata| {
        let retirement = &fixture.writer.retirement;
        retirement.prepare(0, Tier::Wal, key.into(), metadata, digest)
    };
    let mut held = Vec::new();
    for size in [1024 * 1024, 1024, 1] {
        while let Ok(charge) = fixture.memory.reserve(size, "test pressure") {
            held.push(charge);
        }
    }

    // Act
    let refused = prepare(metadata.clone());
    drop(held);
    let accepted = prepare(metadata);

    // Assert
    assert!(refused.is_none());
    assert!(accepted.is_some());
    assert_eq!(
        io.get_exact_len(key, 64)?.as_deref(),
        Some(bytes.as_slice())
    );
    Ok(())
}

/// Run one pass now, as if the wait before it had passed.
fn reclaim_now(writer: &mut Writer) -> Duration {
    writer.retirement.not_before = None;
    writer.reclaim_due(&Fixture::deadline());
    while writer.retirement.sweep.is_some() {
        std::thread::sleep(Duration::from_millis(1));
        writer.retirement.collect_sweep();
    }
    writer.retirement.not_before.map_or(Duration::ZERO, |due| {
        due.duration_since(super::Instant::now())
    })
}

fn retire_segment(fixture: &mut Fixture, key: String) -> MidgeResult<()> {
    let digest = Sha256::digest([7; 64]).into();
    let deadline = Fixture::deadline();
    let io = BlockingCloud::new(&fixture.cloud, &deadline);
    io.put_with_precondition(&key, vec![7; 64], &StoragePrecondition::IfAbsent)?;
    let metadata = io.range_identity(&key)?.expect("retired generation");
    let retirement = &mut fixture.writer.retirement;
    retirement.defer(0, Tier::Wal, key, metadata, digest);
    Ok(())
}

fn refuse_deletes(fixture: &Fixture, scope: Vec<String>) {
    fixture.provider.set_schedule(Schedule::Seeded {
        seed: 1,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope,
        operations: vec![Operation::Delete],
    });
}

/// The store's own prefix of the objects retired under `wal/locked/`.
fn locked_prefix(fixture: &Fixture) -> String {
    let trace = fixture.provider.trace();
    let mut keys = trace.iter().map(|(id, _)| &id.key);
    let key = keys
        .find(|key| key.contains("locked/"))
        .expect("locked key");
    let (prefix, _) = key.split_once("locked/").expect("prefix");
    format!("{prefix}locked/")
}

/// Delete requests for the objects of `retire_segment`, under `part`.
fn deletes(fixture: &Fixture, part: &str) -> usize {
    let trace = fixture.provider.trace();
    let of_part = |id: &RequestId| id.operation == Operation::Delete && id.key.contains(part);
    trace.iter().filter(|(id, _)| of_part(id)).count()
}

#[test]
fn should_send_few_requests_when_the_provider_refuses_only_some_deletes() -> MidgeResult<()> {
    // Arrange
    const REFUSED: usize = 100;
    const PASSES: usize = 20;
    let mut fixture = Fixture::new()?;
    fixture.writer.cache_generation = fixture.writer.selected.generation;
    for index in 0..REFUSED {
        retire_segment(&mut fixture, format!("wal/locked/{index}"))?;
    }
    refuse_deletes(&fixture, vec![locked_prefix(&fixture)]);

    // Act: each pass also has an object that can be deleted.
    let mut waits = Vec::new();
    for pass in 0..PASSES {
        retire_segment(&mut fixture, format!("wal/open/{pass}"))?;
        waits.push(reclaim_now(&mut fixture.writer));
    }

    // Assert
    let refused = deletes(&fixture, "wal/locked/");
    assert!(refused <= REFUSED + PASSES * 8, "{refused}");
    assert_eq!(deletes(&fixture, "wal/open/"), PASSES);
    assert!(waits[PASSES - 1] > Duration::from_secs(50), "{waits:?}");
    assert_eq!(fixture.writer.retirement.pending.len(), REFUSED);
    Ok(())
}

#[test]
fn should_delete_every_allowed_object_when_others_stay_refused() -> MidgeResult<()> {
    // Arrange: after an outage refused everything, one prefix stays locked.
    const OPEN: usize = 50;
    let mut fixture = Fixture::new()?;
    fixture.writer.cache_generation = fixture.writer.selected.generation;
    retire_segment(&mut fixture, "wal/locked/first".into())?;
    for index in 0..OPEN {
        retire_segment(&mut fixture, format!("wal/open/{index}"))?;
    }
    for index in 0..20 {
        retire_segment(&mut fixture, format!("wal/locked/{index}"))?;
    }
    for entry in &mut fixture.writer.retirement.pending {
        entry.refused = true;
    }
    refuse_deletes(&fixture, vec![locked_prefix(&fixture)]);

    // Act
    for _ in 0..20 {
        reclaim_now(&mut fixture.writer);
    }

    // Assert
    let pending = &fixture.writer.retirement.pending;
    let open = pending.iter().filter(|it| it.key.contains("open/"));
    assert_eq!((open.count(), pending.len()), (0, 21));
    Ok(())
}

#[test]
fn should_send_few_requests_when_the_provider_keeps_refusing_deletes() -> MidgeResult<()> {
    // Arrange
    const OBJECTS: usize = 100;
    const PASSES: usize = 20;
    let mut fixture = Fixture::new()?;
    fixture.writer.cache_generation = fixture.writer.selected.generation;
    for index in 0..OBJECTS {
        retire_segment(&mut fixture, format!("wal/{index}"))?;
    }
    refuse_deletes(&fixture, Vec::new());

    // Act
    let mut waits = Vec::new();
    for _ in 0..PASSES {
        waits.push(reclaim_now(&mut fixture.writer));
    }
    let refused = deletes(&fixture, "wal/");
    fixture.provider.set_schedule(Schedule::Eager);
    for _ in 0..3 {
        reclaim_now(&mut fixture.writer);
    }

    // Assert
    assert!(refused >= OBJECTS, "{refused}");
    assert!(refused <= OBJECTS + PASSES * 8, "{refused}");
    assert!(waits[PASSES - 1] > Duration::from_secs(50), "{waits:?}");
    assert!(waits[0] <= Duration::from_secs(1), "{waits:?}");
    assert!(fixture.writer.retirement.pending.is_empty());
    assert_eq!(deletes(&fixture, "wal/"), refused + OBJECTS);
    Ok(())
}

#[test]
fn should_keep_the_lease_when_the_final_cleanup_outlasts_it() -> MidgeResult<()> {
    // Arrange: the cleanup starts with little of the lease left.
    let mut fixture = Fixture::new()?;
    fixture.writer.cache_generation = fixture.writer.selected.generation;
    retire_segment(&mut fixture, "wal/last".into())?;
    fixture.writer.valid_until = super::Instant::now() + Duration::from_secs(5);

    // Act
    fixture.writer.reclaim_before_close(&Fixture::deadline());

    // Assert
    let left = fixture.writer.valid_until - super::Instant::now();
    assert!(left > Duration::from_secs(20), "{left:?}");
    assert_eq!(deletes(&fixture, "wal/last"), 1);
    fixture.writer.release(&Fixture::deadline())
}

#[test]
fn should_finish_the_final_cleanup_when_one_control_read_fails() -> MidgeResult<()> {
    // Arrange: a renewal between the two reads of one check has this effect.
    let mut fixture = Fixture::new()?;
    fixture.writer.cache_generation = fixture.writer.selected.generation;
    retire_segment(&mut fixture, "wal/last".into())?;
    let trace = fixture.provider.trace();
    let (last, _) = trace
        .iter()
        .rfind(|(id, _)| id.operation == Operation::RangeRead && id.key.ends_with(CONTROL))
        .expect("control read");
    let mut next = last.clone();
    next.occurrence += 1;
    let fate = Fate::FailBefore(Failure::Server);
    let script = Schedule::Scripted([(next, fate)].into());
    fixture.provider.set_schedule(script);

    // Act
    fixture.writer.reclaim_before_close(&Fixture::deadline());

    // Assert
    let trace = fixture.provider.trace();
    assert!(trace.iter().any(|(_, seen)| *seen == fate));
    assert_eq!(deletes(&fixture, "wal/last"), 1);
    fixture.writer.release(&Fixture::deadline())
}

#[test]
fn should_stop_the_final_cleanup_when_nothing_can_be_deleted() -> MidgeResult<()> {
    // Arrange
    let mut fixture = Fixture::new()?;
    fixture.writer.cache_generation = fixture.writer.selected.generation;
    retire_segment(&mut fixture, "wal/locked/last".into())?;
    let prefix = locked_prefix(&fixture);
    refuse_deletes(&fixture, vec![prefix]);
    let deadline = OperationDeadline::from_budget(Duration::from_secs(60));

    // Act
    fixture.writer.reclaim_before_close(&deadline);

    // Assert
    assert!(deadline.remaining() > Duration::from_secs(40));
    let sent = deletes(&fixture, "locked/");
    assert!((1..=8).contains(&sent), "{sent}");
    fixture.writer.release(&Fixture::deadline())
}
