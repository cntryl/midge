//! A provider can refuse publishing for as long as its bucket policy is wrong.
//! That must cost few requests and leave few objects.
use super::*;
use crate::selection::{
    remote::ControlStore,
    tests::cache::{append_family, append_one},
    Genesis,
};
use crate::wal::WalWriter;
use cntryl_midge_core::simulation::clock::SimulatedClock;
use cntryl_midge_core::simulation::crash_fs::CrashDevice;
use cntryl_midge_storage::cloud::CloudStorage;
use cntryl_midge_storage::object_store::{
    Failure, Fate, Operation, Schedule, SimulatedObjectStore,
};

const TIMEOUT: Duration = Duration::from_secs(10);

struct Fixture {
    provider: SimulatedObjectStore,
    coordinator: Coordinator,
    worker: Box<dyn WalWriter>,
}

impl Fixture {
    fn new() -> MidgeResult<Self> {
        let provider = SimulatedObjectStore::versioned(Schedule::Eager);
        let cloud = Arc::new(CloudStorage::new(Arc::new(provider.process()), "db".into()));
        let memory = ResourceBudget::new(32 * 1024 * 1024);
        let store = ControlStore::new(
            cloud,
            [1; 16],
            Arc::new(SimulatedClock::new()),
            Duration::from_secs(30),
            Duration::ZERO,
        )?
        .with_catalog_budget(&memory);
        let genesis = Genesis {
            database: [1; 16],
            owner: [3; 16],
            epoch: 1,
            publication: [4; 16],
            sequence_limit: 1000,
            segment_limit: 100,
        };
        let mut writer = store.initialize([2; 16], genesis, &deadline())?;
        let worker = writer
            .start_cache(Arc::new(CrashDevice::new().fs()), [8; 16])?
            .into_writer(memory.clone())?;
        let (uploads, work) = bounded::<Body>(1);
        thread::spawn(move || {
            for job in work {
                let _ = job.reply.send(job.upload.stage(&memory, &job.deadline));
            }
        });
        let coordinator = Coordinator {
            writer,
            uploads,
            timeout: TIMEOUT,
            retrying: Arc::new(AtomicBool::new(false)),
            awaited: Arc::new(AtomicBool::new(false)),
            lost: Arc::new(OnceLock::new()),
        };
        Ok(Self {
            provider,
            coordinator,
            worker,
        })
    }

    fn refuse_puts(&self, prefix: &str) {
        self.provider.set_schedule(Schedule::Seeded {
            seed: 1,
            fates: vec![Fate::FailBefore(Failure::Server)],
            scope: vec![format!("db/{prefix}")],
            operations: vec![Operation::Put],
        });
    }

    /// Seal one commit and try to publish it once.
    fn seal_and_attempt(
        &mut self,
    ) -> MidgeResult<(Option<PendingCut>, Receiver<MidgeResult<CacheBarrier>>)> {
        append_one(self.worker.as_ref(), 1);
        let cut = self.coordinator.writer.seal_with_grant(&deadline())?;
        let (completed, publication) = bounded(1);
        let pending = PendingCut::new(cut, Vec::new(), completed);
        Ok((self.coordinator.attempt(pending), publication))
    }

    /// Run the deletions that are due, as the idle worker does.
    fn reclaim(&mut self) {
        let writer = &mut self.coordinator.writer;
        writer.reclaim_due(&deadline());
        while writer.reclaims() {
            thread::sleep(Duration::from_millis(1));
            writer.reclaim_due(&deadline());
        }
    }

    fn count(&self, part: &str) -> usize {
        let keys = self.provider.keys();
        keys.iter().filter(|key| key.contains(part)).count()
    }
}

fn deadline() -> OperationDeadline {
    OperationDeadline::from_budget(TIMEOUT)
}

#[test]
fn should_send_few_requests_when_publishing_keeps_being_refused() -> MidgeResult<()> {
    // Arrange
    let mut fixture = Fixture::new()?;
    fixture.refuse_puts("roots/");
    let (mut pending, _publication) = fixture.seal_and_attempt()?;

    // Act
    let mut waited = Duration::ZERO;
    for _ in 0..20 {
        let refused = pending.take().expect("the refused cut stays pending");
        waited += refused.due.saturating_duration_since(Instant::now());
        pending = fixture.coordinator.attempt(refused);
    }

    // Assert: twenty attempts last minutes, not seconds.
    assert!(waited > Duration::from_secs(240), "{waited:?}");
    Ok(())
}

#[test]
fn should_retry_a_refused_publication_sooner_when_a_caller_waits() -> MidgeResult<()> {
    // Arrange
    let mut fixture = Fixture::new()?;
    fixture.refuse_puts("roots/");
    let (mut pending, _publication) = fixture.seal_and_attempt()?;
    for _ in 0..12 {
        let refused = pending.take().expect("the refused cut stays pending");
        pending = fixture.coordinator.attempt(refused);
    }
    let refused = pending.expect("the refused cut stays pending");
    let now = Instant::now();

    // Act
    let alone = refused.due(false).saturating_duration_since(now);
    let awaited = refused.due(true).saturating_duration_since(now);

    // Assert
    assert!(alone > Duration::from_secs(25), "{alone:?}");
    assert!(awaited > Duration::from_secs(4), "{awaited:?}");
    assert!(awaited <= MAX_AWAITED_DELAY, "{awaited:?}");
    Ok(())
}

#[test]
fn should_keep_the_object_count_steady_when_publishing_keeps_being_refused() -> MidgeResult<()> {
    // Arrange
    let mut fixture = Fixture::new()?;
    fixture.refuse_puts("roots/");
    let (mut pending, publication) = fixture.seal_and_attempt()?;

    // Act
    for _ in 0..100 {
        let refused = pending.take().expect("the refused cut stays pending");
        pending = fixture.coordinator.attempt(refused);
        fixture.reclaim();
    }
    let pages = fixture.count("HISTORY-");
    fixture.provider.set_schedule(Schedule::Eager);
    while let Some(cut) = pending.take() {
        pending = fixture.coordinator.attempt(cut);
    }

    // Assert: pages are deleted in batches, and the cut can still be published.
    assert!(pages <= 33, "{pages}");
    publication.recv_timeout(TIMEOUT).expect("receipt")?;
    Ok(())
}

#[test]
fn should_delete_the_staged_catalog_when_its_publication_is_refused() -> MidgeResult<()> {
    for refused in ["INTENTS-", "roots/"] {
        // Arrange
        let mut fixture = Fixture::new()?;
        let before = fixture.count("MANIFEST-") + fixture.count("INTENTS-");
        fixture.refuse_puts(refused);

        // Act
        for id in 20..30 {
            let writer = &mut fixture.coordinator.writer;
            let created = writer.create_family("family", [id; 16], &deadline());
            assert!(created.is_err(), "{refused}");
            fixture.reclaim();
        }
        let after = fixture.count("MANIFEST-") + fixture.count("INTENTS-");
        fixture.provider.set_schedule(Schedule::Eager);
        let writer = &mut fixture.coordinator.writer;
        writer.create_family("family", [30; 16], &deadline())?;

        // Assert
        assert_eq!(after, before, "{refused}: {:?}", fixture.provider.keys());
    }
    Ok(())
}

#[test]
fn should_keep_the_staged_catalog_when_its_publication_outcome_is_unknown() -> MidgeResult<()> {
    // Arrange: every reply to the control change is lost, before or after it.
    let mut fixture = Fixture::new()?;
    let before = fixture.count("MANIFEST-");
    fixture.provider.set_schedule(Schedule::Seeded {
        seed: 1,
        fates: vec![Fate::FailAfter(Failure::Timeout)],
        scope: vec!["db/midge_primary_lease.json".into()],
        operations: vec![Operation::Put, Operation::Get, Operation::RangeRead],
    });

    // Act
    let writer = &mut fixture.coordinator.writer;
    let limit = OperationDeadline::from_budget(Duration::from_millis(300));
    let created = writer.create_family("family", [20; 16], &limit);
    fixture.provider.set_schedule(Schedule::Eager);
    fixture.reclaim();

    // Assert
    assert!(created.is_err());
    assert!(fixture.coordinator.writer.check().is_err(), "not fenced");
    assert_eq!(fixture.count("MANIFEST-"), before + 1);
    Ok(())
}

#[test]
fn should_delete_every_rewritten_page_when_a_checkpoint_is_refused() -> MidgeResult<()> {
    // Arrange: dropping the family covers only the oldest of many segments,
    // so each attempt rewrites several history pages.
    let mut fixture = Fixture::new()?;
    let memory = ResourceBudget::new(1024 * 1024);
    let writer = &mut fixture.coordinator.writer;
    let family = writer.create_family("events", [9; 16], &deadline())?;
    append_family(fixture.worker.as_ref(), family, 1)?;
    writer.drain_cache(&memory, &deadline())?;
    for segment in 1..20 {
        append_one(fixture.worker.as_ref(), 1 + 3 * segment);
        writer.drain_cache(&memory, &deadline())?;
    }
    fixture.refuse_puts("roots/");

    // Act
    for attempt in 0..60 {
        let writer = &mut fixture.coordinator.writer;
        let dropped = writer.drop_family(family, [100 + attempt; 16], &deadline());
        assert!(dropped.is_err());
        fixture.reclaim();
    }

    // Assert: pages are deleted in batches of 32, and a few are selected.
    let pages = fixture.count("HISTORY-");
    assert!(pages < 50, "{pages}");
    Ok(())
}

#[test]
fn should_delete_retired_files_when_an_upload_stays_pending() -> MidgeResult<()> {
    // Arrange: a refused family leaves files, then a cut waits for its retry.
    let mut fixture = Fixture::new()?;
    let before = fixture.count("MANIFEST-");
    fixture.refuse_puts("roots/");
    let writer = &mut fixture.coordinator.writer;
    assert!(writer
        .create_family("family", [20; 16], &deadline())
        .is_err());
    assert_eq!(fixture.count("MANIFEST-"), before + 1);
    append_one(fixture.worker.as_ref(), 1);
    let cut = fixture.coordinator.writer.seal_with_grant(&deadline())?;
    let (commands, requests) = bounded(1);
    let (completed, publication) = bounded(1);
    let publish = Command::Publish(Box::new(PrivateCut(cut)), Vec::new(), completed);
    assert!(commands.send(publish).is_ok());
    let Fixture {
        provider,
        coordinator,
        worker,
    } = fixture;
    let manifests = || {
        let keys = provider.keys();
        keys.iter().filter(|key| key.contains("MANIFEST-")).count()
    };

    // Act
    let control = thread::spawn(move || coordinator.run(&requests));
    let limit = deadline();
    while manifests() > before && !limit.is_expired() {
        thread::sleep(Duration::from_millis(5));
    }
    let left = manifests();
    let waiting = publication.try_recv();

    // Assert
    assert_eq!(left, before);
    assert!(matches!(waiting, Err(TryRecvError::Empty)));
    provider.set_schedule(Schedule::Eager);
    publication.recv_timeout(TIMEOUT * 4).expect("receipt")?;
    drop(commands);
    control.join().expect("control worker");
    drop(worker);
    Ok(())
}
