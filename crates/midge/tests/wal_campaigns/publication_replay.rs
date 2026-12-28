//! Replay the same durable cut with the two compaction workers arriving in
//! either order. Delay delivery of the first output receipt past lease loss.
use super::*;
use crate::config::Mode;
use cntryl_midge::DurabilityFrontiersSnapshot;

const HANG: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(super) struct Schedule {
    reverse_arrival: bool,
    reverse_release: bool,
}

struct Hold {
    entered: crossbeam::channel::Receiver<()>,
    release: crossbeam::channel::Sender<()>,
}

impl Hold {
    fn at(point: &str) -> Self {
        let (signal, entered) = crossbeam::channel::bounded(1);
        let (release, wait) = crossbeam::channel::bounded(1);
        fail::cfg_callback(point, move || {
            signal.send(()).unwrap();
            wait.recv_timeout(HANG).expect("release scheduled worker");
        })
        .unwrap();
        Self { entered, release }
    }

    fn wait(&self) {
        self.entered
            .recv_timeout(HANG)
            .expect("worker reached hold");
    }

    fn resume(&self) {
        self.release.send(()).expect("worker still held");
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        let _ = self.release.try_send(());
    }
}

impl Campaign {
    fn publication_image() -> Image {
        let mut campaign = Self::new(Config::cloud(Mode::ProviderCloud), 831);
        campaign.recover(Stop::Clean).unwrap();
        for _ in 0..2 {
            campaign.apply(&Op::CreateFamily, &[]).unwrap();
        }
        for family in 0..2 {
            for _ in 0..4 {
                assert!(campaign.write(family, 0, false, Durability::Sync).unwrap());
                campaign.flush(family).unwrap();
            }
        }
        campaign.crash_process();
        campaign.snapshot(&[], Stop::ProcessCrash);
        campaign.images.pop().unwrap()
    }

    pub(super) fn replay_publication(
        image: &Image,
        schedule: Schedule,
    ) -> Result<(u32, DurabilityFrontiersSnapshot), FindingKind> {
        let mut campaign = Self::from_image(image);
        campaign.recover(image.stop)?;
        let _scenario = fail::FailScenario::setup();
        let ids = [0, 1].map(|i| {
            campaign
                .engine()
                .get_column_family(&campaign.family(i))
                .unwrap()
                .id()
        });
        let engine = campaign.engine.take().unwrap();
        let result = std::thread::scope(|scope| {
            let arrival = ids.map(|id| Hold::at(&format!("midge::compaction::arrive::{id}")));
            let compute = ids.map(|id| Hold::at(&format!("midge::compaction::compute::{id}")));
            let receipt = ids.map(|id| Hold::at(&format!("midge::compaction::output::{id}")));
            let job = scope.spawn(|| engine.compact_all());
            for worker in &arrival {
                worker.wait();
            }
            let first = usize::from(schedule.reverse_arrival);
            for i in [first, 1 - first] {
                arrival[i].resume();
                compute[i].wait();
            }
            let family = engine.get_column_family(&campaign.family(2)).unwrap();
            let mut tx = engine
                .begin_tx(family.id(), TransactionMode::ReadWrite)
                .unwrap();
            tx.put(vec![0], b"during".to_vec(), None).unwrap();
            let sequence = tx
                .commit_with_sequence(cntryl_midge::WriteOptions::cloud_strict())
                .unwrap();
            engine.flush_cf(&family).unwrap();
            let winner = usize::from(schedule.reverse_release);
            compute[winner].resume();
            receipt[winner].wait();
            let frontiers = engine.metrics().get_durability_frontiers();
            assert!(frontiers.wal_cloud_durable_seq >= sequence);
            campaign.clock.advance(campaign.config.lease_ttl() * 2);
            campaign.view.process_crash();
            campaign.device.process_crash();
            receipt[winner].resume();
            compute[1 - winner].resume();
            receipt[1 - winner].resume();
            assert!(job.join().unwrap().is_err());
            (ids[winner], frontiers)
        });
        drop(engine);
        let id = campaign.history.commit(Commit {
            family: campaign.family(2),
            writes: vec![(vec![0], Some(b"during".to_vec()))],
            logging: Durability::Sync.logging(),
            acknowledged: true,
        });
        campaign.history.synced(id);
        campaign.device = CrashDevice::new();
        campaign.recover(Stop::FreshCache)?;
        Ok(result)
    }
}

#[test]
fn should_replay_publication_before_lease_loss_independent_of_worker_arrival() {
    // Arrange
    let _guard = crate::campaign_test_guard();
    let mut image = Campaign::publication_image();
    let mut observations = Vec::new();

    // Act
    for run in 0..5 {
        image.publication = Some(Schedule {
            reverse_arrival: run % 2 == 1,
            reverse_release: run == 4,
        });
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("replay");
        crate::images::save_image(&path, &image);
        let recorded = crate::images::load_image(&path);
        observations
            .push(Campaign::replay_publication(&recorded, recorded.publication.unwrap()).unwrap());
    }

    // Assert
    assert!(observations[..4]
        .iter()
        .all(|result| *result == observations[0]));
    assert_ne!(observations[0].0, observations[4].0);
}
