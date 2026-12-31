//! Source-only fragments of a broad table, published through the real catalog.

use super::test_fixture::{ConcurrentFixture, HANG_LIMIT};
use super::CompactionCoordinator;
use crate::compaction::strategy::CompactionPurpose;
use crate::compaction::{CompactionPlan, LeveledCompactionConfig};
use crate::runtime::actors::CompactionActor;
use crate::runtime::RuntimeMsg;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_table::memtable::SkipListMemtable;
use std::sync::Arc;

const SOURCE_KEYS: [&[u8]; 6] = [b"a0", b"b0", b"c0", b"d0", b"e0", b"f9"];
const TARGET_KEYS: [&[u8]; 6] = [b"a1", b"b1", b"c1", b"d1", b"e1", b"f1"];
const LATE_KEYS: [&[u8]; 4] = [b"z0", b"z1", b"z2", b"z3"];
const TARGET_BYTES: usize = 128 * 1024;

struct FragmentFixture {
    inner: ConcurrentFixture,
    source: String,
    targets: Vec<String>,
}

impl FragmentFixture {
    /// One broad source over six targets that exceed the work target together.
    fn new() -> MidgeResult<Self> {
        let mut inner = ConcurrentFixture::new(8 * 1024 * 1024, false)?;
        let mut targets = Vec::new();
        for key in TARGET_KEYS {
            let value = vec![key[0]; TARGET_BYTES];
            targets.push(inner.file(2, 0, key, &value, 1)?);
        }
        let rows = SkipListMemtable::new();
        for (sequence, key) in (100..).zip(SOURCE_KEYS) {
            rows.put_with_seq(key.to_vec(), vec![key[0]; 128], sequence, None)?;
        }
        let source = inner.flush_table(1, &Arc::new(rows), 110)?;
        inner.persist()?;
        let mut actor = CompactionActor::new_with_config(LeveledCompactionConfig {
            l0_file_count_threshold: 2,
            l1_target_size: 1,
            max_levels: 3,
            max_grandparent_overlap_bytes: 0,
            ..Default::default()
        });
        actor.set_execution_limits(64 * 1024, 8 * 1024 * 1024);
        actor.configure_work_target();
        inner.event_loop.actors.compaction_actor = actor;
        inner.event_loop.state.set_compaction_enabled(true);
        Ok(Self {
            inner,
            source,
            targets,
        })
    }

    fn plan(&mut self) -> MidgeResult<Option<CompactionPlan>> {
        let event_loop = &mut self.inner.event_loop;
        event_loop
            .actors
            .compaction_actor
            .check_manual_compaction(&event_loop.state)
    }

    fn fragment_plan(&mut self) -> MidgeResult<CompactionPlan> {
        let plan = self.plan()?.expect("fixture compaction debt");
        assert!(matches!(plan.purpose, CompactionPurpose::Fragment { .. }));
        assert_eq!(
            plan.input_files.as_slice(),
            std::slice::from_ref(&self.source)
        );
        assert_eq!((plan.source_level, plan.target_level), (1, 1));
        Ok(plan)
    }

    fn live(&self, name: &str) -> bool {
        let files = &self.inner.event_loop.state.manifest.files;
        files.iter().any(|file| file.name == name)
    }

    fn settle_source_fragment(&mut self) {
        // Advance the production compute and publication handlers without
        // also launching subsequent background jobs.
        let deadline = std::time::Instant::now() + HANG_LIMIT;
        while self.live(&self.source) {
            assert!(std::time::Instant::now() < deadline, "fragment publication");
            let event_loop = &mut self.inner.event_loop;
            event_loop.reap_compaction_compute_results();
            CompactionCoordinator::drain_publish_results(event_loop);
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    /// Compute the fragments, and stop before their publication.
    fn compute(&mut self) -> MidgeResult<(Vec<String>, Vec<String>)> {
        let plan = self.fragment_plan()?;
        self.inner.event_loop.launch_compaction(plan)?;
        let completion = self.inner.workers.recv_timeout(HANG_LIMIT);
        let Ok(RuntimeMsg::CompactionComplete {
            input_ssts,
            output_ssts,
            succeeded: true,
            ..
        }) = completion
        else {
            panic!("fragment compute did not succeed");
        };
        assert!(output_ssts.len() >= 2);
        Ok((input_ssts, output_ssts))
    }
}

fn expected_rows() -> Vec<(&'static [u8], Vec<u8>)> {
    let source = SOURCE_KEYS.map(|key| (key, vec![key[0]; 128]));
    let targets = TARGET_KEYS.map(|key| (key, vec![key[0]; TARGET_BYTES]));
    source.into_iter().chain(targets).collect()
}

#[test]
fn should_keep_every_row_when_critical_l0_work_interrupts_fragment_promotion() -> MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange
        let mut fixture = FragmentFixture::new()?;
        let limits = &mut fixture.inner.event_loop.state.limits;
        limits.l0_compaction_trigger = 2;
        limits.max_immutable_memtables = 1;
        let plan = fixture.fragment_plan()?;
        fixture.inner.event_loop.launch_compaction(plan)?;

        // Act: ingest becomes due while the source-only worker owns its slot.
        for key in LATE_KEYS {
            fixture.inner.file(0, 0, key, b"late", 200)?;
        }
        assert!(fixture.inner.event_loop.state.has_critical_l0_debt(0));
        fixture.settle_source_fragment();

        // Assert: the fragments replaced only their source, and L0 goes next.
        assert!(!fixture.live(&fixture.source));
        assert!(fixture.targets.iter().all(|target| fixture.live(target)));
        let next = fixture.plan()?.expect("L0 debt");
        assert_eq!(next.source_level, 0);
        fixture.inner.event_loop.launch_compaction(next)?;
        fixture.inner.drain();
        for round in 0.. {
            let Some(plan) = fixture.plan()? else { break };
            assert!(round < 64, "fragmentation must drain its debt");
            fixture.inner.event_loop.launch_compaction(plan)?;
            fixture.inner.drain();
        }
        let mut rows = expected_rows();
        rows.extend(LATE_KEYS.map(|key| (key, b"late".to_vec())));
        let rows: Vec<_> = rows.iter().map(|(key, value)| (*key, &value[..])).collect();
        fixture.inner.assert_rows(&rows)?;
        fixture.inner.restart(&rows)
    })
}

#[test]
fn should_reject_a_fragment_when_its_replacement_or_source_level_changed() -> MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange: real outputs, before their publication.
        let mut fixture = FragmentFixture::new()?;
        let (inputs, outputs) = fixture.compute()?;
        let event_loop = &mut fixture.inner.event_loop;
        let (_, _, good) =
            CompactionCoordinator::validate_publication_start(event_loop, &inputs, &outputs, 0, 1)?;
        let mut outside = good.clone();
        outside[0].smallest_key = Some(b"00".to_vec());
        let mut unsplit = vec![good[0].clone()];
        unsplit[0]
            .largest_key
            .clone_from(&good.last().unwrap().largest_key);

        // Act
        let refused = [outside, unsplit].map(|replacement| {
            CompactionCoordinator::validate_fragment_replacement(
                event_loop,
                &inputs,
                &replacement,
                0,
                1,
            )
        });
        let mut neighbor = event_loop.state.manifest.files[0].clone();
        neighbor.name = "neighbor.sst".into();
        neighbor.level = 1;
        neighbor.smallest_key = Some(b"b0".to_vec());
        neighbor.largest_key = Some(b"e0".to_vec());
        event_loop.state.manifest.test_mut().files.push(neighbor);
        let overlapped =
            CompactionCoordinator::validate_publication_start(event_loop, &inputs, &outputs, 0, 1);

        // Assert: nothing was published, and the source is still selected.
        for result in refused {
            assert!(matches!(result, Err(MidgeError::Fenced(_))), "{result:?}");
        }
        assert!(matches!(overlapped, Err(MidgeError::Fenced(_))));
        assert!(!event_loop.publication.publication_gate.is_active());
        let selection = event_loop.state.wal.local_catalog()?.selected(HANG_LIMIT)?;
        assert_eq!(selection.catalog().pending_count(), 0);
        assert_eq!(selection.catalog().tables().count(), 7);
        Ok(())
    })
}

#[test]
fn should_reject_a_fragment_when_its_source_identity_changed() -> MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange
        let mut fixture = FragmentFixture::new()?;
        let (inputs, outputs) = fixture.compute()?;
        let source = fixture.source.clone();
        let event_loop = &mut fixture.inner.event_loop;
        let files = &mut event_loop.state.manifest.test_mut().files;
        let source = files.iter_mut().find(|file| file.name == source).unwrap();
        source.size_bytes += 1;

        // Act
        let stale =
            CompactionCoordinator::validate_publication_start(event_loop, &inputs, &outputs, 0, 1);

        // Assert
        assert!(matches!(stale, Err(MidgeError::Aborted(message))
            if message == "compaction input identity or ordering changed; replan"));
        Ok(())
    })
}
