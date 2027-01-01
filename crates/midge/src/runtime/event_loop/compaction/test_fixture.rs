//! A real local compaction loop and durable SST fixture shared by the compaction tests.

use super::{EventLoop, MidgeResult};
use crate::runtime::{ResponseRouter, RuntimeConfig, RuntimeMsg, RuntimeState};
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_durability::selection::local::{CatalogEdit, CatalogOutcome, TableFactory};
use cntryl_midge_table::memtable::SkipListMemtable;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Only ends a test that hangs. A slow machine does not reach it.
pub(super) const HANG_LIMIT: Duration = Duration::from_mins(2);

pub(super) struct ConcurrentFixture {
    pub(super) event_loop: EventLoop,
    pub(super) workers: crossbeam::channel::Receiver<RuntimeMsg>,
    pub(super) requests: crossbeam::channel::Receiver<RuntimeMsg>,
    pub(super) directory: tempfile::TempDir,
}

impl ConcurrentFixture {
    pub(super) fn new(memory: usize, debt: bool) -> MidgeResult<Self> {
        let directory = tempfile::tempdir()?;
        let fs = cntryl_midge_core::io::real::test_root(directory.path());
        let state = RuntimeState::try_from(crate::runtime::state::LocalStartup {
            db_path: directory.path(),
            fs,
            owner: [1; 16],
            memory: &ResourceBudget::new(128 * 1024 * 1024),
            timeout: HANG_LIMIT,
        })?;
        let (completed, workers) = crossbeam::channel::unbounded();
        let config = RuntimeConfig {
            compaction_concurrency: 2,
            flush_concurrency: 2,
            compaction_memory_limit: memory,
            background_compaction: debt,
            writer_epoch: state.writer_epoch,
            ..RuntimeConfig::default()
        };
        let mut event_loop = EventLoop::new(
            state,
            false,
            Arc::new(ResponseRouter::new()),
            &config,
            crate::runtime::event_loop::FlushWorkerMode::Background(completed),
        )?;
        let mut config = crate::compaction::LeveledCompactionConfig::default();
        if debt {
            config.l1_target_size = 1;
            config.level_multiplier = 1;
        }
        let mut actor = crate::runtime::actors::CompactionActor::new_with_config(config);
        // These fixtures exercise physical compute rather than a legal
        // metadata-only move of their tiny disjoint immutable sources.
        actor.set_execution_limits(128, memory);
        actor.configure_concurrency(2)?;
        actor.configure_work_target();
        event_loop.actors.compaction_actor = actor;
        Ok(Self {
            event_loop,
            workers,
            requests: crossbeam::channel::never(),
            directory,
        })
    }

    pub(super) fn file(
        &mut self,
        level: u32,
        _generation: u64,
        key: &[u8],
        value: &[u8],
        sequence: u64,
    ) -> MidgeResult<String> {
        let source = Arc::new(SkipListMemtable::new());
        source.put_with_seq(key.to_vec(), value.to_vec(), sequence, None)?;
        self.flush_table(level, &source, sequence)
    }

    pub(super) fn flush_table(
        &mut self,
        level: u32,
        source: &Arc<SkipListMemtable>,
        sequence: u64,
    ) -> MidgeResult<String> {
        use cntryl_midge_core::codec::CompressionPolicy;
        let state = &mut self.event_loop.state;
        let catalog = state.wal.local_catalog()?;
        let cut = catalog.selected(HANG_LIMIT)?;
        let through = sequence.max(cut.catalog().family_frontier(0)? + 1);
        let factory = TableFactory::from_selection(&cut, 0, 64 * 1024, CompressionPolicy::None)?;
        let budget = state.local_view_budget()?;
        let built = factory
            .flush(source, through, &budget)?
            .retain(source.clone())?;
        let table = built.table().id();
        let publish = |edit| -> MidgeResult<()> {
            let id = *uuid::Uuid::new_v4().as_bytes();
            let current = catalog.selected(HANG_LIMIT)?;
            let receipt = catalog.publish(current.root(), id, edit, HANG_LIMIT)?;
            assert_eq!(receipt, CatalogOutcome::Published);
            Ok(())
        };
        publish(CatalogEdit::Flush { built, through })?;
        for target in 1..=level {
            publish(CatalogEdit::Promote {
                inputs: vec![table.table],
                family: 0,
                level: target,
            })?;
        }
        let installed = Arc::new(catalog.selected(HANG_LIMIT)?);
        state.sequence = through;
        state.applied_sequence = through;
        state.install_local_views(installed, &budget)?;
        Ok(table.name())
    }

    pub(super) fn persist(&mut self) -> MidgeResult<()> {
        assert_eq!(
            self.event_loop
                .state
                .local_selection()?
                .catalog()
                .tables()
                .count(),
            self.event_loop.state.manifest.files.len()
        );
        self.event_loop.publish_snapshot();
        Ok(())
    }

    pub(super) fn assert_rows(&mut self, rows: &[(&[u8], &[u8])]) -> MidgeResult<()> {
        let snapshot = self
            .event_loop
            .create_read_snapshot(0)
            .expect("default family snapshot");
        let sequence = self.event_loop.state.applied_sequence;
        for &(key, value) in rows {
            assert_eq!(snapshot.get(key, sequence)?.as_deref(), Some(value));
        }
        let mut expected: Vec<_> = rows
            .iter()
            .map(|(key, value)| (key.to_vec(), value.to_vec()))
            .collect();
        expected.sort_unstable();
        assert_eq!(snapshot.range_scan(b"", b"", sequence)?, expected);
        Ok(())
    }

    pub(super) fn progress(&mut self) {
        self.event_loop
            .run_turn_for_test(&self.workers, &self.requests);
    }

    /// Run turns until nothing is left, including a message that waited behind
    /// a publication. The last turn restores it and the next one handles it.
    pub(super) fn drain(&mut self) {
        let deadline = Instant::now() + HANG_LIMIT;
        while self.event_loop.actors.compaction_actor.active_count() > 0
            || self
                .event_loop
                .publication
                .compaction_publication
                .is_active()
            || self.event_loop.routing.pending_msg.is_some()
        {
            assert!(
                Instant::now() < deadline,
                "all accepted compute/publication owners must settle"
            );
            self.progress();
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    pub(super) fn restart(self, rows: &[(&[u8], &[u8])]) -> MidgeResult<()> {
        let Self {
            event_loop,
            directory,
            ..
        } = self;
        drop(event_loop);
        let clock = cntryl_midge_core::simulation::clock::SimulatedClock::new();
        clock.advance(Duration::from_mins(5));
        let mut reopened = crate::Engine::open(
            crate::OpenOptions::local(directory.path())
                .lease_clock_for_testing(Arc::new(clock))
                .background_compaction_for_testing(false)
                .compaction_concurrency_for_testing(2)
                .build()?,
        )?;
        let cf = reopened.get_column_family("default").unwrap();
        let transaction = reopened.begin_tx(cf.id(), crate::TransactionMode::ReadOnly)?;
        for &(key, value) in rows {
            assert_eq!(transaction.get(key)?.as_deref(), Some(value));
        }
        let scanned = transaction.scan(&crate::Query::new())?.try_collect()?;
        let mut expected: Vec<_> = rows
            .iter()
            .map(|(key, value)| (key.to_vec(), value.to_vec()))
            .collect();
        expected.sort_unstable();
        assert_eq!(
            scanned
                .into_iter()
                .map(|(key, value)| (key.to_vec(), value.to_vec()))
                .collect::<Vec<_>>(),
            expected
        );
        drop(transaction);
        reopened.shutdown(HANG_LIMIT)?;
        Ok(())
    }
}
