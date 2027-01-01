use super::{Arc, EventLoop, FlushIdentity};
use cntryl_midge_core::telemetry::spans::number;

impl EventLoop {
    pub(super) fn record_published_flush(&self, flush_id: u64, bytes: u64) {
        if let Some((_, flush)) = self.state.immutable_flush_by_id(flush_id) {
            flush.span.record("midge.flush.bytes", number(bytes));
            flush.span.record("midge.sst.files_written", 1_i64);
            self.state.diagnostics.record(|m| {
                m.record_flush_latency(flush.started_at.elapsed());
                #[cfg(feature = "otel")]
                m.record_flush_bytes(bytes);
            });
        }
    }

    pub(super) fn validate_flush_completion(
        &self,
        identity: FlushIdentity,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.validate_flush_owner(identity)?;
        if let Some(store) = &self.authority.fencing.leader_store {
            store
                .validate_epoch(
                    self.authority
                        .fencing
                        .leader_holder_id
                        .as_deref()
                        .unwrap_or_default(),
                    identity.writer_epoch,
                )
                .map_err(|error| {
                    error.into_validation_error(&format!(
                        "flush {} writer validation",
                        identity.flush_id
                    ))
                })?;
        }
        self.check_lease_health()?;
        Ok(())
    }

    pub(in crate::runtime::event_loop) fn validate_flush_owner(
        &self,
        identity: FlushIdentity,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.check_lease_health()?;
        if identity.writer_epoch != self.authority.fencing.writer_epoch {
            return Err(cntryl_midge_core::common::MidgeError::Fenced(format!(
                "flush {} epoch {} does not match runtime epoch {}",
                identity.flush_id, identity.writer_epoch, self.authority.fencing.writer_epoch
            )));
        }
        let Some((cf_id, flush)) = self.state.immutable_flush_by_id(identity.flush_id) else {
            return Err(cntryl_midge_core::common::MidgeError::Fenced(format!(
                "flush {} is no longer owned by this runtime",
                identity.flush_id
            )));
        };
        if cf_id != identity.cf_id
            || flush.writer_epoch != identity.writer_epoch
            || flush.sequence != identity.sequence
        {
            return Err(cntryl_midge_core::common::MidgeError::Fenced(format!(
                "flush {} completion identity is stale",
                identity.flush_id
            )));
        }
        Ok(())
    }

    /// Replace a flushed memtable with its tables in the readers that hold it,
    /// so an idle reader does not keep it charged. On any failure the readers
    /// keep the memtable.
    ///
    /// Call this only once no new capture can reach `memtable`.
    fn move_readers_to_tables(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        memtable: &Arc<cntryl_midge_table::memtable::SkipListMemtable>,
        names: &[String],
    ) {
        // Nothing else holds it, so nothing can hand it out again.
        if Arc::strong_count(memtable) == 1 {
            return;
        }
        match self.state.flush_switch(cf_id, memtable, names) {
            Ok(switch) => self.state.snapshot_pins.switch_readers(switch),
            Err(error) => {
                tracing::warn!(%error, cf_id, "readers keep a flushed memtable");
            }
        }
    }

    pub(super) fn settle_installed_flush(
        &mut self,
        identity: FlushIdentity,
        names: &[String],
        size_bytes: u64,
    ) {
        let Some((cf_id, flush)) = self.state.immutable_flush_by_id(identity.flush_id) else {
            self.actors.flush_actor.finish_pipeline(identity.flush_id);
            return;
        };
        let accounting = flush.accounting;
        #[cfg(feature = "otel")]
        let flush_origin = cntryl_midge_core::telemetry::CallerSpan::from_span(flush.span.clone());
        let frozen = Arc::clone(&flush.memtable);
        let observed_attempt = self
            .state
            .finish_flush_publication_attempt(identity.flush_id, false);
        let completed = self.state.complete_immutable_flush(cf_id, &frozen);
        if let Some(removed_size) = completed {
            if let Some(started) = accounting.started {
                self.state.metadata_accounting().flush_committed(
                    accounting.origin,
                    self.state.metadata_medium(),
                    size_bytes,
                    started.elapsed(),
                );
                self.state
                    .metadata_accounting()
                    .selected_checkpoint_committed(accounting.origin, self.state.metadata_medium());
            } else {
                self.state
                    .metadata_accounting()
                    .invalidate_missing_publication_start();
            }
            if !observed_attempt {
                self.state
                    .metadata_accounting()
                    .invalidate_missing_publication_start();
            }
            self.state.total_memtable_bytes =
                self.state.total_memtable_bytes.saturating_sub(removed_size);
        } else {
            self.state
                .metadata_accounting()
                .invalidate_missing_publication_start();
        }
        if let Err(error) = self.refresh_cloud_flush_headroom() {
            tracing::warn!(%error, "flush staging headroom awaits output retirement");
        }
        self.actors.flush_actor.finish_pipeline(identity.flush_id);
        self.publish_snapshot();
        // Before the waiters wake: they look at what readers still hold.
        if completed.is_some() {
            self.move_readers_to_tables(cf_id, &frozen, names);
        }
        drop(frozen);
        self.refresh_write_stall_timing();
        self.wake_write_stall_waiters();
        self.complete_flush_waiters(cf_id);
        let name = names.last().map_or("", String::as_str);
        #[cfg(feature = "otel")]
        flush_origin.in_scope(|| self.schedule_compaction_after_flush_publication(name));
        #[cfg(not(feature = "otel"))]
        self.schedule_compaction_after_flush_publication(name);
    }
}
