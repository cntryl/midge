use super::EventLoop;
use cntryl_midge_durability::metadata::accounting::Origin;

/// SST names one journal append and mirror reserve at a time.
const SST_NAME_RESERVATION_BLOCK: u64 = 16;
const SST_NAME_PREFETCH_REMAINING: u64 = SST_NAME_RESERVATION_BLOCK / 2;

impl EventLoop {
    pub(super) fn sst_name_waits_for_metadata_mirror(&self, cf_id: u32, name: u64) -> bool {
        self.actors.cloud_coordinator.metadata_mirror.is_running()
            && self
                .state
                .sst_names
                .reserved_through
                .get(&cf_id)
                .is_none_or(|bound| name >= *bound)
    }

    pub(super) fn can_resume_reserved_compaction(
        &self,
        plan: &crate::compaction::CompactionPlan,
    ) -> bool {
        !self.publication.publication_gate.is_active()
            && self
                .actors
                .cloud_coordinator
                .cloud_wal_prune_worker
                .is_none()
            && self
                .actors
                .compaction_actor
                .can_admit_plan(plan, &self.state.manifest.files)
    }

    fn reserved_compaction_position(&self) -> Option<usize> {
        self.actors
            .cloud_coordinator
            .metadata_mirror
            .pending_compactions
            .iter()
            .position(|(plan, _)| {
                !self.sst_name_waits_for_metadata_mirror(plan.cf_id, plan.output_seq)
                    && self.can_resume_reserved_compaction(plan)
            })
    }

    pub(super) fn has_ready_reserved_compaction(&self) -> bool {
        self.reserved_compaction_position().is_some()
    }

    pub(super) fn resume_reserved_compaction_if_ready(&mut self) {
        if let Some(position) = self.reserved_compaction_position() {
            let (plan, deadline) = self
                .actors
                .cloud_coordinator
                .metadata_mirror
                .pending_compactions
                .remove(position)
                .expect("selected pending compaction");
            self.resume_compaction_after_metadata_mirror(plan, deadline, Ok(()));
        }
    }

    /// Flush and compaction share one per-family creation order. Data/WAL
    /// sequence numbers are independent from immutable filename generations.
    pub(super) fn next_sst_name(
        &mut self,
        cf_id: u32,
    ) -> cntryl_midge_core::common::MidgeResult<u64> {
        if let Some(next) = self.state.sst_names.next_name(cf_id) {
            return Ok(next);
        }
        let mut next = self
            .state
            .manifest
            .next_sst_seqs
            .get(&cf_id)
            .copied()
            .unwrap_or(1);
        if self.actors.cloud_coordinator.hybrid_storage.is_none() {
            // Local-only historical compactions did not reserve the shared
            // counter. Seed once from existing and retired immutable names.
            for file in self
                .state
                .manifest
                .files
                .iter()
                .chain(self.state.manifest.retired_ssts.values())
                .filter(|file| file.cf_id == cf_id)
            {
                let generation = cntryl_midge_core::cloud_layout::parse_file_name(&file.name)
                    .map(|(_, _, generation)| generation)
                    .or_else(|| {
                        cntryl_midge_core::cloud_layout::parse_compaction_file_name(&file.name)
                            .map(|(_, _, generation, _)| generation)
                    })
                    .unwrap_or(0)
                    .max(file.sst_seq);
                next = next.max(generation.checked_add(1).ok_or_else(|| {
                    cntryl_midge_core::common::MidgeError::ResourceLimit(
                        "SST filename allocation exhausted".into(),
                    )
                })?);
            }
        }
        self.state.sst_names.cursor.insert(cf_id, next);
        Ok(next)
    }

    pub(super) fn consume_sst_name(
        &mut self,
        cf_id: u32,
        name: u64,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        if self.next_sst_name(cf_id)? != name {
            return Err(cntryl_midge_core::common::MidgeError::Fenced(
                "SST name cursor changed before admission".into(),
            ));
        }
        if self
            .state
            .sst_names
            .reusable
            .get_mut(&cf_id)
            .is_some_and(|names| names.remove(&name))
        {
            if self
                .state
                .sst_names
                .reusable
                .get(&cf_id)
                .is_some_and(std::collections::BTreeSet::is_empty)
            {
                self.state.sst_names.reusable.remove(&cf_id);
            }
            self.state.compaction_output_generation =
                self.state.compaction_output_generation.max(name);
            return Ok(());
        }
        let next = name.checked_add(1).ok_or_else(|| {
            cntryl_midge_core::common::MidgeError::ResourceLimit(
                "SST filename allocation exhausted".into(),
            )
        })?;
        self.state.sst_names.cursor.insert(cf_id, next);
        if self.actors.cloud_coordinator.hybrid_storage.is_none() {
            self.state.manifest.advance_next_sst_seq(cf_id, next);
        }
        self.state.compaction_output_generation = self.state.compaction_output_generation.max(name);
        Ok(())
    }

    pub(super) fn release_unadmitted_compaction_sst_name(
        &mut self,
        cf_id: u32,
        name: u64,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        let Some(cursor) = self.state.sst_names.cursor.get(&cf_id).copied() else {
            return Err(cntryl_midge_core::common::MidgeError::Fenced(
                "compaction SST cursor disappeared before reservation retry".into(),
            ));
        };
        if name < cursor
            && !self
                .state
                .sst_names
                .reusable
                .entry(cf_id)
                .or_default()
                .insert(name)
        {
            return Err(cntryl_midge_core::common::MidgeError::Fenced(
                "compaction SST name was released without an owner".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn allocate_compaction_sst_name(
        &mut self,
        cf_id: u32,
    ) -> cntryl_midge_core::common::MidgeResult<u64> {
        let name = self.next_sst_name(cf_id)?;
        self.consume_sst_name(cf_id, name)?;
        Ok(name)
    }

    /// Reserve the next flush block while no publication owns the control
    /// turn. Completion, rather than this journal append, admits its names.
    pub(super) fn prefetch_flush_sst_names_if_due(&mut self) {
        let mirror = &mut self.actors.cloud_coordinator.metadata_mirror;
        mirror.prefetch_waiting = false;
        if self.actors.cloud_coordinator.hybrid_storage.is_none()
            || self.optional_metadata_work_blocked()
            || self.compaction_compute_owned()
            || !self.state.sst_names.reservation_retry.is_ready()
        {
            return;
        }
        let mut families = std::iter::once(0).chain(
            self.state
                .manifest
                .column_families
                .iter()
                .filter(|family| family.deleted_at.is_none())
                .map(|family| family.id),
        );
        let candidate = families.find_map(|cf_id| self.flush_name_prefetch_candidate(cf_id));
        let Some((cf_id, cursor, bound)) = candidate else {
            return;
        };
        // Only one mirror runs at a time. Meeting it is no failure of the
        // store, so nothing backs off: the next pass after it ends reserves.
        let mirror = &mut self.actors.cloud_coordinator.metadata_mirror;
        if mirror.is_running() {
            mirror.prefetch_waiting = true;
            return;
        }
        // A prewarm must retain the current first usable name before its
        // journal raises next_sst_seqs. Otherwise the later flush would start
        // at that new durable bound and skip the entire prefetched block.
        self.state.sst_names.cursor.entry(cf_id).or_insert(cursor);
        let result =
            self.begin_sst_name_reservation(cf_id, bound.max(cursor), None, Origin::Administration);
        match result {
            Err(error) => {
                self.state.sst_names.reservation_failed();
                tracing::debug!(%error, cf_id, "SST name prefetch retained for retry");
            }
            Ok(false) => self.state.sst_names.reservation_succeeded(),
            // The running mirror reports its own result.
            Ok(true) => {}
        }
    }

    fn flush_name_prefetch_candidate(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> Option<(cntryl_midge_core::types::ColumnFamilyId, u64, u64)> {
        let cursor = self.state.sst_names.next_name(cf_id).unwrap_or_else(|| {
            self.state
                .manifest
                .next_sst_seqs
                .get(&cf_id)
                .copied()
                .unwrap_or(1)
        });
        let bound = self
            .state
            .sst_names
            .reserved_through
            .get(&cf_id)
            .copied()
            .unwrap_or(0);
        (bound.saturating_sub(cursor) <= SST_NAME_PREFETCH_REMAINING)
            .then_some((cf_id, cursor, bound))
    }

    /// Persist an SST filename allocation before the object can exist
    /// remotely. After a crash between upload and publication, a replacement
    /// must never reuse the orphan's name: immutable publication rejects an
    /// existing object with different bytes, which would wedge it forever.
    ///
    /// A name is covered only once its reservation is both journaled and
    /// mirrored by this session (`SstNameAllocation::reserved_through`).
    /// `manifest.next_sst_seqs` alone is not enough: a failed mirror leaves it
    /// raised locally while cloud metadata never saw it. Otherwise reserve a
    /// block of names with one journal append and one mirror, so the next
    /// flushes reserve nothing. The journal replays on open, so no snapshot is
    /// needed (#491).
    #[cfg(test)]
    pub(super) fn reserve_sst_name_durably(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        sst_seq: u64,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.reserve_sst_name_with_origin(cf_id, sst_seq, None, Origin::CompactionBeforeGc)
    }

    #[cfg(test)]
    pub(super) fn reserve_sst_name_durably_within(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        sst_seq: u64,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.reserve_sst_name_with_origin(
            cf_id,
            sst_seq,
            Some(deadline),
            Origin::CompactionBeforeGc,
        )
    }

    pub(super) fn reserve_sst_name_durably_for(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        sst_seq: u64,
        origin: Origin,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.reserve_sst_name_with_origin(cf_id, sst_seq, None, origin)
    }

    fn reserve_sst_name_with_origin(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        sst_seq: u64,
        deadline: Option<&cntryl_midge_core::common::OperationDeadline>,
        origin: Origin,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        if self.begin_sst_name_reservation(cf_id, sst_seq, deadline, origin)? {
            return Err(cntryl_midge_core::common::MidgeError::Busy(
                "SST filename reservation publication pending".into(),
            ));
        }
        Ok(())
    }

    /// Retains a pending mirror before any output is admitted remotely.
    pub(super) fn begin_sst_name_reservation(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        sst_seq: u64,
        deadline: Option<&cntryl_midge_core::common::OperationDeadline>,
        origin: Origin,
    ) -> cntryl_midge_core::common::MidgeResult<bool> {
        check_reservation_deadline(deadline)?;
        let reserved_through = self
            .state
            .sst_names
            .reserved_through
            .get(&cf_id)
            .copied()
            .unwrap_or(0);
        if sst_seq < reserved_through {
            return Ok(false);
        }
        // The mirror below could not start while another one runs. Refuse
        // before the journal edit, or every attempt would append and sync one.
        if self.actors.cloud_coordinator.metadata_mirror.is_running() {
            return Err(cntryl_midge_core::common::MidgeError::Busy(
                "SST filename reservation waits for the running metadata mirror".into(),
            ));
        }
        // The mirror below publishes local metadata files; never publish
        // them while memory is known to be behind disk (#500). Reload first,
        // so the counter read next is the reloaded one.
        self.state.sync_metadata_with_journal()?;
        check_reservation_deadline(deadline)?;
        let durable_next = self
            .state
            .manifest
            .next_sst_seqs
            .get(&cf_id)
            .copied()
            .unwrap_or(1);
        // Never lower the counter: the edit replays as a max, and memory must
        // match what the journal replays.
        let next_seq = if sst_seq < durable_next {
            durable_next
        } else {
            sst_seq
                .checked_add(SST_NAME_RESERVATION_BLOCK)
                .ok_or_else(|| {
                    cntryl_midge_core::common::MidgeError::ResourceLimit(
                        "SST filename allocation exhausted".into(),
                    )
                })?
                .max(durable_next)
        };
        if next_seq > durable_next {
            let edit_id = self.state.manifest_store.append_for(
                origin,
                &cntryl_midge_durability::metadata::ManifestEdit::BumpNextSstSeq {
                    cf_id,
                    next_seq,
                },
            )?;
            self.state.manifest.set_next_sst_seq(cf_id, next_seq);
            self.state.manifest.note_applied_journal_edit(edit_id);
        }
        let mirror_deadline = deadline
            .copied()
            .unwrap_or_else(|| self.event_loop_cloud_deadline());
        if self.start_metadata_mirror(
            super::metadata_mirror::MirrorContinuation::SstReservation {
                cf_id,
                next_seq,
                origin,
            },
            mirror_deadline,
        )? {
            return Ok(true);
        }
        check_reservation_deadline(deadline)?;
        self.state
            .sst_names
            .reserved_through
            .insert(cf_id, next_seq);
        Ok(false)
    }
}

#[cfg(test)]
mod tests;

fn check_reservation_deadline(
    deadline: Option<&cntryl_midge_core::common::OperationDeadline>,
) -> cntryl_midge_core::common::MidgeResult<()> {
    if deadline.is_some_and(cntryl_midge_core::common::OperationDeadline::is_expired) {
        return Err(cntryl_midge_core::common::MidgeError::Timeout(
            "SST filename reservation exceeded the caller deadline".into(),
        ));
    }
    Ok(())
}
