//! Split local rotation from remote publication. The worker receives only
//! the next immutable prefix. The owner retains the live writer and the cut.
use super::{
    invalid, CacheBarrier, Link, MidgeError, MidgeResult, OperationDeadline, Prefix, ReadFs,
    ResourceBudget, ResourceReservation, Stage, StagedWal, UploadPlan, Writer,
};
use crate::selection::{
    cache_authority::CacheCut, history::visit_prefixes, wal::initial_prefix, Fingerprint,
};
use std::sync::Arc;

/// Only the final selection proves remote coverage of the whole local cut.
pub(in crate::selection) enum CachePublication {
    Stage(CacheUpload),
    Selected(CacheBarrier),
}

/// A single verified predecessor and its immutable local successor. An
/// upload worker can retry these exact bytes without any writer authority.
pub(in crate::selection) struct CacheUpload {
    fs: Arc<dyn ReadFs>,
    plan: UploadPlan,
    cut: Fingerprint,
    previous: Option<Link>,
    prefix: Prefix,
    link: Link,
}

/// Provider evidence for one step of a specific private barrier. Keep the
/// upload reservation until the owner has consumed the proof.
pub(in crate::selection) struct StagedCacheWal {
    cut: Fingerprint,
    wal: StagedWal,
    _resident: ResourceReservation,
}

impl CacheUpload {
    pub fn segment(&self) -> u64 {
        self.prefix.segment
    }

    pub fn bytes(&self) -> u64 {
        self.prefix.end
    }

    /// Verify a previous upload or create and verify the sealed object.
    /// This never extends the shared history.
    ///
    /// # Errors
    /// Refuses pressure, changed bytes, invalid links and provider failures.
    pub fn stage(
        &self,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<StagedCacheWal> {
        cntryl_midge_core::failpoints::fail_point!("midge::cloud::before_wal_upload");
        cntryl_midge_core::failpoints::fail_point!("midge::cloud::inject_fail_wal_upload", |_| {
            Err(MidgeError::Io(std::io::Error::other(
                "cloud WAL upload failed",
            )))
        });
        let (wal, resident) = self.plan.stage_prefix(
            self.fs.as_ref(),
            self.prefix,
            self.previous,
            memory,
            deadline,
            Stage::Recover,
        )?;
        if wal.proof.summary.link != self.link {
            return Err(invalid("uploaded WAL differs from its sealed cache link"));
        }
        Ok(StagedCacheWal {
            cut: self.cut,
            wal,
            _resident: resident,
        })
    }
}

impl CacheCut {
    /// The newest segment this cut must publish.
    pub(in crate::selection) fn sealed_segment(&self) -> Option<u64> {
        self.tip.map(|link| link.segment)
    }

    fn check_position(&self, writer: &Writer) -> MidgeResult<()> {
        let active = self
            .root
            .active
            .ok_or_else(|| invalid("missing cache WAL"))?;
        if self.root.database != writer.selected.database
            || self.root.owner != writer.current.owner
            || self.root.epoch != writer.current.epoch
            || self.next.writer_epoch != self.root.epoch
            || self.next.segment_id != active.segment
            || self.next.end_offset != active.end
            || self.next.sequence_limit != self.root.sequence_limit
            || active != initial_prefix(&self.root, active.segment, self.tip)?
        {
            return Err(invalid("private barrier position or owner"));
        }
        // A fresh idle cache can start at the reservation floor of its
        // predecessor. A newly sealed transaction must match the worker cut.
        if self.tip != writer.tip {
            let last = self.tip.ok_or_else(|| invalid("missing private tip"))?;
            if self.next.through != last.last_sequence.max(writer.sequence_floor) {
                return Err(invalid("private seal sequence differs from its tip"));
            }
        }
        Ok(())
    }

    // Resolve against the captured history, even if the worker has since
    // rotated again. The following header supplies the entire expected link.
    fn successor(&self, fs: &dyn ReadFs, tip: Option<Link>) -> MidgeResult<(Prefix, Link)> {
        let mut pending = None;
        let mut next = None;
        visit_prefixes(fs, &self.root, |prefix, previous| {
            if let Some(sealed) = pending.take() {
                next = Some((
                    sealed,
                    previous.ok_or_else(|| invalid("missing cache link"))?,
                ));
            }
            if Some(prefix) == self.root.active {
                if previous != self.tip {
                    return Err(invalid("private seal does not match its history"));
                }
            } else if previous == tip {
                pending = Some(prefix);
            }
            Ok(())
        })?;
        next.ok_or_else(|| invalid("private barrier diverges from remote WAL"))
    }
}

impl Writer {
    /// Order a local barrier behind complete appends. The returned successor
    /// is usable immediately, before any provider I/O.
    ///
    /// # Errors
    /// Refuses expired authority, missing workers or an uncertain rotation.
    pub(in crate::selection) fn seal_cache(
        &mut self,
        deadline: &OperationDeadline,
    ) -> MidgeResult<CacheCut> {
        self.check()?;
        let cache = self
            .cache
            .as_ref()
            .ok_or_else(|| MidgeError::Busy("no private WAL cache".into()))?;
        let worker = cache
            .worker
            .get()
            .ok_or_else(|| MidgeError::Busy("no private WAL worker".into()))?;
        let cut = worker.seal(deadline).inspect_err(|error| {
            if matches!(error, MidgeError::OutcomeUnknown(_)) {
                self.fenced = true;
                self.loss = Some(format!("private WAL seal failed: {error}"));
                cache.fence();
            }
        })?;
        cache.check()?;
        Ok(cut)
    }

    /// Return the first unpublished prefix of this exact cut, or its final
    /// barrier if the whole cut is already selected. No remote I/O occurs.
    ///
    /// # Errors
    /// Refuses a foreign, expired, divergent or superseded private cut.
    pub(in crate::selection) fn cache_publication(
        &self,
        cut: &CacheCut,
    ) -> MidgeResult<CachePublication> {
        self.check()?;
        let cache = self
            .cache
            .as_ref()
            .filter(|cache| cut.source.ptr_eq(&Arc::downgrade(cache)))
            .ok_or_else(|| MidgeError::Fenced("foreign private WAL barrier".into()))?;
        cut.check_position(self)?;
        if self.tip == cut.tip {
            return Ok(CachePublication::Selected(CacheBarrier {
                selected: self.selected.clone(),
                tip: self.tip,
                next: cut.next,
            }));
        }
        let (prefix, link) = cut.successor(cache.fs.as_ref(), self.tip)?;
        Ok(CachePublication::Stage(CacheUpload {
            fs: cache.fs.clone(),
            plan: self.upload_plan()?,
            cut: cut.root.identity()?,
            previous: self.tip,
            prefix,
            link,
        }))
    }

    /// Publish one staged successor, then resolve the remaining obligation.
    /// The caller may have already appended to a newer local prefix.
    ///
    /// # Errors
    /// Rejects stale or mismatched evidence before selection. An uncertain
    /// control replacement fences both the writer and the cache.
    pub(in crate::selection) fn publish_cache_upload(
        &mut self,
        cut: &CacheCut,
        staged: &StagedCacheWal,
        deadline: &OperationDeadline,
    ) -> MidgeResult<CachePublication> {
        let CachePublication::Stage(expected) = self.cache_publication(cut)? else {
            return Err(MidgeError::Fenced(
                "private WAL cut already selected".into(),
            ));
        };
        if staged.cut != expected.cut
            || staged.wal.previous != expected.previous
            || staged.wal.prefix != expected.prefix
            || staged.wal.proof.summary.link != expected.link
        {
            return Err(MidgeError::Fenced("stale private WAL upload".into()));
        }
        self.publish_wal(*uuid::Uuid::new_v4().as_bytes(), &staged.wal, deadline)?;
        let progress = self.cache_publication(cut)?;
        if matches!(progress, CachePublication::Selected(_)) {
            // Retire only the shared prefix confirmed by the control CAS.
            // The worker preserves later appends and outstanding sync tickets.
            self.refresh_cache(deadline)?;
        }
        Ok(progress)
    }

    /// Seal the queued private prefix, then publish it in predecessor order.
    /// Run outside the WAL worker. Only a returned barrier attests to remote
    /// selection.
    ///
    /// # Errors
    /// Withholds the barrier on pressure, stale authority, incomplete history
    /// or any uncertain local or provider result.
    pub fn drain_cache(
        &mut self,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<CacheBarrier> {
        let cut = self.seal_cache(deadline)?;
        self.publish_cache(&cut, memory, deadline)
    }

    pub(in crate::selection) fn publish_cache(
        &mut self,
        cut: &CacheCut,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<CacheBarrier> {
        loop {
            let stage = |_: &mut Self, upload: CacheUpload, limit: &_| upload.stage(memory, limit);
            if let Some(barrier) = self.publish_next(cut, || *deadline, stage)? {
                return Ok(barrier);
            }
        }
    }

    /// Publish one segment that `cut` still owes, or return its barrier once
    /// none is left. A cut can owe any number of segments after an outage, so
    /// the control worker serves other requests between them.
    ///
    /// The upload and the control change each run under their own
    /// `step_deadline`. A deadline they shared could end during the control
    /// change, whose outcome would then be uncertain and fence the writer.
    pub(in crate::selection::remote) fn publish_next(
        &mut self,
        cut: &CacheCut,
        step_deadline: impl Fn() -> OperationDeadline,
        stage: impl FnOnce(&mut Self, CacheUpload, &OperationDeadline) -> MidgeResult<StagedCacheWal>,
    ) -> MidgeResult<Option<CacheBarrier>> {
        let progress = match self.cache_publication(cut)? {
            CachePublication::Stage(upload) => {
                let staged = stage(self, upload, &step_deadline())?;
                self.publish_cache_upload(cut, &staged, &step_deadline())?
            }
            selected @ CachePublication::Selected(_) => selected,
        };
        Ok(match progress {
            CachePublication::Selected(barrier) => Some(barrier),
            CachePublication::Stage(_) => None,
        })
    }
}
