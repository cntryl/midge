//! Order the private barrier with appends. Once rotation completes, the
//! uploader can read the immutable history without blocking the next group.
use super::{
    bounded, enqueue, invalid, with_effect, Arc, JournalWriter, Log, MidgeError, MidgeResult,
    Mutex, PendingWriterEffect, Progress, Receiver, Request, RwLock, SegmentTail,
    SelectedWalPrefix, Sender, Worker, WriteAuthority,
};
use crate::selection::cache_authority::{CacheCut, CacheGrant};
use cntryl_midge_core::common::OperationDeadline;

pub(in crate::selection) struct CacheHandle {
    requests: Sender<Request>,
    progress: Arc<Mutex<Progress>>,
    authority: Arc<RwLock<Option<WriteAuthority>>>,
}

pub(super) struct SealRequest {
    effect: PendingWriterEffect,
    response: Sender<MidgeResult<CacheCut>>,
}

pub(super) struct ExtendRequest {
    effect: PendingWriterEffect,
    grant: CacheGrant,
    response: Sender<MidgeResult<SelectedWalPrefix>>,
}

impl CacheHandle {
    pub(in crate::selection) fn needs_segment_after(&self, limit: u64) -> bool {
        let progress = self.progress.lock();
        progress.selected.segment_id == limit && progress.tail.last_seq.is_some()
    }

    pub(in crate::selection) fn ensure_running(&self) -> MidgeResult<()> {
        if self.progress.lock().stopped {
            return Err(MidgeError::Fenced("journal worker stopped".into()));
        }
        Ok(())
    }

    pub(super) fn new(writer: &JournalWriter) -> Self {
        Self {
            requests: writer.requests.clone(),
            progress: writer.progress.clone(),
            authority: writer.authority.clone(),
        }
    }

    pub(in crate::selection) fn seal(&self, deadline: &OperationDeadline) -> MidgeResult<CacheCut> {
        self.submit(deadline, |effect, response| {
            Request::SealCache(SealRequest { effect, response })
        })
    }

    /// [`Self::seal`] without waiting for the receipt. An error means that
    /// nothing was submitted.
    pub(in crate::selection) fn submit_seal(
        &self,
        timeout: std::time::Duration,
    ) -> MidgeResult<Receiver<MidgeResult<CacheCut>>> {
        let (effect, _root) =
            PendingWriterEffect::admit(self.authority.read().clone(), None, timeout)?;
        let (response, receipt) = bounded(1);
        let request = Request::SealCache(SealRequest { effect, response });
        enqueue(&self.requests, &self.progress, request)?;
        Ok(receipt)
    }

    pub(in crate::selection) fn extend(
        &self,
        grant: CacheGrant,
        deadline: &OperationDeadline,
    ) -> MidgeResult<SelectedWalPrefix> {
        self.submit(deadline, |effect, response| {
            Request::ExtendCache(ExtendRequest {
                effect,
                grant,
                response,
            })
        })
    }

    fn submit<T>(
        &self,
        deadline: &OperationDeadline,
        operation: impl FnOnce(PendingWriterEffect, Sender<MidgeResult<T>>) -> Request,
    ) -> MidgeResult<T> {
        let (effect, _root) =
            PendingWriterEffect::admit(self.authority.read().clone(), None, deadline.remaining())?;
        if deadline.is_expired() {
            return Err(MidgeError::Timeout(
                "cache request admission expired".into(),
            ));
        }
        let (response, receipt) = bounded(1);
        enqueue(&self.requests, &self.progress, operation(effect, response))?;
        receipt.recv_timeout(deadline.remaining()).map_err(|e| {
            MidgeError::OutcomeUnknown(format!("cache request receipt unavailable: {e}"))
        })?
    }
}

impl Worker {
    pub(super) fn extend_cache(&mut self, request: ExtendRequest) -> bool {
        let result = with_effect(request.effect, || {
            let Log::Cache(cache) = &mut self.log else {
                return Err(invalid("cache extension on a local journal"));
            };
            cache.extend(&request.grant)?;
            Ok(cache.selected()?.sequence_limit)
        })
        .map(|limit| {
            let mut progress = self.progress.lock();
            progress.selected.sequence_limit = limit;
            progress.selected
        });
        let failed = result.is_err();
        let _ = request.response.send(result);
        failed
    }

    pub(super) fn seal_cache(&mut self, request: SealRequest) -> bool {
        let result = with_effect(request.effect, || self.cache_cut());
        let failed = result
            .as_ref()
            .is_err_and(|e| !matches!(e, MidgeError::Busy(_)));
        let _ = request.response.send(result);
        failed
    }

    fn cache_cut(&mut self) -> MidgeResult<CacheCut> {
        let Log::Cache(cache) = &mut self.log else {
            return Err(invalid("cache seal on a local journal"));
        };
        // Rotation syncs all complete appends and atomically selects the
        // history head and the next header. Idle barriers consume no IDs.
        if !cache.journal.log.is_empty() {
            cache.rotate(*uuid::Uuid::new_v4().as_bytes())?;
            cntryl_midge_core::failpoints::fail_point!(
                "midge::wal::lose_writer_after_private_rotation",
                |_| Err(MidgeError::Fenced(
                    "lost private WAL writer after rotation".into()
                ))
            );
        }
        let root = cache.selected()?;
        let active = root.active.ok_or_else(|| invalid("missing cache WAL"))?;
        let next = SelectedWalPrefix {
            writer_epoch: root.epoch,
            segment_id: active.segment,
            end_offset: active.end,
            through: cache.journal.selected_through,
            sequence_limit: root.sequence_limit,
        };
        self.buffered = None;
        let mut progress = self.progress.lock();
        progress.tail = SegmentTail::default();
        progress.position = active.end;
        progress.selected = next;
        Ok(CacheCut {
            source: cache.authority.clone(),
            root: root.clone(),
            tip: cache.sealed_tip,
            next,
        })
    }
}
