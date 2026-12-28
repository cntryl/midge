//! Order the private barrier with appends. Once rotation completes, the
//! uploader can read the immutable history without blocking the next group.
use super::{
    bounded, enqueue, invalid, with_effect, Arc, JournalWriter, Log, MidgeError, MidgeResult,
    Mutex, PendingWriterEffect, Progress, Request, RwLock, SegmentTail, SelectedWalPrefix, Sender,
    Worker, WriteAuthority,
};
use crate::selection::cache_authority::CacheCut;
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

impl CacheHandle {
    pub(super) fn new(writer: &JournalWriter) -> Self {
        Self {
            requests: writer.requests.clone(),
            progress: writer.progress.clone(),
            authority: writer.authority.clone(),
        }
    }

    pub(in crate::selection) fn seal(&self, deadline: &OperationDeadline) -> MidgeResult<CacheCut> {
        let (effect, _root) =
            PendingWriterEffect::admit(self.authority.read().clone(), None, deadline.remaining())?;
        if deadline.is_expired() {
            return Err(MidgeError::Timeout("cache seal admission expired".into()));
        }
        let (response, receipt) = bounded(1);
        enqueue(
            &self.requests,
            &self.progress,
            Request::SealCache(SealRequest { effect, response }),
        )?;
        receipt.recv_timeout(deadline.remaining()).map_err(|e| {
            MidgeError::OutcomeUnknown(format!("private seal receipt unavailable: {e}"))
        })?
    }
}

impl Worker {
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
        self.latest = None;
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
