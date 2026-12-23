//! Upload admission: the order uploads start in, and the memory each holds.

use super::upload_body::BodyKind;
use super::{mpsc, Arc, Duration, StorageBackend, UploadState};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::MidgeResult;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Weak;

/// Memory left free beside an oversized upload, which charges more while it
/// runs: receipts of its parts, and stacks of completion adapters.
const RELATED_CHARGES: usize = 1024 * 1024;

/// How often an upload that waits for memory looks again. Reservations end on
/// provider threads that know nothing of the waiting worker.
const MEMORY_POLL: Duration = Duration::from_millis(5);

/// The body an upload sends, and the memory it holds for that.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct UploadPlan {
    kind: BodyKind,
    bytes: usize,
}

impl UploadPlan {
    /// Every plan fits an empty pool of `limit` bytes, together with
    /// [`related_charges`]. A segment is durable locally before it gets here,
    /// so there is no size at which its upload may be refused.
    fn new(size_bytes: u64, cloud: &dyn StorageBackend, limit: usize) -> Self {
        // Source, retained expected bytes and conservative fallback readback,
        // plus every body copy the provider advertises.
        let copies = 3usize.saturating_add(cloud.write_payload_copies());
        let room = limit - related_charges(limit);
        let whole = usize::try_from(size_bytes)
            .unwrap_or(usize::MAX)
            .saturating_mul(copies);
        if whole <= room {
            return Self {
                kind: BodyKind::Whole,
                bytes: whole,
            };
        }
        let part = crate::FILE_UPLOAD_PART_BYTES.saturating_mul(copies);
        if cloud.supports_file_upload() && part <= room {
            return Self {
                kind: BodyKind::Parts,
                bytes: part,
            };
        }
        // The store takes only whole objects, so this one exceeds the pool.
        // Holding all of it keeps the excess to one upload at a time.
        Self {
            kind: BodyKind::Alone,
            bytes: room,
        }
    }
}

fn related_charges(limit: usize) -> usize {
    RELATED_CHARGES.min(limit / 8)
}

/// An upload's body kind and its memory, held until the provider is done.
pub(super) type AdmittedBody = (BodyKind, Arc<ResourceReservation>);

/// The queue the upload workers share. Its lock is held while the next upload
/// waits for memory, so memory goes to uploads in queue order and a large one
/// cannot starve behind small ones.
pub(super) struct UploadIntake {
    uploads: mpsc::Receiver<UploadState>,
    oversized: Vec<Weak<ResourceReservation>>,
}

impl UploadIntake {
    pub(super) fn new(uploads: mpsc::Receiver<UploadState>) -> Self {
        Self {
            uploads,
            oversized: Vec::new(),
        }
    }

    /// The next upload with its memory, or `None` once the queue is closed.
    ///
    /// Memory that earlier uploads hold comes back when they end, so a lack
    /// of it is no failed attempt: this waits. Only a shutdown, which must
    /// not wait for the remaining uploads, ends the wait with the refusal.
    pub(super) fn next(
        &mut self,
        cloud: &dyn StorageBackend,
        pool: &ResourceBudget,
        stopping: &AtomicBool,
    ) -> Option<(UploadState, MidgeResult<AdmittedBody>)> {
        let upload = self.uploads.recv().ok()?;
        let admitted = self.admit(&upload, cloud, pool, stopping);
        Some((upload, admitted))
    }

    fn admit(
        &mut self,
        upload: &UploadState,
        cloud: &dyn StorageBackend,
        pool: &ResourceBudget,
        stopping: &AtomicBool,
    ) -> MidgeResult<AdmittedBody> {
        let UploadPlan { kind, bytes } = UploadPlan::new(upload.size_bytes, cloud, pool.limit());
        let mut waited = false;
        loop {
            self.oversized.retain(|memory| memory.strong_count() > 0);
            let spare = if kind == BodyKind::Whole && self.oversized.is_empty() {
                0
            } else {
                related_charges(pool.limit())
            };
            match pool.reserve(bytes + spare, "WAL upload bodies and verification") {
                Ok(mut memory) => {
                    drop(memory.split(spare)?);
                    let memory = Arc::new(memory);
                    if kind != BodyKind::Whole {
                        self.oversized.push(Arc::downgrade(&memory));
                    }
                    return Ok((kind, memory));
                }
                Err(refusal) if stopping.load(Ordering::Acquire) => return Err(refusal),
                Err(refusal) => {
                    if !waited {
                        tracing::debug!(
                            segment_id = upload.segment_id,
                            %refusal,
                            "WAL upload waits for memory that running uploads hold"
                        );
                        waited = true;
                    }
                    std::thread::sleep(MEMORY_POLL);
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "upload_intake_tests.rs"]
mod tests;
