//! One bounded pass of deletions on its own thread. The owner admits only
//! objects that its confirmed publications replaced.

use super::{
    super::{is_temporary, Control, ControlStore, MidgeError},
    objects, Candidate, Identity, MidgeResult, OperationDeadline, ResourceBudget, Tier,
};
use crate::selection::remote::stores::Purpose;
use parking_lot::Mutex;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::thread::JoinHandle;

const WORKERS: usize = 8;

#[derive(Default)]
pub(super) struct Outcome {
    /// Deleted tables. Their catalog entries can go now.
    pub deleted: Vec<Identity>,
    /// An object that was refused before is deleted now.
    pub recovered: bool,
    pub retry: Vec<Candidate>,
    /// Why the last object to be retried stays.
    pub error: Option<MidgeError>,
}

pub(super) struct Sweep {
    tables: Vec<Identity>,
    stopped: Arc<AtomicBool>,
    thread: Option<JoinHandle<Outcome>>,
}

impl Drop for Sweep {
    /// The owner is gone, so start no further deletion.
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
    }
}

impl Sweep {
    /// Without a thread the objects stay in the store.
    pub(super) fn start(
        store: ControlStore,
        owner: Control,
        generation: u64,
        candidates: Vec<Candidate>,
        windows: ResourceBudget,
        deadline: OperationDeadline,
    ) -> Option<Self> {
        let tables = candidates
            .iter()
            .filter_map(|candidate| match candidate.tier {
                Tier::Table(id, _) => Some(id),
                _ => None,
            })
            .collect();
        let stopped = Arc::new(AtomicBool::new(false));
        let pass = Pass {
            store,
            owner,
            generation,
            deadline,
            windows,
            stopped: stopped.clone(),
        };
        let thread = std::thread::Builder::new()
            .name("midge-cloud-reclaim".into())
            .spawn(move || pass.run(candidates))
            .ok()?;
        Some(Self {
            tables,
            stopped,
            thread: Some(thread),
        })
    }

    pub(super) fn holds(&self, table: Identity) -> bool {
        self.tables.contains(&table)
    }

    pub(super) fn is_finished(&self) -> bool {
        self.thread.as_ref().is_none_or(JoinHandle::is_finished)
    }

    pub(super) fn finish(mut self) -> Outcome {
        self.thread
            .take()
            .and_then(|thread| thread.join().ok())
            .unwrap_or_default()
    }
}

struct Pass {
    store: ControlStore,
    owner: Control,
    generation: u64,
    deadline: OperationDeadline,
    windows: ResourceBudget,
    stopped: Arc<AtomicBool>,
}

impl Pass {
    fn is_live(&self) -> bool {
        !self.stopped.load(Ordering::Acquire)
            && !self.deadline.is_expired()
            && self.store.clock.now_millis() < self.owner.expires
    }

    fn run(self, candidates: Vec<Candidate>) -> Outcome {
        // The owner can renew its lease between the two reads of one check.
        let owned = self.authority().or_else(|_| self.authority());
        if !matches!(owned, Ok(true)) {
            cntryl_midge_core::failpoints::fail_point!(
                "midge::cloud::metadata_retention_authority_read_failed"
            );
            return Outcome {
                retry: candidates,
                ..Outcome::default()
            };
        }
        let outcome = Mutex::new(Outcome::default());
        let workers = WORKERS.min(candidates.len());
        if workers == 0 {
            return outcome.into_inner();
        }
        let window = objects::window_size(&self.windows, workers);
        let queue = Mutex::new(candidates);
        std::thread::scope(|scope| {
            for _ in 0..workers {
                // Fewer threads than intended only make this pass slower.
                let _ = std::thread::Builder::new()
                    .name("midge-cloud-reclaim".into())
                    .spawn_scoped(scope, || self.work(&queue, &outcome, window));
            }
        });
        let mut outcome = outcome.into_inner();
        outcome.retry.extend(queue.into_inner());
        outcome
    }

    /// The same owner still selects the root that retired these objects, or a
    /// later one. It can publish and renew while this pass runs.
    fn authority(&self) -> MidgeResult<bool> {
        cntryl_midge_core::failpoints::fail_point!(
            "midge::cloud::inject_metadata_retention_authority_read_failure",
            |_| Err(MidgeError::Timeout(
                "cloud retirement authority read".into()
            ))
        );
        self.store
            .check_namespaces(Purpose::Shared, self.owner.namespace, &self.deadline)?;
        let io = self.store.io(&self.deadline);
        let (control, _) = self.store.load(&io.control)?;
        let root = control.selected.read(&io.control, self.store.database)?;
        Ok(control.epoch == self.owner.epoch
            && control.owner == self.owner.owner
            && control.handoff.is_none()
            && control.revision >= self.owner.revision
            && root.generation >= self.generation)
    }

    fn work(&self, queue: &Mutex<Vec<Candidate>>, outcome: &Mutex<Outcome>, window: usize) {
        let io = self.store.io(&self.deadline);
        while self.is_live() {
            let Some(mut candidate) = queue.lock().pop() else {
                return;
            };
            let provider = match candidate.tier {
                Tier::Control | Tier::Root => &io.control,
                Tier::Wal | Tier::History => &io.wal,
                Tier::Table(..) => &io.sst,
            };
            let result =
                objects::verify_and_delete(provider, &mut candidate, &self.windows, window, || {
                    self.is_live()
                });
            match result {
                Ok(()) => {
                    outcome.lock().recovered |= candidate.refused;
                    if let Tier::Table(id, _) = candidate.tier {
                        outcome.lock().deleted.push(id);
                    }
                }
                // Another attempt checks the original version again. Forget
                // an object that is not exactly the one this writer retired.
                Err(error)
                    if is_temporary(&error) || matches!(error, MidgeError::ResourceLimit(_)) =>
                {
                    let mut outcome = outcome.lock();
                    outcome.retry.push(candidate);
                    outcome.error = Some(error);
                }
                Err(_) => {}
            }
        }
    }
}
