use super::*;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_table::sst::traits::{DynSstWriter, SstReaderExt};
use cntryl_midge_table::sst::SstFactory;

struct FinalizeGate {
    skip: usize,
    reached: crossbeam::channel::Sender<()>,
    release: crossbeam::channel::Receiver<()>,
}

pub(in super::super) struct ComputeRelease(Option<crossbeam::channel::Sender<()>>);

impl ComputeRelease {
    pub(super) fn release(&mut self) {
        if let Some(release) = self.0.take() {
            let _ = release.send(());
        }
    }
}

impl Drop for ComputeRelease {
    fn drop(&mut self) {
        self.release();
    }
}

pub(super) fn install(el: &mut EventLoop) -> (ComputeRelease, crossbeam::channel::Receiver<()>) {
    install_after(el, 0)
}

pub(in super::super) fn install_after(
    el: &mut EventLoop,
    skip: usize,
) -> (ComputeRelease, crossbeam::channel::Receiver<()>) {
    let reads = Arc::new(cntryl_midge_storage::remote_sst::RemoteSstFs::new(
        Arc::clone(&el.state.fs),
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .expect("cloud storage")
            .remote_sst_backend(),
        Duration::from_secs(3),
    ));
    let delegate = Arc::new(
        crate::runtime::event_loop::resources::compaction_sst_factory(
            reads,
            cntryl_midge_core::codec::CompressionPolicy::default(),
        ),
    );
    let (reached, arrived) = crossbeam::channel::bounded(1);
    let (release, resumed) = crossbeam::channel::bounded(1);
    el.actors.compaction_actor =
        crate::runtime::actors::CompactionActor::new(Arc::new(PausedFactory {
            delegate,
            gate: Arc::new(Mutex::new(Some(FinalizeGate {
                skip,
                reached,
                release: resumed,
            }))),
        }));
    (ComputeRelease(Some(release)), arrived)
}

struct PausedFactory {
    delegate: Arc<dyn SstFactory>,
    gate: Arc<Mutex<Option<FinalizeGate>>>,
}

impl PausedFactory {
    fn wrap(&self, inner: Box<dyn DynSstWriter>) -> Box<dyn DynSstWriter> {
        Box::new(PausedWriter {
            inner,
            gate: Arc::clone(&self.gate),
        })
    }
}

impl SstFactory for PausedFactory {
    fn output_fs(&self) -> Arc<dyn cntryl_midge_core::io::Fs> {
        self.delegate.output_fs()
    }

    fn compaction_scratch_cleanup_verified(&self) -> bool {
        self.delegate.compaction_scratch_cleanup_verified()
    }

    fn create(&self) -> MidgeResult<Box<dyn DynSstWriter>> {
        Ok(self.wrap(self.delegate.create()?))
    }

    fn create_for_compaction(&self, budget: ResourceBudget) -> MidgeResult<Box<dyn DynSstWriter>> {
        Ok(self.wrap(self.delegate.create_for_compaction(budget)?))
    }

    fn open_for_compaction(
        &self,
        path: &Path,
        budget: ResourceBudget,
    ) -> MidgeResult<Box<dyn SstReaderExt>> {
        self.delegate.open_for_compaction(path, budget)
    }

    fn open(&self, path: &Path) -> MidgeResult<Box<dyn SstReaderExt>> {
        self.delegate.open(path)
    }
}

struct PausedWriter {
    inner: Box<dyn DynSstWriter>,
    gate: Arc<Mutex<Option<FinalizeGate>>>,
}

fn pause_once(gate: &Mutex<Option<FinalizeGate>>) -> MidgeResult<()> {
    let gate = {
        let mut gate = gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(waiting) = gate.as_mut() {
            if waiting.skip > 0 {
                waiting.skip -= 1;
                return Ok(());
            }
        }
        gate.take()
    };
    if let Some(gate) = gate {
        gate.reached.send(()).map_err(|error| {
            MidgeError::Internal(format!("report finalized compaction: {error}"))
        })?;
        gate.release.recv().map_err(|error| {
            MidgeError::Internal(format!("resume finalized compaction: {error}"))
        })?;
    }
    Ok(())
}

impl DynSstWriter for PausedWriter {
    fn estimated_size_bytes(&self) -> usize {
        self.inner.estimated_size_bytes()
    }

    fn encoded_size_upper_bound(&self) -> Option<usize> {
        self.inner.encoded_size_upper_bound()
    }

    fn encoded_size_upper_bound_after_sorted_entry(
        &self,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Option<usize> {
        self.inner
            .encoded_size_upper_bound_after_sorted_entry(key, value)
    }

    fn additional_range_tombstone_size_upper_bound(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Option<usize> {
        self.inner
            .additional_range_tombstone_size_upper_bound(start, end)
    }

    fn add_with_meta(
        &mut self,
        key: &[u8],
        value: Option<&[u8]>,
        seq: u64,
        op_type: EntryType,
        expiration: Option<u64>,
    ) -> MidgeResult<()> {
        self.inner
            .add_with_meta(key, value, seq, op_type, expiration)
    }

    fn add_sorted_with_meta(
        &mut self,
        key: &[u8],
        value: Option<&[u8]>,
        seq: u64,
        op_type: EntryType,
        expiration: Option<u64>,
    ) -> MidgeResult<()> {
        self.inner
            .add_sorted_with_meta(key, value, seq, op_type, expiration)
    }

    fn add_range_tombstone(&mut self, start: &[u8], end: &[u8], seq: u64) -> MidgeResult<()> {
        self.inner.add_range_tombstone(start, end, seq)
    }

    fn finish_to_path(self: Box<Self>, path: &Path) -> MidgeResult<()> {
        self.inner.finish_to_path(path)?;
        pause_once(&self.gate)
    }

    fn finish_bytes(self: Box<Self>) -> MidgeResult<Vec<u8>> {
        let bytes = self.inner.finish_bytes()?;
        pause_once(&self.gate)?;
        Ok(bytes)
    }
}
