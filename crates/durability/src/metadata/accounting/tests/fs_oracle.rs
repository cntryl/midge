//! Independent delegated-RealFs oracle; test-only, not producer counters.

use bytes::Bytes;
use cntryl_midge_core::io::traits::{DirEntry, Metadata, ReadObserver};
use cntryl_midge_core::io::{
    Durability, File, Fs, FsError, FsPath, FsResult, HostAddressing, OpenOptions, ReadFs,
};
use parking_lot::Mutex;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PayloadKind {
    Append,
    WriteAt,
}

#[derive(Default)]
pub(super) struct Observations {
    sync_hold: Mutex<Option<SyncHold>>,
    payload_error_gate: Mutex<Option<PayloadErrorGate>>,
}

struct SyncHold {
    entered: crossbeam::channel::Sender<()>,
    release: crossbeam::channel::Receiver<()>,
}

struct PayloadErrorGate {
    kind: PayloadKind,
    entered: crossbeam::channel::Sender<()>,
    release: crossbeam::channel::Receiver<()>,
}

impl Observations {
    pub fn hold_next_successful_sync(
        &self,
        entered: crossbeam::channel::Sender<()>,
        release: crossbeam::channel::Receiver<()>,
    ) {
        *self.sync_hold.lock() = Some(SyncHold { entered, release });
    }

    fn complete_sync(&self) {
        let hold = self.sync_hold.lock().take();
        if let Some(hold) = hold {
            // Actual delegated sync succeeded before the positive handshake.
            // A dropped control or finite timeout always releases the worker.
            let _ = hold.entered.send(());
            let _ = hold
                .release
                .recv_timeout(std::time::Duration::from_secs(10));
        }
    }

    pub fn hold_next_successful_payload_then_error(
        &self,
        kind: PayloadKind,
        entered: crossbeam::channel::Sender<()>,
        release: crossbeam::channel::Receiver<()>,
    ) {
        *self.payload_error_gate.lock() = Some(PayloadErrorGate {
            kind,
            entered,
            release,
        });
    }

    fn complete_payload(&self, kind: PayloadKind) -> FsResult<()> {
        let gate = {
            let mut slot = self.payload_error_gate.lock();
            if slot.as_ref().is_some_and(|gate| gate.kind == kind) {
                slot.take()
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            // The real underlying append/write_at succeeded before this signal.
            // Disconnect or finite timeout releases the held error unconditionally.
            let _ = gate.entered.send(());
            let _ = gate
                .release
                .recv_timeout(std::time::Duration::from_secs(10));
            return Err(FsError::Io(
                "actual oracle error after held payload completion".into(),
            ));
        }
        Ok(())
    }
}

pub(super) fn observe_fs(inner: Arc<dyn Fs>, observations: Arc<Observations>) -> Arc<dyn Fs> {
    Arc::new(ObservedFs {
        inner,
        observations,
    })
}

struct ObservedFs {
    inner: Arc<dyn Fs>,
    observations: Arc<Observations>,
}

struct ObservedFile<'a> {
    inner: Box<dyn File + 'a>,
    observations: Arc<Observations>,
}

impl ReadFs for ObservedFs {
    fn open_read(&self, path: &FsPath) -> FsResult<Box<dyn cntryl_midge_core::io::ReadFile + '_>> {
        self.open(path, OpenOptions::READ_ONLY)
            .map(|file| file as Box<dyn cntryl_midge_core::io::ReadFile>)
    }

    fn exists(&self, path: &FsPath) -> FsResult<bool> {
        self.inner.exists(path)
    }

    fn metadata(&self, path: &FsPath) -> FsResult<Metadata> {
        self.inner.metadata(path)
    }

    fn list_dir(&self, path: &FsPath) -> FsResult<Vec<DirEntry>> {
        self.inner.list_dir(path)
    }
}

impl cntryl_midge_core::io::PersistentHandleFs for ObservedFs {
    fn open_persistent(&self, path: &FsPath, options: OpenOptions) -> FsResult<Box<dyn File>> {
        cntryl_midge_core::io::open_persistent_handle(self.inner.as_ref(), path, options).map(
            |inner| {
                Box::new(ObservedFile {
                    inner,
                    observations: Arc::clone(&self.observations),
                }) as Box<dyn File>
            },
        )
    }
}

impl Fs for ObservedFs {
    fn try_lock_exclusive(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::FsLock>> {
        self.inner.try_lock_exclusive(path)
    }

    fn persistent_handle_capability(
        &self,
    ) -> Option<&dyn cntryl_midge_core::io::PersistentHandleFs> {
        self.inner
            .persistent_handle_capability()
            .map(|_| self as &dyn cntryl_midge_core::io::PersistentHandleFs)
    }

    fn local_output_view(&self) -> Option<Arc<dyn Fs>> {
        self.inner
            .local_output_view()
            .map(|inner| observe_fs(inner, Arc::clone(&self.observations)))
    }

    fn with_read_observer(&self, observer: Arc<dyn ReadObserver>) -> Option<Arc<dyn Fs>> {
        self.inner
            .with_read_observer(observer)
            .map(|inner| observe_fs(inner, Arc::clone(&self.observations)))
    }

    fn immutable_read_view(&self, path: &FsPath) -> FsResult<Option<Arc<dyn Fs>>> {
        self.inner
            .immutable_read_view(path)
            .map(|view| view.map(|inner| observe_fs(inner, Arc::clone(&self.observations))))
    }

    fn host_addressing(&self) -> Option<HostAddressing<'_>> {
        self.inner.host_addressing()
    }

    fn coordination_key(&self) -> u64 {
        self.inner.coordination_key()
    }

    fn open(&self, path: &FsPath, options: OpenOptions) -> FsResult<Box<dyn File + '_>> {
        self.inner.open(path, options).map(|inner| {
            Box::new(ObservedFile {
                inner,
                observations: Arc::clone(&self.observations),
            }) as Box<dyn File + '_>
        })
    }

    fn remove_file(&self, path: &FsPath) -> FsResult<()> {
        self.inner.remove_file(path)
    }

    fn create_dir_all(&self, path: &FsPath) -> FsResult<()> {
        self.inner.create_dir_all(path)
    }

    fn remove_dir_all(&self, path: &FsPath) -> FsResult<()> {
        self.inner.remove_dir_all(path)
    }

    fn sync_dir(&self, path: &FsPath, durability: Durability) -> FsResult<()> {
        self.inner.sync_dir(path, durability)
    }

    fn rename_atomic(&self, from: &FsPath, to: &FsPath) -> FsResult<()> {
        self.inner.rename_atomic(from, to)
    }
}

impl cntryl_midge_core::io::ReadFile for ObservedFile<'_> {
    fn read_at(&self, offset: u64, len: u64) -> FsResult<Bytes> {
        self.inner.read_at(offset, len)
    }

    fn len(&self) -> FsResult<u64> {
        self.inner.len()
    }
}

impl File for ObservedFile<'_> {
    fn write_at(&mut self, offset: u64, data: Bytes) -> FsResult<()> {
        self.inner
            .write_at(offset, data)
            .and_then(|()| self.observations.complete_payload(PayloadKind::WriteAt))
    }

    fn truncate(&mut self, len: u64) -> FsResult<()> {
        self.inner.truncate(len)
    }

    fn append(&mut self, data: Bytes) -> FsResult<u64> {
        self.inner.append(data).and_then(|offset| {
            self.observations.complete_payload(PayloadKind::Append)?;
            Ok(offset)
        })
    }

    fn sync(&mut self, durability: Durability) -> FsResult<()> {
        let result = self.inner.sync(durability);
        if result.is_ok() {
            self.observations.complete_sync();
        }
        result
    }
}
