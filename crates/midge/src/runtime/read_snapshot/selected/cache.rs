//! Slots belong to one immutable catalog. Eviction keeps the verified file
//! handle, so a later lookup cannot pick up a replacement at the same path.
use super::{Arc, MidgeError, MidgeResult, ReadMemory, Reader};
use cntryl_midge_durability::selection::table::PinnedTable;
use cntryl_midge_table::sst::read_memory::{IdleReadMemory, ReadShare};
use cntryl_midge_table::sst::read_path_metrics::SstReadObserver as _;
use parking_lot::Mutex;
use std::collections::HashMap;

struct Slot {
    pin: PinnedTable,
    reader: Option<Arc<Reader<'static>>>,
}

pub(super) struct Readers {
    slots: Mutex<HashMap<String, Slot>>,
}

impl Readers {
    pub(super) const fn slot_bytes() -> usize {
        // HashMap capacity rounds up to a power of two and retains empty buckets.
        3 * std::mem::size_of::<(String, Slot)>()
    }

    pub(super) fn new(count: usize) -> Self {
        Self {
            slots: Mutex::new(HashMap::with_capacity(count)),
        }
    }

    pub(super) fn insert(&self, name: String, pin: PinnedTable, reader: Reader<'static>) {
        self.slots.lock().insert(
            name,
            Slot {
                pin,
                reader: Some(Arc::new(reader)),
            },
        );
    }

    /// Keep a table that an earlier view already pinned. Its reader opens on
    /// the first lookup.
    pub(super) fn retain(&self, name: String, pin: PinnedTable) {
        self.slots.lock().insert(name, Slot { pin, reader: None });
    }

    pub(super) fn pin(&self, name: &str) -> Option<PinnedTable> {
        self.slots.lock().get(name).map(|slot| slot.pin.clone())
    }

    pub(super) fn get(
        &self,
        name: &str,
        memory: &ReadMemory,
        diagnostics: &crate::diagnostics::RuntimeDiagnostics,
    ) -> MidgeResult<Arc<Reader<'static>>> {
        let pin = {
            let slots = self.slots.lock();
            let slot = slots.get(name).ok_or_else(|| {
                MidgeError::Corruption("table outside the selected family".into())
            })?;
            if let Some(reader) = &slot.reader {
                diagnostics.sst_metrics().record_reader_cache_hit();
                return Ok(Arc::clone(reader));
            }
            slot.pin.clone()
        };
        diagnostics.sst_metrics().record_reader_cache_miss();
        // Opening can trigger another eviction. No lock spans I/O.
        let reader = Arc::new(pin.reader(memory.clone())?);
        let mut slots = self.slots.lock();
        let slot = slots.get_mut(name).expect("immutable selected table slot");
        Ok(Arc::clone(slot.reader.get_or_insert(reader)))
    }
}

impl IdleReadMemory for Readers {
    fn idle_bytes(&self, kind: ReadShare) -> usize {
        if kind != ReadShare::Metadata {
            return 0;
        }
        self.slots
            .lock()
            .values()
            .filter_map(|slot| slot.reader.as_ref())
            .filter(|reader| Arc::strong_count(reader) == 1)
            .fold(0, |bytes, reader| {
                bytes.saturating_add(reader.resident_bytes())
            })
    }

    fn evict(&self, kind: ReadShare) -> Option<usize> {
        if kind != ReadShare::Metadata {
            return None;
        }
        let mut slots = self.slots.lock();
        let slot = slots.values_mut().find(|slot| {
            slot.reader
                .as_ref()
                .is_some_and(|reader| Arc::strong_count(reader) == 1)
        })?;
        let reader = slot.reader.take()?;
        drop(slots);
        Some(reader.resident_bytes())
    }
}

#[cfg(test)]
mod tests;
