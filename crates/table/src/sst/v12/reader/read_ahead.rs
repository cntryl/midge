//! Read-ahead for adjacent frames from an immutable remote file.

use super::{invalid, Bytes, FsError, MidgeResult, ReadFile, ReadMemory, ResourceReservation};
use cntryl_midge_core::common::resource_budget::IdleReadAhead;
use parking_lot::Mutex;
use std::ops::Range;
use std::sync::Arc;

pub(super) const MAX_WINDOW: usize = 512 * 1024;

pub(super) struct ReadAhead {
    previous: Option<Range<u64>>,
    window: WindowStorage,
}

enum WindowStorage {
    Scan(Option<Window>),
    Compaction(Arc<CompactionWindow>),
}

impl Default for ReadAhead {
    fn default() -> Self {
        Self {
            previous: None,
            window: WindowStorage::Scan(None),
        }
    }
}

#[derive(Default)]
struct CompactionWindow(Mutex<Option<Window>>);

impl IdleReadAhead for CompactionWindow {
    fn discard(&self) {
        self.0.lock().take();
    }
}

struct Window {
    start: u64,
    bytes: Bytes,
    _charge: Arc<ResourceReservation>,
}

impl Window {
    fn slice(&self, frame: &Range<u64>) -> Option<&[u8]> {
        let start = usize::try_from(frame.start.checked_sub(self.start)?).ok()?;
        let end = usize::try_from(frame.end.checked_sub(self.start)?).ok()?;
        self.bytes.get(start..end)
    }
}

impl ReadAhead {
    pub(super) fn for_compaction(file: &dyn ReadFile, memory: &ReadMemory) -> Option<Self> {
        if !file.prefers_read_ahead() || file.has_read_ahead() {
            return None;
        }
        let window = Arc::new(CompactionWindow::default());
        let idle: Arc<dyn IdleReadAhead> = window.clone();
        memory
            .share()
            .read_ahead_budget()
            .register_read_ahead(Arc::downgrade(&idle));
        Some(Self {
            previous: None,
            window: WindowStorage::Compaction(window),
        })
    }

    pub fn clear_scan(&mut self) -> bool {
        let WindowStorage::Scan(window) = &mut self.window else {
            return false;
        };
        self.previous = None;
        window.take().is_some()
    }

    pub fn read(
        &mut self,
        file: &dyn ReadFile,
        frame: Range<u64>,
        tail_start: u64,
        memory: &ReadMemory,
    ) -> MidgeResult<Option<Bytes>> {
        if !file.prefers_read_ahead() || file.has_read_ahead() {
            return Ok(None);
        }
        let previous = self.previous.replace(frame.clone());
        if let Some(bytes) = self.cached_frame(&frame) {
            return Ok(Some(bytes));
        }
        match &mut self.window {
            WindowStorage::Scan(slot) => *slot = None,
            WindowStorage::Compaction(slot) => slot.discard(),
        }
        let Some(previous) = previous else {
            return Ok(None);
        };
        let budget = memory.share().read_ahead_budget();
        let window = (budget.limit() / 8).min(MAX_WINDOW) as u64;
        let range = if frame.end > tail_start {
            return Ok(None);
        } else if previous.end == frame.start {
            frame.start..frame.start.saturating_add(window).min(tail_start)
        } else if previous.start == frame.end {
            frame.end.saturating_sub(window)..frame.end
        } else {
            return Ok(None);
        };
        let length = range.end - range.start;
        if length <= frame.end - frame.start {
            return Ok(None);
        }
        let bytes = usize::try_from(length).map_err(|_| invalid("scan window extent"))?;
        let admission = match self.window {
            WindowStorage::Compaction(_) => budget.reserve_read_ahead(bytes),
            WindowStorage::Scan(_) => memory.reserve_spare(bytes, "V12 scan read-ahead"),
        };
        let Ok(charge) = admission else {
            return Ok(None);
        };
        let charge = Arc::new(charge);
        let fetched = file
            .read_at_charged(range.start, length, Arc::clone(&charge))
            .map_err(FsError::into_midge)?;
        if fetched.len() != bytes {
            return Err(invalid("short V12 scan read-ahead"));
        }
        let window = Window {
            start: range.start,
            bytes: fetched,
            _charge: charge,
        };
        let frame = window
            .slice(&frame)
            .ok_or_else(|| invalid("scan window omitted the requested frame"))?;
        let bytes = match &mut self.window {
            WindowStorage::Compaction(slot) => {
                let bytes = Bytes::copy_from_slice(frame);
                *slot.0.lock() = Some(window);
                bytes
            }
            WindowStorage::Scan(slot) => {
                let bytes = window.bytes.slice_ref(frame);
                *slot = Some(window);
                bytes
            }
        };
        Ok(Some(bytes))
    }

    fn cached_frame(&self, frame: &Range<u64>) -> Option<Bytes> {
        match &self.window {
            WindowStorage::Compaction(slot) => {
                // The caller already charged the exact-sized frame. Keep
                // the window pinned only for the copy.
                let window = slot.0.lock();
                Some(Bytes::copy_from_slice(window.as_ref()?.slice(frame)?))
            }
            WindowStorage::Scan(slot) => {
                let window = slot.as_ref()?;
                Some(window.bytes.slice_ref(window.slice(frame)?))
            }
        }
    }
}
