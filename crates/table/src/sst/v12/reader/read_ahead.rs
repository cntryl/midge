//! Cursor-local read-ahead for adjacent frames from an immutable remote file.

use super::{invalid, Bytes, FsError, MidgeResult, ReadFile, ReadMemory, ResourceReservation};
use std::ops::Range;
use std::sync::Arc;

const MAX_WINDOW: usize = 512 * 1024;

#[derive(Default)]
pub(super) struct ReadAhead {
    previous: Option<Range<u64>>,
    window: Option<Window>,
}

struct Window {
    start: u64,
    bytes: Bytes,
    _charge: Arc<ResourceReservation>,
}

impl Window {
    fn slice(&self, frame: &Range<u64>) -> Option<Bytes> {
        let start = usize::try_from(frame.start.checked_sub(self.start)?).ok()?;
        let end = usize::try_from(frame.end.checked_sub(self.start)?).ok()?;
        (end <= self.bytes.len()).then(|| self.bytes.slice(start..end))
    }
}

impl ReadAhead {
    pub fn clear(&mut self) -> bool {
        self.previous = None;
        self.window.take().is_some()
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
        if let Some(bytes) = self.window.as_ref().and_then(|window| window.slice(&frame)) {
            return Ok(Some(bytes));
        }
        self.window = None;
        let Some(previous) = previous else {
            return Ok(None);
        };
        let window = (memory.share().limit() / 8).min(MAX_WINDOW) as u64;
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
        let Ok(charge) = memory.reserve_spare(bytes, "V12 scan read-ahead") else {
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
        let bytes = window
            .slice(&frame)
            .ok_or_else(|| invalid("scan window omitted the requested frame"))?;
        self.window = Some(window);
        Ok(Some(bytes))
    }
}
