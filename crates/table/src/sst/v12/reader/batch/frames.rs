use super::super::{checked_end, decode_frame, FsError, ResourceReservation, FOOTER_SIZE};
use super::{invalid, Arc, Bytes, Child, Kind, MidgeError, MidgeResult, Reader, Request};

pub(super) struct BatchFrames<'r, 'f> {
    reader: &'r Reader<'f>,
    kind: Kind,
    window: Option<Window>,
}

struct Window {
    start: u64,
    data: Bytes,
    _charge: Arc<ResourceReservation>,
}

impl Window {
    fn frame(&self, child: Child) -> Option<&[u8]> {
        let start = usize::try_from(child.handle.offset.checked_sub(self.start)?).ok()?;
        let size = usize::try_from(child.handle.size).ok()?;
        self.data.get(start..start.checked_add(size)?)
    }
}

impl<'r, 'f> BatchFrames<'r, 'f> {
    pub fn new(reader: &'r Reader<'f>, kind: Kind) -> Self {
        Self {
            reader,
            kind,
            window: None,
        }
    }

    pub fn load(&mut self, child: Child, pending: &[Request]) -> MidgeResult<Bytes> {
        if let Some(data) = self.reader.cached_child_bytes(child, self.kind) {
            return Ok(data);
        }
        if self
            .window
            .as_ref()
            .and_then(|window| window.frame(child))
            .is_none()
        {
            self.window = None;
            self.window = self.coalesce(child, pending)?;
        }
        if let Some(frame) = self.window.as_ref().and_then(|window| window.frame(child)) {
            match decode_frame(frame, self.kind, Some(child.ordinal), &self.reader.memory) {
                Ok(page) => {
                    self.reader.record_child_decode(self.kind, &page);
                    self.reader.retain_child(child, self.kind, &page);
                    return Ok(page.data.clone());
                }
                // The optional window can compete with decompression. Drop
                // it and use the normal exact-frame admission in that case.
                Err(MidgeError::ResourceLimit(_)) => self.window = None,
                Err(error) => return Err(error),
            }
        }
        let page = self.reader.read_child(child, self.kind)?;
        self.reader.retain_child(child, self.kind, &page);
        Ok(page.data.clone())
    }

    pub fn release_through(&mut self, end: u64) {
        if self
            .window
            .as_ref()
            .is_some_and(|window| window.start + window.data.len() as u64 <= end)
        {
            self.window = None;
        }
    }

    /// Retry one locally refused operation after dropping optional bytes.
    /// Callers retry before committing any changes to the key's route or state.
    pub fn with_window_relief<T>(
        &mut self,
        mut run: impl FnMut() -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        let result = run();
        if matches!(result, Err(MidgeError::ResourceLimit(_))) && self.window.take().is_some() {
            return run();
        }
        result
    }

    fn coalesce(&self, first: Child, pending: &[Request]) -> MidgeResult<Option<Window>> {
        let reader = self.reader;
        if !reader.file.prefers_read_ahead() || reader.file.has_read_ahead() || pending.is_empty() {
            return Ok(None);
        }
        let start = first.handle.offset;
        let limit =
            (reader.memory.share().limit() / 8).min(super::super::read_ahead::MAX_WINDOW) as u64;
        let table_end = reader.footer.length - FOOTER_SIZE as u64;
        let first_end = checked_end(first.handle, table_end)?;
        let mut end = first_end;
        let mut previous = first;
        for request in pending.iter().rev() {
            let next = request.child;
            if next == previous {
                continue;
            }
            if next.handle.offset != end || end >= reader.tail_start {
                break;
            }
            let next_end = checked_end(next.handle, table_end)?;
            if next_end - start > limit || self.in_cache(next) {
                break;
            }
            end = next_end;
            previous = next;
        }
        if end == first_end {
            return Ok(None);
        }
        let length = end - start;
        let bytes = usize::try_from(length).map_err(|_| invalid("batch window extent"))?;
        let Ok(charge) = reader.memory.reserve_spare(bytes, "V12 batch window") else {
            return Ok(None);
        };
        let charge = Arc::new(charge);
        let data = reader
            .file
            .read_at_charged(start, length, Arc::clone(&charge))
            .map_err(FsError::into_midge)?;
        if data.len() != bytes {
            return Err(invalid("short batch window"));
        }
        Ok(Some(Window {
            start,
            data,
            _charge: charge,
        }))
    }

    fn in_cache(&self, child: Child) -> bool {
        self.reader
            .cache
            .as_ref()
            .is_some_and(|cache| cache.pages.contains(&Reader::child_key(child, self.kind)))
    }
}
