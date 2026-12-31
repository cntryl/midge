use super::super::{checked_end, decode_frame, FsError, ResourceReservation, FOOTER_SIZE};
use super::{invalid, Arc, Bytes, Child, Kind, MidgeError, MidgeResult, Reader, Request};
use cntryl_midge_core::io::traits::{ChargedRead, FsResult};

pub(super) struct BatchFrames<'r, 'f> {
    reader: &'r Reader<'f>,
    kind: Kind,
    window: Option<Window>,
    pending: Option<PendingFrame>,
}

struct Window {
    start: u64,
    data: Bytes,
    _charge: Arc<ResourceReservation>,
}

struct PendingFrame {
    child: Child,
    read: FsResult<Window>,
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
            pending: None,
        }
    }

    pub fn load(&mut self, child: Child, pending: &[Request]) -> MidgeResult<Bytes> {
        let cached = self.reader.cached_child_bytes(child, self.kind);
        if let Some(frame) = self.pending.take_if(|frame| frame.child == child) {
            return match (cached, frame.read) {
                (Some(data), Ok(_)) => Ok(data),
                (_, read) => self.consume_read(child, read),
            };
        }
        if let Some(data) = cached {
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
            match self.decode(child, frame) {
                // The optional window can compete with decompression. Drop
                // it and use the normal exact-frame admission in that case.
                Err(MidgeError::ResourceLimit(_)) => {
                    self.drop_optional_data();
                }
                result => return result,
            }
        } else if let Some(read) = self.read_pair(child, pending) {
            return self.consume_read(child, read);
        }
        self.read_exact(child)
    }

    fn decode(&self, child: Child, bytes: &[u8]) -> MidgeResult<Bytes> {
        let page = decode_frame(bytes, self.kind, Some(child.ordinal), &self.reader.memory)?;
        self.reader.record_child_decode(self.kind, &page);
        self.reader.retain_child(child, self.kind, &page);
        Ok(page.data.clone())
    }

    fn read_exact(&mut self, child: Child) -> MidgeResult<Bytes> {
        let (reader, kind) = (self.reader, self.kind);
        let page = self.with_window_relief(|| reader.read_child(child, kind))?;
        reader.retain_child(child, kind, &page);
        Ok(page.data.clone())
    }

    fn consume_read(&mut self, child: Child, read: FsResult<Window>) -> MidgeResult<Bytes> {
        let raw = read.map_err(FsError::into_midge)?;
        if raw.data.len() as u64 != child.handle.size {
            return Err(invalid("short page read"));
        }
        match self.decode(child, &raw.data) {
            Err(MidgeError::ResourceLimit(_)) => {
                drop(raw);
                self.drop_optional_data();
                self.read_exact(child)
            }
            result => result,
        }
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
        if matches!(result, Err(MidgeError::ResourceLimit(_))) && self.drop_optional_data() {
            return run();
        }
        result
    }

    fn drop_optional_data(&mut self) -> bool {
        let window = self.window.take().is_some();
        // A completed read error has no byte charge. Keep it until the
        // frame is demanded so memory relief cannot hide a read failure.
        let pending = self
            .pending
            .as_ref()
            .is_some_and(|frame| frame.read.is_ok());
        if pending {
            self.pending = None;
        }
        window || pending
    }

    fn window_limit(&self) -> u64 {
        (self.reader.memory.share().limit() / 8).min(super::super::read_ahead::MAX_WINDOW) as u64
    }

    fn read_pair(&mut self, first: Child, pending: &[Request]) -> Option<FsResult<Window>> {
        let reader = self.reader;
        if self.pending.is_some()
            || !reader.file.prefers_read_ahead()
            || reader.file.has_read_ahead()
        {
            return None;
        }
        let second = pending
            .iter()
            .rev()
            .find(|request| request.child != first)?
            .child;
        let table_end = reader.footer.length - FOOTER_SIZE as u64;
        let first_end = checked_end(first.handle, table_end).ok()?;
        checked_end(second.handle, table_end).ok()?;
        if first.handle.offset >= reader.tail_start
            || second.handle.offset >= reader.tail_start
            || second.handle.offset <= first_end
            || self.in_cache(second)
            || first.handle.size.checked_add(second.handle.size)? > self.window_limit()
        {
            return None;
        }
        let request = |child: Child| {
            let size = usize::try_from(child.handle.size).ok()?;
            let reservation = reader.memory.reserve_spare(size, "V12 batch frame").ok()?;
            Some(ChargedRead {
                offset: child.handle.offset,
                len: child.handle.size,
                reservation: Arc::new(reservation),
            })
        };
        let first_request = request(first)?;
        let second_request = request(second)?;
        let first_charge = Arc::clone(&first_request.reservation);
        let second_charge = Arc::clone(&second_request.reservation);
        let [first_read, second_read] = reader
            .file
            .read_pair_at_charged(first_request, second_request)?;
        let window = |child: Child, read: FsResult<Bytes>, charge| {
            read.map(|data| Window {
                start: child.handle.offset,
                data,
                _charge: charge,
            })
        };
        self.pending = Some(PendingFrame {
            child: second,
            read: window(second, second_read, second_charge),
        });
        Some(window(first, first_read, first_charge))
    }

    fn coalesce(&self, first: Child, pending: &[Request]) -> MidgeResult<Option<Window>> {
        let reader = self.reader;
        if !reader.file.prefers_read_ahead() || reader.file.has_read_ahead() || pending.is_empty() {
            return Ok(None);
        }
        let start = first.handle.offset;
        let limit = self.window_limit();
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
            if next_end - start > limit
                || self.in_cache(next)
                || self
                    .pending
                    .as_ref()
                    .is_some_and(|frame| frame.child == next)
            {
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
