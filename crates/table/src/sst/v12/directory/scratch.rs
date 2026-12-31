use super::super::{invalid, MidgeResult, ReadMemory, ResourceReservation};

const INLINE_FENCE_BYTES: usize = 64;

pub(in crate::sst::v12) trait FenceScratch {
    fn as_slice(&self) -> &[u8];

    /// Preserve a checked prefix and replace the rest with the next suffix.
    fn replace_tail(&mut self, shared: usize, suffix: &[u8]) -> MidgeResult<()>;
}

impl FenceScratch for Vec<u8> {
    fn as_slice(&self) -> &[u8] {
        self
    }

    fn replace_tail(&mut self, shared: usize, suffix: &[u8]) -> MidgeResult<()> {
        self.truncate(shared);
        self.extend_from_slice(suffix);
        Ok(())
    }
}

pub(in crate::sst::v12) struct PointFenceScratch<'a> {
    inline: [u8; INLINE_FENCE_BYTES],
    len: usize,
    heap: Option<HeapFence>,
    memory: &'a ReadMemory,
    bound: usize,
}

struct HeapFence {
    key: Vec<u8>,
    _charge: ResourceReservation,
}

impl<'a> PointFenceScratch<'a> {
    pub fn new(memory: &'a ReadMemory, bound: usize) -> Self {
        Self {
            inline: [0; INLINE_FENCE_BYTES],
            len: 0,
            heap: None,
            memory,
            bound,
        }
    }
}

impl FenceScratch for PointFenceScratch<'_> {
    fn as_slice(&self) -> &[u8] {
        match &self.heap {
            Some(heap) => &heap.key,
            None => &self.inline[..self.len],
        }
    }

    fn replace_tail(&mut self, shared: usize, suffix: &[u8]) -> MidgeResult<()> {
        let len = shared
            .checked_add(suffix.len())
            .filter(|len| *len <= self.bound)
            .ok_or_else(|| invalid("point fence exceeds leaf extent"))?;
        if let Some(heap) = &mut self.heap {
            return heap.key.replace_tail(shared, suffix);
        }
        if let Some(tail) = self.inline.get_mut(shared..len) {
            tail.copy_from_slice(suffix);
            self.len = len;
            return Ok(());
        }

        // A compressed fence can retain bytes from multiple rows. Use the
        // existing directory bound for one allocation across all long fences.
        let charge = self.memory.reserve(self.bound, "V12 point fence")?;
        let mut key = Vec::with_capacity(charge.bytes());
        key.extend_from_slice(&self.inline[..shared]);
        key.extend_from_slice(suffix);
        self.heap = Some(HeapFence {
            key,
            _charge: charge,
        });
        Ok(())
    }
}
