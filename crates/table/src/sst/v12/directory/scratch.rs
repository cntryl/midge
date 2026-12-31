use super::super::{invalid, MidgeResult, ReadMemory};
use crate::sst::key_buffer::KeyBuffer;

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
    key: KeyBuffer,
    memory: &'a ReadMemory,
    bound: usize,
}

impl<'a> PointFenceScratch<'a> {
    pub fn new(memory: &'a ReadMemory, bound: usize) -> Self {
        Self {
            key: KeyBuffer::default(),
            memory,
            bound,
        }
    }
}

impl FenceScratch for PointFenceScratch<'_> {
    fn as_slice(&self) -> &[u8] {
        self.key.as_slice()
    }

    fn replace_tail(&mut self, shared: usize, suffix: &[u8]) -> MidgeResult<()> {
        shared
            .checked_add(suffix.len())
            .filter(|len| *len <= self.bound)
            .ok_or_else(|| invalid("point fence exceeds leaf extent"))?;
        // A compressed fence can retain bytes from multiple rows. Use the
        // existing directory bound for one allocation across all long fences.
        self.key.replace_tail(shared, suffix, |_| {
            let charge = self.memory.reserve(self.bound, "V12 point fence")?;
            Ok((charge.bytes(), Some(charge)))
        })
    }
}
