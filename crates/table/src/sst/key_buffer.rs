//! A rebuilt prefix-compressed key. Short keys live inline, so rebuilding one
//! costs no allocation; a longer key moves to the heap once and stays there.

use cntryl_midge_core::common::resource_budget::ResourceReservation;
use cntryl_midge_core::common::MidgeResult;

const INLINE_KEY_BYTES: usize = 64;

pub(crate) struct KeyBuffer {
    inline: [u8; INLINE_KEY_BYTES],
    len: usize,
    /// Holds the key once it has capacity; `inline` is unused from then on.
    heap: Vec<u8>,
    charge: Option<ResourceReservation>,
}

impl Default for KeyBuffer {
    fn default() -> Self {
        Self {
            inline: [0; INLINE_KEY_BYTES],
            len: 0,
            heap: Vec::new(),
            charge: None,
        }
    }
}

impl KeyBuffer {
    pub(crate) fn as_slice(&self) -> &[u8] {
        if self.heap.capacity() == 0 {
            &self.inline[..self.len]
        } else {
            &self.heap
        }
    }

    pub(crate) fn clear(&mut self) {
        self.len = 0;
        self.heap.clear();
    }

    /// Keep the first `shared` bytes and follow them with `suffix`. `grow` is
    /// asked for a capacity of at least the new length, and the memory charge
    /// that covers it, only when the current storage is too small. An error
    /// leaves the key unchanged.
    pub(crate) fn replace_tail(
        &mut self,
        shared: usize,
        suffix: &[u8],
        grow: impl FnOnce(usize) -> MidgeResult<(usize, Option<ResourceReservation>)>,
    ) -> MidgeResult<()> {
        let len = shared + suffix.len();
        if self.heap.capacity() == 0 {
            if let Some(tail) = self.inline.get_mut(shared..len) {
                tail.copy_from_slice(suffix);
                self.len = len;
                return Ok(());
            }
        }
        if len > self.heap.capacity() {
            let (capacity, charge) = grow(len)?;
            let mut key = Vec::with_capacity(capacity);
            key.extend_from_slice(&self.as_slice()[..shared]);
            self.heap = key;
            self.charge = charge;
        } else {
            self.heap.truncate(shared);
        }
        self.heap.extend_from_slice(suffix);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_keep_the_shared_prefix_when_a_key_outgrows_the_inline_bytes() {
        // Arrange
        let mut key = KeyBuffer::default();
        let grow = |len| Ok((len, None));
        key.replace_tail(0, &[1; 60], grow).expect("inline key");

        // Act
        key.replace_tail(50, &[2; 40], grow).expect("heap key");
        key.replace_tail(55, &[3; 2], grow).expect("shorter key");

        // Assert
        let mut expected = vec![1; 50];
        expected.extend_from_slice(&[2; 5]);
        expected.extend_from_slice(&[3; 2]);
        assert_eq!(key.as_slice(), expected);
    }
}
