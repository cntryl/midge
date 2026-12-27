//! Fixed-point Gold-code signatures for immutable SSTs.

use cntryl_midge_core::common::{MidgeError, MidgeResult};
use xxhash_rust::xxh3::xxh3_64;

pub const SPECTRUM_LANES: usize = 1024;
const PERIOD: usize = SPECTRUM_LANES - 1;
const MAX_CROSSTALK: i64 = 65;

// Preferred degree-ten pair x^10 + x^3 + 1 and x^10 + x^8 + x^3 + x^2 + 1.
// Duplicate the period so a cyclic shift is a contiguous slice. The last
// lane of a code is zero padding, preserving the 1023-chip correlation bound.
const fn sequence(taps: &[usize]) -> [i32; 2 * PERIOD] {
    let mut bits = [0; 2 * PERIOD];
    bits[0] = 1;
    let mut i = 0;
    while i < PERIOD - 10 {
        let mut j = 0;
        while j < taps.len() {
            bits[i + 10] ^= bits[i + taps[j]];
            j += 1;
        }
        i += 1;
    }
    i = 0;
    while i < PERIOD {
        bits[i] = 1 - 2 * bits[i];
        bits[i + PERIOD] = bits[i];
        i += 1;
    }
    bits
}

static FIRST: [i32; 2 * PERIOD] = sequence(&[0, 3]);
static SECOND: [i32; 2 * PERIOD] = sequence(&[0, 2, 3, 8]);

fn code(key: &[u8]) -> [i32; SPECTRUM_LANES] {
    let hash = xxh3_64(key);
    let first = usize::try_from(hash % PERIOD as u64).expect("shift fits in usize");
    let second =
        usize::try_from(hash / PERIOD as u64 % PERIOD as u64).expect("shift fits in usize");
    let mut lanes = [0; SPECTRUM_LANES];
    for (lane, (a, b)) in lanes
        .iter_mut()
        .zip(FIRST[first..].iter().zip(&SECOND[second..]))
        .take(PERIOD)
    {
        *lane = a * b;
    }
    lanes
}

/// The signed sum of all point-key codes in one SST, including tombstones.
pub struct BeamSignature {
    lanes: [i32; SPECTRUM_LANES],
    count: i32,
}

impl Default for BeamSignature {
    fn default() -> Self {
        Self {
            lanes: [0; SPECTRUM_LANES],
            count: 0,
        }
    }
}

impl BeamSignature {
    /// # Errors
    ///
    /// Rejects a contribution that would exceed the signed lane capacity.
    pub fn insert(&mut self, key: &[u8]) -> MidgeResult<()> {
        self.count = self.count.checked_add(1).ok_or_else(|| {
            MidgeError::ResourceLimit("SST beam exceeds its lane capacity".into())
        })?;
        for (lane, chip) in self.lanes.iter_mut().zip(code(key)) {
            *lane += chip;
        }
        Ok(())
    }
}

/// A sum of beams for one column-family view. Its exact entry count bounds
/// both lane magnitudes and the dot product, even when every key collides.
pub struct GlobalOpticalField {
    lanes: [i64; SPECTRUM_LANES],
    count: u32,
}

impl Default for GlobalOpticalField {
    fn default() -> Self {
        Self {
            lanes: [0; SPECTRUM_LANES],
            count: 0,
        }
    }
}

impl GlobalOpticalField {
    /// # Errors
    ///
    /// Rejects an addition that would overflow the global count.
    pub fn add(&mut self, beam: &BeamSignature) -> MidgeResult<()> {
        let count = u32::try_from(beam.count).expect("beam count is nonnegative");
        self.count = self
            .count
            .checked_add(count)
            .ok_or_else(|| MidgeError::ResourceLimit("optical field count overflow".into()))?;
        for (lane, sample) in self.lanes.iter_mut().zip(beam.lanes) {
            *lane += i64::from(sample);
        }
        Ok(())
    }

    /// Retire a beam that the caller knows is present in this view exactly once.
    ///
    /// # Errors
    ///
    /// Rejects a subtraction that would underflow the global count.
    pub fn subtract(&mut self, beam: &BeamSignature) -> MidgeResult<()> {
        let count = u32::try_from(beam.count).expect("beam count is nonnegative");
        self.count = self
            .count
            .checked_sub(count)
            .ok_or_else(|| MidgeError::InvalidArgument("optical field count underflow".into()))?;
        for (lane, sample) in self.lanes.iter_mut().zip(beam.lanes) {
            *lane -= i64::from(sample);
        }
        Ok(())
    }

    /// Matched-filter response. A negative response alone cannot rule out a key.
    #[must_use]
    pub fn response(&self, key: &[u8]) -> i64 {
        self.lanes
            .iter()
            .zip(code(key))
            .map(|(lane, chip)| lane * i64::from(chip))
            .sum()
    }

    /// Every occurrence contributes 1023. Each other code contributes at
    /// least -65, including the case where its code is identical to ours.
    #[must_use]
    pub fn may_contain(&self, key: &[u8]) -> bool {
        if self.count == 0 {
            return false;
        }
        let minimum = 1023 - MAX_CROSSTALK * i64::from(self.count - 1);
        self.response(key) >= minimum
    }
}

#[cfg(test)]
mod tests;
