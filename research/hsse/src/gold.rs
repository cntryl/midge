//! Gold codes from the ERF optical spike, with signed byte lanes for the bounded query window.

use xxhash_rust::xxh3::xxh3_64;

pub const SPECTRUM_LANES: usize = 1024;
const PERIOD: usize = SPECTRUM_LANES - 1;

// Preferred degree-ten pair x^10 + x^3 + 1 and x^10 + x^8 + x^3 + x^2 + 1.
// Duplicate the period so a cyclic shift is a contiguous slice. The last
// lane of a code is zero padding, preserving the 1023-chip correlation bound.
const fn sequence(taps: &[usize]) -> [i8; 2 * PERIOD] {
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

static FIRST: [i8; 2 * PERIOD] = sequence(&[0, 3]);
static SECOND: [i8; 2 * PERIOD] = sequence(&[0, 2, 3, 8]);

pub fn code(key: &[u8]) -> [i8; SPECTRUM_LANES] {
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

pub fn dot(a: &[i8; SPECTRUM_LANES], b: &[i8; SPECTRUM_LANES]) -> i32 {
    a.iter()
        .zip(b)
        .map(|(&x, &y)| i32::from(x) * i32::from(y))
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_preserve_a_signal_when_destructive_interference_makes_its_response_negative() {
        // Arrange
        let signal = code(b"target");
        let noise = (0_u32..1024)
            .map(|key| code(&key.to_le_bytes()))
            .find(|other| dot(&signal, other) == -65)
            .expect("the preferred pair has a negative cross-correlation");

        // Act
        let mut sum = signal;
        for (lane, chip) in sum.iter_mut().zip(noise) {
            *lane += 16 * chip;
        }

        // Assert
        assert_eq!(dot(&signal, &signal), 1023);
        assert_eq!(dot(&signal, &sum), 1023 - 16 * 65);
        assert!(dot(&signal, &sum) < 0);
        for (lane, chip) in sum.iter_mut().zip(noise) {
            *lane -= 16 * chip;
        }
        assert_eq!(sum, signal);
    }
}
