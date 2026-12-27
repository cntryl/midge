//! Additive point filter shared across immutable SSTs.
//!
//! A bucket stores the first two power sums of its fingerprints, plus
//! the zeroth and first sums weighted by file ID. Only a bucket with at
//! most two contributions has enough samples to certify absence.

use cntryl_midge_core::common::{MidgeError, MidgeResult};
use xxhash_rust::xxh3::xxh3_64;

mod optical;
pub use optical::{BeamSignature, GlobalOpticalField, SPECTRUM_LANES};

/// The largest 16-bit prime. File IDs are local to one immutable view.
const PRIME: u64 = 65_521;

/// A candidate is a routing hint. The SST must still verify the full key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Probe {
    Absent,
    Candidate(u16),
    Ambiguous,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Bucket {
    count: u32,
    first: u16,
    second: u16,
    file_sum: u16,
    weighted_first: u16,
}

fn residue(value: u64) -> u16 {
    u16::try_from(value % PRIME).expect("residue fits in 16 bits")
}

/// Fermat's little theorem gives the inverse of a nonzero field element.
fn inverse(mut value: u64) -> u64 {
    let mut exponent = PRIME - 2;
    let mut result = 1;
    while exponent != 0 {
        if exponent & 1 != 0 {
            result = result * value % PRIME;
        }
        value = value * value % PRIME;
        exponent >>= 1;
    }
    result
}

impl Bucket {
    fn insert(&mut self, fingerprint: u64, file: u64) -> MidgeResult<()> {
        self.count = self
            .count
            .checked_add(1)
            .ok_or_else(|| MidgeError::ResourceLimit("ERF bucket count overflow".into()))?;
        self.first = residue(u64::from(self.first) + fingerprint);
        self.second = residue(u64::from(self.second) + fingerprint * fingerprint);
        self.file_sum = residue(u64::from(self.file_sum) + file);
        self.weighted_first = residue(u64::from(self.weighted_first) + file * fingerprint);
        Ok(())
    }

    fn add(&mut self, other: &Self) {
        self.count += other.count;
        self.first = residue(u64::from(self.first) + u64::from(other.first));
        self.second = residue(u64::from(self.second) + u64::from(other.second));
        self.file_sum = residue(u64::from(self.file_sum) + u64::from(other.file_sum));
        self.weighted_first =
            residue(u64::from(self.weighted_first) + u64::from(other.weighted_first));
    }

    fn subtract(&mut self, other: &Self) {
        self.count -= other.count;
        self.first = residue(u64::from(self.first) + PRIME - u64::from(other.first));
        self.second = residue(u64::from(self.second) + PRIME - u64::from(other.second));
        self.file_sum = residue(u64::from(self.file_sum) + PRIME - u64::from(other.file_sum));
        self.weighted_first =
            residue(u64::from(self.weighted_first) + PRIME - u64::from(other.weighted_first));
    }

    fn probe(&self, fingerprint: u64) -> Probe {
        match self.count {
            0 => Probe::Absent,
            1 if fingerprint == u64::from(self.first) => Probe::Candidate(self.file_sum),
            1 => Probe::Absent,
            2 => self.probe_pair(fingerprint),
            _ => Probe::Ambiguous,
        }
    }

    fn probe_pair(&self, x: u64) -> Probe {
        // For roots a and b, 2(x-a)(x-b) = 2x(x-s1) + s1² - s2.
        let first = u64::from(self.first);
        let product = 2 * x * (x + PRIME - first) + first * first + PRIME - u64::from(self.second);
        if !product.is_multiple_of(PRIME) {
            return Probe::Absent;
        }

        // A repeated root cannot distinguish multiple file IDs. For a simple
        // root, subtract the other root's contribution and divide by x - other.
        let other = (first + PRIME - x) % PRIME;
        let difference = (x + PRIME - other) % PRIME;
        if difference == 0 {
            return Probe::Ambiguous;
        }
        let numerator =
            u64::from(self.weighted_first) + PRIME - (other * u64::from(self.file_sum)) % PRIME;
        Probe::Candidate(residue(numerator * inverse(difference)))
    }
}

/// A fixed-size, two-sample entangled resonance filter.
#[derive(Debug)]
pub struct Erf {
    buckets: Vec<Bucket>,
}

impl Erf {
    /// Heap bytes per bucket, including the exact count and file weights.
    pub const BUCKET_BYTES: usize = std::mem::size_of::<Bucket>();

    /// # Errors
    ///
    /// Returns an error for zero buckets or if the allocation cannot fit.
    pub fn new(bucket_count: usize) -> MidgeResult<Self> {
        if bucket_count == 0 {
            return Err(MidgeError::InvalidArgument(
                "ERF needs at least one bucket".into(),
            ));
        }
        let mut buckets = Vec::new();
        buckets
            .try_reserve_exact(bucket_count)
            .map_err(|_| MidgeError::ResourceLimit("ERF bucket allocation failed".into()))?;
        buckets.resize(bucket_count, Bucket::default());
        Ok(Self { buckets })
    }

    fn locate(&self, key: &[u8]) -> (usize, u64) {
        let hash = xxh3_64(key);
        let count = self.buckets.len() as u64;
        let index = usize::try_from(hash % count).expect("index fits the bucket array");
        (index, (hash / count) % PRIME)
    }

    /// Add one key-file contribution, including point tombstones.
    ///
    /// # Errors
    ///
    /// Returns an error if the file ID is outside the field or the count overflows.
    pub fn insert(&mut self, key: &[u8], file: u16) -> MidgeResult<()> {
        if u64::from(file) >= PRIME {
            return Err(MidgeError::InvalidArgument(
                "ERF file ID exceeds the field".into(),
            ));
        }
        let (index, fingerprint) = self.locate(key);
        self.buckets[index].insert(fingerprint, u64::from(file))
    }

    /// Superimpose a file's contributions using the same bucket layout and IDs.
    ///
    /// # Errors
    ///
    /// Rejects incompatible layouts or overflowing counts before changing any bucket.
    pub fn add(&mut self, other: &Self) -> MidgeResult<()> {
        self.check_layout(other)?;
        if self
            .buckets
            .iter()
            .zip(&other.buckets)
            .any(|(left, right)| left.count.checked_add(right.count).is_none())
        {
            return Err(MidgeError::ResourceLimit(
                "ERF bucket count overflow".into(),
            ));
        }
        for (left, right) in self.buckets.iter_mut().zip(&other.buckets) {
            left.add(right);
        }
        Ok(())
    }

    /// Remove a previously added contribution exactly once. The caller must
    /// establish that the file is still part of this view. The sums alone
    /// cannot prove containment in an overloaded bucket.
    ///
    /// # Errors
    ///
    /// Rejects incompatible layouts, underflow, or unequal sums for a bucket
    /// that would become empty, before changing any bucket.
    pub fn subtract(&mut self, other: &Self) -> MidgeResult<()> {
        self.check_layout(other)?;
        if self
            .buckets
            .iter()
            .zip(&other.buckets)
            .any(|(left, right)| {
                left.count < right.count || (left.count == right.count && left != right)
            })
        {
            return Err(MidgeError::InvalidArgument(
                "ERF contribution does not match".into(),
            ));
        }
        for (left, right) in self.buckets.iter_mut().zip(&other.buckets) {
            left.subtract(right);
        }
        Ok(())
    }

    fn check_layout(&self, other: &Self) -> MidgeResult<()> {
        if self.buckets.len() != other.buckets.len() {
            return Err(MidgeError::InvalidArgument(
                "ERF bucket counts differ".into(),
            ));
        }
        Ok(())
    }

    #[must_use]
    pub fn probe(&self, key: &[u8]) -> Probe {
        let (index, fingerprint) = self.locate(key);
        self.buckets[index].probe(fingerprint)
    }
}

#[cfg(test)]
mod tests;
