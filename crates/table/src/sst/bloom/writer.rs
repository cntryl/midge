//! Bloom filter writer for building filters during SST creation

#[cfg(any(test, feature = "internal-testing"))]
use super::reader::BloomReader;
use xxhash_rust::xxh3::xxh3_64_with_seed;

/// Seeds for the two base hashes (used in double-hashing formula)
const SEED1: u64 = 0x9E37_79B1_85EB_CA87;
const SEED2: u64 = 0xC2B2_AE3D_27D4_EB4F;

/// Target false-positive rate for per-data-block blooms (#1032).
///
/// Each false positive costs a data-block read, which dominates cold and
/// cloud miss traffic at 1%; 0.1% spends about 14.4 bits per key instead
/// of 9.6 to read roughly a tenth as many blocks.
pub const DATA_BLOCK_FALSE_POSITIVE_RATE: f64 = 0.001;

/// Bloom filter membership test result
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BloomTestResult {
    /// Key is definitely not in the set (no false negatives)
    DefinitelyNotPresent,
    /// Key might be in the set (could be false positive)
    MightBePresent,
}

impl BloomTestResult {
    /// Returns true if the key might be present (useful for conditional logic)
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn might_be_present(self) -> bool {
        matches!(self, BloomTestResult::MightBePresent)
    }

    /// Returns true if the key is definitely not present
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn definitely_not_present(self) -> bool {
        matches!(self, BloomTestResult::DefinitelyNotPresent)
    }
}

/// Trait for bloom filter operations
pub trait BloomFilterOps: Send + Sync + std::fmt::Debug {
    /// Test if a key might be in the filter
    #[cfg(any(test, feature = "internal-testing"))]
    fn contains(&self, key: &[u8]) -> BloomTestResult;

    /// Get the size of the filter in bytes
    #[cfg(any(test, feature = "internal-testing"))]
    fn size_bytes(&self) -> usize;

    /// Serialize the filter to bytes
    fn serialize(&self) -> Vec<u8>;
}

/// Bloom filter writer that builds a filter from keys during SST creation
#[derive(Debug, Clone)]
pub struct BloomWriter {
    /// Bit vector (using u8 array for simplicity)
    bits: Vec<u8>,
    /// Number of bits in the filter
    num_bits: usize,
    /// Number of keys added
    key_count: usize,
    /// Number of hash functions (adaptive, clamped to [1, 8])
    k: u8,
}

impl BloomWriter {
    /// Create a new bloom filter writer with estimated key count and false positive rate
    ///
    /// # Arguments
    /// * `estimated_keys` - Expected number of keys in the SST
    /// * `false_positive_rate` - Target false positive rate (default 0.01 for 1%)
    ///
    /// # Panics
    ///
    /// Panics if `false_positive_rate` is not finite or is outside `(0, 1]`.
    #[must_use]
    pub fn new(estimated_keys: usize, false_positive_rate: f64) -> Self {
        let num_bits = Self::calculate_bit_size(estimated_keys, false_positive_rate);
        Self::with_bit_size(estimated_keys, num_bits)
    }

    fn with_bit_size(estimated_keys: usize, num_bits: usize) -> Self {
        let num_bytes = num_bits.div_ceil(8);
        let k = Self::calculate_optimal_k(num_bits, estimated_keys);

        Self {
            bits: vec![0u8; num_bytes],
            num_bits,
            key_count: 0,
            k,
        }
    }

    /// Create a data-block bloom at [`DATA_BLOCK_FALSE_POSITIVE_RATE`].
    ///
    /// At this rate the optimal hash count exceeds the persisted maximum of
    /// eight, so `k` clamps to 8 and every released reader can decode it.
    #[must_use]
    pub fn for_data_block(estimated_keys: usize) -> Self {
        Self::with_bit_size(estimated_keys, Self::data_block_bit_size(estimated_keys))
    }

    /// Bit-vector bytes for a data-block Bloom filter before it is built.
    pub(crate) fn data_block_size_bytes(estimated_keys: usize) -> usize {
        Self::data_block_bit_size(estimated_keys).div_ceil(8)
    }

    fn data_block_bit_size(estimated_keys: usize) -> usize {
        let rounded_bits = Self::rounded_bit_size(estimated_keys, DATA_BLOCK_FALSE_POSITIVE_RATE);
        // At 0.1%, a clamped u32 key count needs fewer than 2^36 bits. The
        // rounded count is exactly representable, and a 32-bit usize must
        // still saturate at its maximum, as the decimal parse did.
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "the fixed rate gives a nonnegative integral count with intentional usize saturation"
        )]
        let num_bits = rounded_bits as usize;
        num_bits.max(64)
    }

    /// Calculate optimal k: `k_opt` = round((m/n) * ln(2)), clamped to [1, 8]
    fn calculate_optimal_k(num_bits: usize, estimated_keys: usize) -> u8 {
        if estimated_keys == 0 || num_bits == 0 {
            return 1;
        }
        let bits_per_key =
            f64::from(usize_to_u32(num_bits)) / f64::from(usize_to_u32(estimated_keys));
        let rounded = (bits_per_key * std::f64::consts::LN_2).round();
        let k_opt = rounded.to_string().parse::<u8>().unwrap_or(u8::MAX);
        k_opt.clamp(1, 8)
    }

    /// Add a key to the bloom filter
    pub fn insert(&mut self, key: &[u8]) {
        // Compute both hashes ONCE (Kirsch-Mitzenmacher optimization)
        let h1 = xxh3_64_with_seed(key, SEED1);
        let h2 = xxh3_64_with_seed(key, SEED2);
        let num_bits = usize_to_u64(self.num_bits);

        for i in 0..u64::from(self.k) {
            let combined = h1.wrapping_add(i.wrapping_mul(h2));
            let bit_index = u64_to_usize(combined % num_bits);
            let byte_index = bit_index / 8;
            let bit_offset = bit_index % 8;

            if byte_index < self.bits.len() {
                self.bits[byte_index] |= 1 << bit_offset;
            }
        }
        self.key_count += 1;
    }

    fn calculate_bit_size(n: usize, p: f64) -> usize {
        assert!(
            p.is_finite() && p > 0.0 && p <= 1.0,
            "Bloom false-positive rate must be finite and in (0, 1]"
        );

        if n == 0 {
            // Keep the empty filter structurally valid. A zero-bit filter
            // makes insert/contains perform modulo zero and can panic.
            return 64;
        }

        let rounded_bits = Self::rounded_bit_size(n, p);
        if rounded_bits <= 0.0 {
            // The valid p=1 boundary rounds to negative zero; keep the filter
            // structurally valid instead of parsing "-0" as an unsigned size.
            return 64;
        }

        rounded_bits
            .to_string()
            .parse::<usize>()
            .unwrap_or(usize::MAX)
            .max(64)
    }

    /// Round up the standard Bloom filter bit count, `-n * ln(p) / ln(2)^2`.
    fn rounded_bit_size(n: usize, p: f64) -> f64 {
        let ln_p = p.ln();
        let ln_2_sq = 2.0_f64.ln().powi(2);
        (-f64::from(usize_to_u32(n)) * ln_p / ln_2_sq).ceil()
    }

    /// Finalize and return the bloom filter reader
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn finish(self) -> BloomReader {
        BloomReader {
            bits: self.bits,
            num_bits: self.num_bits,
            key_count: self.key_count,
            k: self.k,
        }
    }

    /// Get the current size in bytes
    #[must_use]
    pub fn size_bytes(&self) -> usize {
        self.bits.len()
    }

    /// Get the actual key count
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn key_count(&self) -> usize {
        self.key_count
    }
}

impl BloomFilterOps for BloomWriter {
    #[cfg(any(test, feature = "internal-testing"))]
    fn contains(&self, key: &[u8]) -> BloomTestResult {
        // Compute both hashes ONCE (Kirsch-Mitzenmacher optimization)
        let h1 = xxh3_64_with_seed(key, SEED1);
        let h2 = xxh3_64_with_seed(key, SEED2);
        let num_bits = usize_to_u64(self.num_bits);

        for i in 0..u64::from(self.k) {
            let combined = h1.wrapping_add(i.wrapping_mul(h2));
            let bit_index = u64_to_usize(combined % num_bits);
            let byte_index = bit_index / 8;
            let bit_offset = bit_index % 8;

            if byte_index >= self.bits.len() {
                return BloomTestResult::DefinitelyNotPresent;
            }

            let is_set = (self.bits[byte_index] & (1 << bit_offset)) != 0;
            if !is_set {
                return BloomTestResult::DefinitelyNotPresent;
            }
        }

        BloomTestResult::MightBePresent
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn size_bytes(&self) -> usize {
        self.bits.len()
    }

    fn serialize(&self) -> Vec<u8> {
        let mut result = Vec::new();
        let num_bits = usize_to_u32(self.num_bits);
        let key_count = usize_to_u32(self.key_count);

        // Format: [num_bits: u32][key_count: u32][k: u8][bits: variable]
        result.extend_from_slice(&num_bits.to_le_bytes());
        result.extend_from_slice(&key_count.to_le_bytes());
        result.push(self.k);
        result.extend_from_slice(&self.bits);

        result
    }
}

fn u64_to_usize(value: u64) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

fn usize_to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn usize_to_u32(value: usize) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sst::bloom::BloomReader;

    #[test]
    fn should_match_constructed_bloom_sizes_for_data_blocks() {
        // Arrange
        let key_counts = [0, 1, 4, 5, 16, 64];

        // Act
        let estimated = key_counts.map(BloomWriter::data_block_size_bytes);

        // Assert
        assert_eq!(estimated, [8, 8, 8, 9, 29, 116]);
        assert_eq!(
            estimated,
            key_counts.map(|keys| BloomWriter::for_data_block(keys).size_bytes())
        );
    }

    #[test]
    fn should_keep_the_existing_bit_count_when_sizing_fixed_rate_filters() {
        // Arrange
        let u32_limit = u64_to_usize(u64::from(u32::MAX));
        let key_counts = (0..=4096).chain([u32_limit / 15, u32_limit / 14, u32_limit, usize::MAX]);

        for keys in key_counts {
            // Act
            let bits = BloomWriter::data_block_bit_size(keys);

            // Assert
            assert_eq!(
                bits,
                BloomWriter::calculate_bit_size(keys, DATA_BLOCK_FALSE_POSITIVE_RATE),
                "key count {keys}"
            );
        }
    }

    #[test]
    fn should_support_insert_lookup_when_zero_items_are_estimated() {
        // Arrange
        let mut bloom = BloomWriter::for_data_block(0);

        // Act
        let absent_before_insert = bloom.contains(b"key");
        bloom.insert(b"key");
        let present_after_insert = bloom.contains(b"key");

        // Assert
        assert_eq!(absent_before_insert, BloomTestResult::DefinitelyNotPresent);
        assert_eq!(present_after_insert, BloomTestResult::MightBePresent);
    }

    #[test]
    fn should_contain_key_after_insert() {
        // Arrange
        let mut filter = BloomWriter::new(100, 0.01);
        let key = b"hello";

        // Act
        filter.insert(&key[..]);
        let result = filter.contains(&key[..]);

        // Assert
        assert_eq!(result, BloomTestResult::MightBePresent);
    }

    #[test]
    fn should_return_definitely_not_present_for_missing_keys() {
        // Arrange
        let mut filter = BloomWriter::new(100, 0.01);
        filter.insert(b"hello");

        // Act
        let result = filter.contains(b"world");

        // Assert
        assert_eq!(result, BloomTestResult::DefinitelyNotPresent);
    }

    #[test]
    fn should_handle_multiple_keys() {
        // Arrange
        let mut filter = BloomWriter::new(1000, 0.01);
        let keys = vec![b"key1", b"key2", b"key3"];

        // Act
        for key in &keys {
            filter.insert(&key[..]);
        }

        // Assert
        for key in &keys {
            assert_eq!(filter.contains(&key[..]), BloomTestResult::MightBePresent);
        }
        assert_eq!(
            filter.contains(b"nonexistent"),
            BloomTestResult::DefinitelyNotPresent
        );
    }

    #[test]
    fn should_calculate_correct_bit_size() {
        // Arrange

        // Act
        let size_100 = BloomWriter::calculate_bit_size(100, 0.01);
        let size_1000 = BloomWriter::calculate_bit_size(1000, 0.01);

        // Assert
        assert!(size_100 > 0);
        assert!(size_1000 > size_100);
        assert!(size_100 >= 64);
    }

    #[test]
    fn should_serialize_bloom_filter() {
        // Arrange
        let mut filter = BloomWriter::new(100, 0.01);
        filter.insert(b"test");

        // Act
        let serialized = filter.serialize();
        // NEW format: 4 bytes num_bits + 4 bytes key_count + 1 byte k + bits
        let expected_len = 9 + filter.bits.len();

        // Assert
        assert_eq!(serialized.len(), expected_len);
        assert!(serialized.len() > 9); // Has metadata + k + bits
    }

    // ===== New comprehensive invariant tests =====

    #[test]
    fn should_have_monotonic_key_count_after_inserts() {
        // Arrange
        let mut filter = BloomWriter::new(100, 0.01);

        // Act
        let mut counts = Vec::new();
        for i in 0..10 {
            let before = filter.key_count();
            filter.insert(format!("key{i}").as_bytes());
            let after = filter.key_count();
            counts.push((before, after));
        }

        // Assert
        for (before, after) in counts {
            assert_eq!(after, before + 1, "Key count should increase by 1");
        }
    }

    #[test]
    fn should_have_zero_key_count_when_empty() {
        // Arrange

        // Act
        let filter = BloomWriter::new(100, 0.01);

        // Assert
        assert_eq!(filter.key_count(), 0);
    }

    #[test]
    fn should_maintain_consistent_size_after_inserts() {
        // Arrange
        let mut filter = BloomWriter::new(100, 0.01);
        let initial_size = filter.size_bytes();

        // Act
        filter.insert(b"key1");
        filter.insert(b"key2");

        // Assert (size should not change, only bits within array change)
        assert_eq!(filter.size_bytes(), initial_size);
    }

    #[test]
    fn should_finish_convert_preserves_state() {
        // Arrange
        let mut writer = BloomWriter::new(100, 0.01);
        writer.insert(b"test1");
        writer.insert(b"test2");
        let writer_key_count = writer.key_count();
        let writer_size = writer.size_bytes();

        // Act
        let reader = writer.finish();

        // Assert
        assert_eq!(reader.key_count(), writer_key_count);
        assert_eq!(reader.size_bytes(), writer_size);
    }

    #[test]
    fn should_calculate_bit_size_monotonically_increases() {
        // Arrange

        // Act
        let size_10 = BloomWriter::calculate_bit_size(10, 0.01);
        let size_100 = BloomWriter::calculate_bit_size(100, 0.01);
        let size_1000 = BloomWriter::calculate_bit_size(1000, 0.01);
        let size_10000 = BloomWriter::calculate_bit_size(10000, 0.01);

        // Assert
        assert!(size_10 <= size_100);
        assert!(size_100 <= size_1000);
        assert!(size_1000 <= size_10000);
    }

    #[test]
    fn should_have_minimum_bit_size_of_64() {
        // Arrange

        // Act
        let size_1 = BloomWriter::calculate_bit_size(1, 0.01);
        let size_0 = BloomWriter::calculate_bit_size(0, 0.01);

        // Assert
        assert!(size_1 >= 64);
        assert_eq!(size_0, 64);
    }

    #[test]
    fn should_calculate_fpr_respecting_target_for_high_loads() {
        // Arrange
        let mut writer = BloomWriter::new(1000, 0.01);
        for i in 0..1000 {
            writer.insert(format!("key{i}").as_bytes());
        }

        // Act
        let reader = writer.finish();
        let actual_fpr = reader.estimated_fpr();

        // Assert (should be bounded even if higher than target)
        assert!(actual_fpr > 0.0, "FPR must be positive for full filter");
        assert!(actual_fpr < 0.1, "FPR should be within reasonable bounds");
    }

    #[test]
    fn should_handle_empty_keys() {
        // Arrange
        let mut filter = BloomWriter::new(100, 0.01);

        // Act
        filter.insert(b"");
        let result = filter.contains(b"");

        // Assert
        assert_eq!(result, BloomTestResult::MightBePresent);
    }

    #[test]
    fn should_handle_large_keys() {
        // Arrange
        let mut filter = BloomWriter::new(100, 0.01);
        let large_key = vec![42u8; 10000]; // 10KB key

        // Act
        filter.insert(&large_key);
        let result = filter.contains(&large_key);

        // Assert
        assert_eq!(result, BloomTestResult::MightBePresent);
    }

    #[test]
    fn should_distinguish_different_false_positive_rates() {
        // Arrange

        // Act
        let strict_fpr_size = BloomWriter::calculate_bit_size(100, 0.001);
        let moderate_fpr_size = BloomWriter::calculate_bit_size(100, 0.01);
        let size_fpr_1 = BloomWriter::calculate_bit_size(100, 0.1);

        // Assert (lower FPR requires more bits)
        assert!(strict_fpr_size > moderate_fpr_size);
        assert!(moderate_fpr_size > size_fpr_1);
    }

    #[test]
    fn should_handle_duplicate_inserts() {
        // Arrange
        let mut filter = BloomWriter::new(100, 0.01);

        // Act
        filter.insert(b"same");
        let count_after_first = filter.key_count();
        filter.insert(b"same");
        let count_after_second = filter.key_count();

        // Assert (key_count increments even for duplicates)
        assert_eq!(count_after_second, count_after_first + 1);
        // But contains still returns MightBePresent
        assert_eq!(filter.contains(b"same"), BloomTestResult::MightBePresent);
    }

    #[test]
    fn should_serialize_format_matches_specification() {
        // Arrange
        let mut filter = BloomWriter::new(100, 0.01);
        filter.insert(b"test");

        // Act
        let serialized = filter.serialize();

        // Assert format: \[num_bits: u32\]\[key_count: u32\]\[bits...\]
        assert!(serialized.len() >= 8);
        let num_bits_bytes = &serialized[0..4];
        let key_count_bytes = &serialized[4..8];
        let num_bits = u32::from_le_bytes([
            num_bits_bytes[0],
            num_bits_bytes[1],
            num_bits_bytes[2],
            num_bits_bytes[3],
        ]) as usize;
        let key_count = u32::from_le_bytes([
            key_count_bytes[0],
            key_count_bytes[1],
            key_count_bytes[2],
            key_count_bytes[3],
        ]) as usize;
        assert_eq!(key_count, 1);
        assert!(num_bits > 0);
    }

    #[test]
    fn should_have_adaptive_k_selection() {
        // Arrange

        // Act
        let writer_small = BloomWriter::new(10, 0.01);
        let writer_large = BloomWriter::new(10000, 0.01);

        // Assert - k should be adapted based on size
        assert!(writer_small.k >= 1 && writer_small.k <= 8);
        assert!(writer_large.k >= 1 && writer_large.k <= 8);
        // Larger filters should tend to have higher k
        assert!(writer_large.k >= writer_small.k);
    }

    #[test]
    fn should_handle_fpr_values_respecting_extreme_cases() {
        // Arrange

        // Act
        let size_0 = BloomWriter::calculate_bit_size(100, 0.0001); // Very low FPR
        let size_1 = BloomWriter::calculate_bit_size(100, 0.99); // Very high FPR

        // Assert
        assert!(size_0 > 0);
        assert!(size_1 > 0);
        assert!(size_0 > size_1); // Lower FPR needs more bits
    }

    #[test]
    fn should_use_minimum_size_when_false_positive_target_is_one() {
        // Arrange

        // Act
        let size = BloomWriter::calculate_bit_size(100, 1.0);

        // Assert
        assert_eq!(size, 64);
    }

    #[test]
    fn should_reject_invalid_false_positive_targets_before_size_allocation() {
        // Arrange
        let invalid_targets = [0.0, -0.01, 1.01, f64::NAN, f64::INFINITY, f64::NEG_INFINITY];

        // Act
        let rejected = invalid_targets.map(|target| {
            std::panic::catch_unwind(|| BloomWriter::calculate_bit_size(1, target)).is_err()
        });

        // Assert
        assert_eq!(rejected, [true; 6]);
    }

    #[test]
    fn should_reject_invalid_false_positive_target_for_empty_filter() {
        // Arrange
        let invalid_targets = [0.0, -0.01, 1.01, f64::NAN, f64::INFINITY, f64::NEG_INFINITY];

        // Act
        let rejected = invalid_targets
            .map(|target| std::panic::catch_unwind(|| BloomWriter::new(0, target)).is_err());

        // Assert
        assert_eq!(rejected, [true; 6]);
    }

    #[test]
    #[should_panic(expected = "Bloom false-positive rate must be finite and in (0, 1]")]
    fn should_reject_zero_false_positive_target_before_nonempty_allocation() {
        // Arrange, Act, and Assert
        let _writer = BloomWriter::new(1, 0.0);
    }

    #[test]
    fn should_accept_one_false_positive_target_with_minimum_filter_size() {
        // Arrange
        let writer = BloomWriter::new(100, 1.0);

        // Act
        let size = writer.size_bytes();

        // Assert
        assert_eq!(size, 8);
    }

    #[test]
    fn should_size_smallest_positive_false_positive_target_without_overflow() {
        // Arrange
        let smallest_positive_target = f64::from_bits(1);

        // Act
        let writer = BloomWriter::new(1, smallest_positive_target);
        let size = writer.size_bytes();

        // Assert
        assert!((180..210).contains(&size));
    }

    #[test]
    fn should_preserve_k_in_serialization() {
        // Arrange
        let writer = BloomWriter::new(100, 0.01);
        let original_k = writer.k;

        // Act
        let serialized = writer.serialize();
        let reader = BloomReader::deserialize(&serialized).unwrap();

        // Assert
        assert_eq!(
            reader.k, original_k,
            "k must be preserved through serialization"
        );
    }
}
