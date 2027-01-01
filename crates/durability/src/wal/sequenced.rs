//! Sequenced logical WAL units owned by a writer request.
//!
//! Sequence and TTL decisions precede submission. The physical writer builds
//! the nested transaction, then applies the existing outer compression, frame
//! and CRC encoding without patching compressed bytes.

use super::encoding::{self, txn_batch_views, TxnBatchEncodeRecord};
use super::{WalOpKind, WalRecord};
use bytes::Bytes;
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult};

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct SequencedWalUnit {
    pub txn_id: u64,
    pub begin_sequence: u64,
    pub commit_sequence: u64,
    pub cf_id: u32,
    pub operations: Vec<WalRecord>,
}

impl SequencedWalUnit {
    pub fn retained_memory_bound(&self) -> MidgeResult<usize> {
        // Raw Bytes, nested payload, compressor output and outer frame can
        // coexist. The final request metadata and coalescing copy are charged
        // too; the reservation stays with the physical request until terminal.
        // Retain the established descriptor allowance for writer admission.
        let metadata = self.operations.len().saturating_mul(
            std::mem::size_of::<WalRecord>() + std::mem::size_of::<TxnBatchEncodeRecord<'_>>(),
        );
        self.frame_size_bound()?
            .checked_mul(6)
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<Self>()))
            .and_then(|bytes| bytes.checked_add(metadata))
            .ok_or_else(|| {
                MidgeError::resource_limit(
                    ResourceLimitReason::OverCapacity,
                    "WAL encode memory bound overflow".into(),
                )
            })
    }

    pub fn frame_size_bound(&self) -> MidgeResult<usize> {
        let payload = self.nested_payload_len()?;
        let template = self.transaction_outer(None);
        super::encoding::record_frame_size_bound(&template)?
            .checked_add(5)
            .and_then(|size| size.checked_add(payload))
            .ok_or_else(|| {
                MidgeError::resource_limit(
                    ResourceLimitReason::OverCapacity,
                    "WAL frame bound overflow".into(),
                )
            })
    }

    pub fn nested_payload_len(&self) -> MidgeResult<usize> {
        encoding::txn_batch_payload_records_encoded_len(txn_batch_views(&self.operations))
    }

    pub fn encode_record(&self) -> MidgeResult<WalRecord> {
        let payload = encoding::encode_txn_batch_payload_iter(
            self.txn_id,
            self.begin_sequence,
            self.commit_sequence,
            self.cf_id,
            txn_batch_views(&self.operations),
        )?;
        Ok(self.transaction_outer(Some(payload)))
    }

    fn transaction_outer(&self, value: Option<Bytes>) -> WalRecord {
        let mut outer = WalRecord::new_cf(
            self.cf_id,
            WalOpKind::TxnBatch,
            Bytes::from_static(b"txn"),
            value,
            self.commit_sequence,
        );
        outer.txn_id = Some(self.txn_id);
        outer
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::encoding::TxnBatchSize;
    use crate::wal::frame::{append_frame, WAL_FRAME_HEADER_LEN, WAL_MAX_RECORD_LEN};

    fn record(op: WalOpKind, key: &'static [u8], value: Option<Bytes>) -> WalRecord {
        let mut record = WalRecord::new_cf(3, op, Bytes::from_static(key), value, 11);
        record.txn_id = Some(5);
        record
    }

    fn unit(operations: Vec<WalRecord>) -> SequencedWalUnit {
        SequencedWalUnit {
            txn_id: 5,
            begin_sequence: 10,
            commit_sequence: 11 + operations.len() as u64,
            cf_id: 3,
            operations,
        }
    }

    fn size_of(operations: &[WalRecord]) -> TxnBatchSize {
        operations
            .iter()
            .fold(TxnBatchSize::default(), |size, operation| {
                size.with_operation(
                    operation.key.len(),
                    operation.value.as_ref().map(Bytes::len),
                    operation.range_end.as_ref().map(Bytes::len),
                    operation.expiration.is_some(),
                )
            })
    }

    /// Bytes that no value compression makes smaller.
    fn incompressible(len: usize) -> Bytes {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut bytes = Vec::with_capacity(len + 8);
        while bytes.len() < len {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            bytes.extend_from_slice(&state.to_le_bytes());
        }
        bytes.truncate(len);
        Bytes::from(bytes)
    }

    #[test]
    fn should_match_the_encoded_unit_when_a_batch_is_sized_while_staging() -> MidgeResult<()> {
        // Arrange: every operation shape a transaction can hold.
        let mut expiring = record(WalOpKind::Put, b"ttl", Some(Bytes::from_static(b"value")));
        expiring.expiration = Some(77);
        let mut range = record(WalOpKind::DeleteRange, b"a", None);
        range.range_end = Some(Bytes::from_static(b"zz"));
        let operations = vec![
            record(WalOpKind::Insert, b"key", Some(Bytes::new())),
            expiring,
            record(WalOpKind::Delete, b"gone", None),
            range,
        ];

        // Act
        let size = size_of(&operations);
        let unit = unit(operations);

        // Assert
        let decoded = encoding::txn_batch_decoded_bound(unit.nested_payload_len()?, 4);
        assert_eq!(size.replay_bound(), unit.frame_size_bound()?.max(decoded));
        assert!(size.fits_one_record());
        Ok(())
    }

    #[test]
    fn should_frame_the_largest_accepted_batch_when_nothing_compresses() -> MidgeResult<()> {
        // Arrange: the value length at which the size check changes its answer.
        let with_value = |len| TxnBatchSize::default().with_operation(1, Some(len), None, false);
        let mut largest = WAL_MAX_RECORD_LEN;
        while !with_value(largest).fits_one_record() {
            largest -= 1;
        }
        let encode = |len| -> MidgeResult<Vec<u8>> {
            let unit = unit(vec![record(
                WalOpKind::Put,
                b"k",
                Some(incompressible(len)),
            )]);
            encoding::encode(&unit.encode_record()?).map(|bytes| bytes.to_vec())
        };

        // Act
        let mut frame = Vec::new();
        let framed = append_frame(&mut frame, &encode(largest)?);
        let above = append_frame(&mut Vec::new(), &encode(largest + 7)?);

        // Assert: the check reserves six bytes for a compression tag, which a
        // value that did not compress leaves unused.
        framed?;
        assert_eq!(frame.len(), WAL_FRAME_HEADER_LEN + WAL_MAX_RECORD_LEN - 6);
        assert!(above.is_err());
        Ok(())
    }
}
