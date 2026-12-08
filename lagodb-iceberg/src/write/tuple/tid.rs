//! Synthetic PostgreSQL `ctid` carrier for Iceberg `(data-file, row-position)` tuples.

use lagodb_core::handles::{ItemPointer, ValidItemPointer};
use lagodb_core::table_am::TRIGGER_ROW_BLOCK_BASE;

use super::registry::{DATA_FILE_ID_BITS, DataFileId};
use crate::error::{IcebergError, IcebergResult};

/// Compact `(data-file, row-position)` tuple location carried through
/// PostgreSQL's executor as a synthetic `ctid`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SyntheticTid {
    file_id: DataFileId,
    row_position: u32,
}

impl SyntheticTid {
    const fn new(file_id: DataFileId, row_position: u32) -> Self {
        Self {
            file_id,
            row_position,
        }
    }

    #[inline]
    pub(in crate::write) const fn file_id(self) -> DataFileId {
        self.file_id
    }

    #[inline]
    pub(in crate::write) const fn row_position(self) -> u32 {
        self.row_position
    }

    #[inline]
    pub(crate) fn encode(
        file_id: DataFileId,
        position: u64,
    ) -> IcebergResult<ValidItemPointer> {
        if position > MAX_POSITION {
            return Err(IcebergError::SyntheticTidLimitExceeded);
        }
        debug_assert!(u64::from(file_id.raw()) <= FILE_MASK);
        let payload = (u64::from(file_id.raw()) << POSITION_BITS) | position;
        // The validated 17/30-bit payload is at most 2^47 - 1. Dividing that
        // by 65535 yields at most 0x80008000, below both u32::MAX and the
        // 0xC0000000 trigger-row boundary. The remainder plus one is in
        // 1..=u16::MAX.
        let block_number = (payload / OFFSET_BASE) as u32;
        let offset = ((payload % OFFSET_BASE) + 1) as u16;
        debug_assert!(block_number < TRIGGER_ROW_BLOCK_BASE);
        debug_assert_ne!(offset, 0);
        // SAFETY: `(payload % 65535) + 1` is strictly in `1..=u16::MAX`.
        Ok(unsafe { ValidItemPointer::new_unchecked(block_number, offset) })
    }

    #[inline]
    pub(crate) fn decode_valid(tid: ValidItemPointer) -> IcebergResult<Self> {
        Self::decode_parts(tid.block_number(), tid.offset())
    }

    #[inline]
    pub(crate) fn decode(tid: &ItemPointer) -> IcebergResult<Self> {
        if tid.offset == 0 {
            return Err(IcebergError::InvariantViolated(
                "ctid is not a valid Iceberg synthetic TID",
            ));
        }
        Self::decode_parts(tid.block_number, tid.offset)
    }

    #[inline]
    fn decode_parts(block_number: u32, offset: u16) -> IcebergResult<Self> {
        debug_assert_ne!(offset, 0);
        if block_number >= TRIGGER_ROW_BLOCK_BASE {
            return Err(IcebergError::InvariantViolated(
                "ctid is not a valid Iceberg synthetic TID",
            ));
        }
        // `block_number < 0xC0000000` and `offset <= u16::MAX`, so this
        // reconstruction is strictly below 2^48 and cannot overflow `u64`.
        let payload = u64::from(block_number) * OFFSET_BASE + u64::from(offset - 1);
        if payload >= PAYLOAD_LIMIT {
            return Err(IcebergError::InvariantViolated(
                "ctid is not a valid Iceberg synthetic TID",
            ));
        }
        let raw_file_id = ((payload >> POSITION_BITS) & FILE_MASK) as u32;
        // SAFETY: masking with FILE_MASK establishes the 17-bit ID bound.
        let file_id = unsafe { DataFileId::from_valid_raw(raw_file_id) };
        // Masking with the 30-bit POSITION_MASK establishes the u32 bound.
        let row_position = (payload & POSITION_MASK) as u32;
        Ok(Self::new(file_id, row_position))
    }
}

// TODO(synthetic-ctid-capacity): this 17/30-bit split caps one relation at
// 131,072 registered files and each file at 2^30 rows. Target scans may
// register files before quals eliminate all their rows, so redesign the
// identity carrier/registry before workloads can approach either bound. Both
// AM and writable FDW must use this exact protocol.
const POSITION_BITS: u32 = 30;
const MAX_POSITION: u64 = (1u64 << POSITION_BITS) - 1;
const FILE_MASK: u64 = (1u64 << DATA_FILE_ID_BITS) - 1;
const POSITION_MASK: u64 = (1u64 << POSITION_BITS) - 1;
const PAYLOAD_LIMIT: u64 = 1u64 << (DATA_FILE_ID_BITS + POSITION_BITS);
const OFFSET_BASE: u64 = u16::MAX as u64;

#[cfg(test)]
mod tests {
    use core::num::NonZeroU16;

    use super::*;

    #[test]
    fn synthetic_ctid_round_trips_boundaries() {
        let cases = [
            (0, 0),
            (0, MAX_POSITION),
            (u32::try_from(FILE_MASK).unwrap(), 0),
            (u32::try_from(FILE_MASK).unwrap(), MAX_POSITION),
        ];
        for (file_id, position) in cases {
            let file_id = DataFileId::try_from_raw(file_id).unwrap();
            let valid = SyntheticTid::encode(file_id, position).unwrap();
            assert!(valid.block_number() < TRIGGER_ROW_BLOCK_BASE);
            let decoded_valid = SyntheticTid::decode_valid(valid).unwrap();
            assert_eq!(decoded_valid.file_id(), file_id);
            assert_eq!(u64::from(decoded_valid.row_position()), position);

            let tid = ItemPointer::from(valid);
            let decoded = SyntheticTid::decode(&tid).unwrap();
            assert_eq!(decoded, decoded_valid);
        }
    }

    #[test]
    fn synthetic_ctid_rejects_out_of_range_values() {
        assert!(DataFileId::try_from_raw(1 << DATA_FILE_ID_BITS).is_err());
        assert!(
            SyntheticTid::encode(
                DataFileId::try_from_raw(0).unwrap(),
                MAX_POSITION + 1,
            )
            .is_err()
        );
        assert!(SyntheticTid::decode(&ItemPointer::default()).is_err());
        assert!(
            SyntheticTid::decode(&ItemPointer {
                block_number: TRIGGER_ROW_BLOCK_BASE,
                offset: 1,
            })
            .is_err()
        );
        assert!(
            SyntheticTid::decode_valid(ValidItemPointer::new(
                TRIGGER_ROW_BLOCK_BASE,
                NonZeroU16::new(1).unwrap(),
            ))
            .is_err()
        );
    }
}
