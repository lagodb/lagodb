//! One bit per key of an integer range.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int16Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, ArrowPrimitiveType, BooleanArray};
use arrow_buffer::bit_util::round_upto_multiple_of_64;
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};
use arrow_schema::DataType;
use datafusion::execution::memory_pool::MemoryReservation;

/// Every integer key between two inclusive bounds.
#[derive(Clone, Copy)]
pub(super) struct KeyRange {
    min: i64,
    keys: usize,
}

impl KeyRange {
    /// The keys from `min` to `max`: `None` if there are none, or more than
    /// `usize` counts.
    pub(super) fn new(min: i64, max: i64) -> Option<Self> {
        let keys = usize::try_from(max.checked_sub(min)?)
            .ok()?
            .checked_add(1)?;
        Some(Self { min, keys })
    }

    pub(super) const fn min(self) -> i64 {
        self.min
    }

    pub(super) const fn keys(self) -> usize {
        self.keys
    }

    /// The capacity Arrow allocates for one bit per key.
    pub(super) fn bitmap_bytes(self) -> usize {
        round_upto_multiple_of_64(self.keys.div_ceil(8))
    }

    /// The position of `key`. A key below the minimum wraps past the end of
    /// the range, so one comparison with `keys` rejects both sides.
    const fn offset(self, key: i64) -> u64 {
        key.wrapping_sub(self.min) as u64
    }

    /// Set the bit in `bits` of every non-NULL key in `column`, all of which
    /// the range holds.
    fn set<T>(self, column: &ArrayRef, bits: &mut BooleanBufferBuilder)
    where
        T: ArrowPrimitiveType<Native: Into<i64>>,
    {
        let column = column.as_primitive::<T>();
        let set = |key: T::Native| {
            bits.set_bit(self.offset(key.into()) as usize, true);
        };
        if column.null_count() == 0 {
            column.values().iter().copied().for_each(set);
        } else {
            column.iter().flatten().for_each(set);
        }
    }
}

/// The keys of a range that a membership test accepts, as a bit per key.
pub(super) struct KeyBitmap {
    range: KeyRange,
    /// One bit for each key of `range`.
    bits: BooleanBuffer,
    /// Holds the memory of `bits`.
    _reservation: MemoryReservation,
}

impl KeyBitmap {
    /// `bits` has one bit for each key of `range`, and `reservation` holds
    /// their memory.
    pub(super) fn new(
        range: KeyRange,
        bits: BooleanBuffer,
        reservation: MemoryReservation,
    ) -> Self {
        assert_eq!(bits.len(), range.keys(), "one bit per key of the range");
        Self {
            range,
            bits,
            _reservation: reservation,
        }
    }

    /// The bitmap of exactly the non-NULL keys in `columns`, which are int2,
    /// int4 or int8 columns of one type whose keys all lie in `range`. The
    /// caller has checked that the bits are worth their memory, which is added
    /// to `reservation`.
    pub(super) fn of_keys(
        range: KeyRange,
        columns: &[ArrayRef],
        reservation: MemoryReservation,
    ) -> Self {
        reservation.grow(range.bitmap_bytes());
        let mut bits = BooleanBufferBuilder::new(range.keys());
        bits.advance(range.keys());
        for column in columns {
            match column.data_type() {
                DataType::Int16 => range.set::<Int16Type>(column, &mut bits),
                DataType::Int32 => range.set::<Int32Type>(column, &mut bits),
                _ => range.set::<Int64Type>(column, &mut bits),
            }
        }
        Self::new(range, bits.build(), reservation)
    }

    /// The rows of the integer column `keys` the bitmap accepts. It rejects
    /// NULL and every key outside its range.
    pub(super) fn test(&self, keys: &ArrayRef) -> ArrayRef {
        match keys.data_type() {
            DataType::Int16 => self.test_typed::<Int16Type>(keys),
            DataType::Int32 => self.test_typed::<Int32Type>(keys),
            _ => self.test_typed::<Int64Type>(keys),
        }
    }

    fn test_typed<T>(&self, keys: &ArrayRef) -> ArrayRef
    where
        T: ArrowPrimitiveType<Native: Into<i64>>,
    {
        let keys = keys.as_primitive::<T>();
        let values = keys.values();
        let accepted = BooleanBuffer::collect_bool(values.len(), |row| {
            let offset = self.range.offset(values[row].into());
            // SAFETY: `bits` has one bit for each of the range's keys.
            offset < self.range.keys as u64
                && unsafe { self.bits.value_unchecked(offset as usize) }
        });
        let accepted = match keys.nulls() {
            Some(valid) => &accepted & valid.inner(),
            None => accepted,
        };
        Arc::new(BooleanArray::new(accepted, None))
    }
}
