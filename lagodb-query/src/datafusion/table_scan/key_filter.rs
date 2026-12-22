//! A row filter over one integer column with known bounds, as a bit per key.
//!
//! The membership test of a join's dynamic filter looks every key up in the
//! build side's hash table, in its array indexed by key, or in a list. A
//! dimension's keys span a small range, and a fact table repeats them, so the
//! bits are built once a scan has tested as many rows as the range has keys:
//! building tests each key of the range once, no more keys than the rows
//! already tested, and each later row costs one bit test. A short list keeps
//! its own comparisons. DataFusion's own `KeyRangeBitmap` prunes containers: it
//! can be coarser than one key per bit, and its per-interval test costs more
//! than the hash probe.

use std::cell::RefCell;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int16Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, ArrowPrimitiveType, BooleanArray, RecordBatch};
use arrow_buffer::bit_util::round_upto_multiple_of_64;
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};
use arrow_schema::{DataType, SchemaRef};
use datafusion::common::cast::as_boolean_array;
use datafusion::common::{Result, ScalarValue};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryPool, MemoryReservation,
};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, InListExpr, Literal,
};
use datafusion::physical_plan::joins::HashTableLookupExpr;

/// Keys of the widest range a filter keeps, 128 KiB of bits, the cap of
/// DataFusion's `KeyRangeBitmap`.
const MAXIMUM_KEYS: usize = 1 << 20;

/// Keys of the longest list left to its own comparisons. DataFusion compares a
/// short list's keys with vector instructions, so a row costs in proportion to
/// the keys: measured on int4 columns, 4 keys cost less than a bit test and 25
/// keys more, which puts the balance near 13. int8 keys are twice as wide, so
/// theirs is lower.
const MAXIMUM_COMPARED_KEYS: usize = 8;

/// Keys tested per batch while the bits are built.
const BATCH_KEYS: usize = 8192;

/// The inclusive bounds of the one integer column a filter reads.
#[derive(Clone, Copy)]
pub(super) struct KeyRange {
    min: i64,
    keys: usize,
}

impl KeyRange {
    /// The range `conjuncts`, the filter `expr` is a conjunct of, bounds the
    /// column of `expr` by: `None` unless `expr` is a join's membership test of
    /// one integer column bounded on both sides within [`MAXIMUM_KEYS`] keys.
    pub(super) fn of_filter<'a>(
        expr: &Arc<dyn PhysicalExpr>,
        conjuncts: impl Iterator<Item = &'a Arc<dyn PhysicalExpr>>,
    ) -> Option<Self> {
        let column = Self::tested_column(expr)?;
        let (mut min, mut max) = (None, None);
        for conjunct in conjuncts {
            let Some((operator, bound)) = Self::bound(conjunct, column) else {
                continue;
            };
            match operator {
                Operator::GtEq => min = min.max(Some(bound)),
                Operator::LtEq => {
                    max = Some(max.map_or(bound, |max: i64| max.min(bound)));
                }
                _ => {}
            }
        }
        let (min, max) = (min?, max?);
        let keys = usize::try_from(max.checked_sub(min)?)
            .ok()?
            .checked_add(1)?;
        (keys <= MAXIMUM_KEYS).then_some(Self { min, keys })
    }

    /// The column whose membership `expr` tests, unless it does by a list of
    /// at most [`MAXIMUM_COMPARED_KEYS`]. The key must be the column itself:
    /// building the bits evaluates keys no row holds, and an expression over
    /// the column, such as `1000 / key`, can fail for them.
    fn tested_column(expr: &Arc<dyn PhysicalExpr>) -> Option<&Column> {
        let key = if let Some(list) = expr.downcast_ref::<InListExpr>() {
            (list.len() > MAXIMUM_COMPARED_KEYS).then(|| list.expr())?
        } else {
            let lookup = expr.downcast_ref::<HashTableLookupExpr>()?;
            let &[key] = lookup.children().as_slice() else {
                return None;
            };
            key
        };
        key.downcast_ref::<Column>()
    }

    /// The comparison of `column` with an integer literal `conjunct` is.
    fn bound(
        conjunct: &Arc<dyn PhysicalExpr>,
        column: &Column,
    ) -> Option<(Operator, i64)> {
        let comparison = conjunct.downcast_ref::<BinaryExpr>()?;
        if comparison.left().downcast_ref::<Column>()? != column {
            return None;
        }
        let bound = match comparison.right().downcast_ref::<Literal>()?.value() {
            ScalarValue::Int16(Some(value)) => i64::from(*value),
            ScalarValue::Int32(Some(value)) => i64::from(*value),
            ScalarValue::Int64(Some(value)) => *value,
            _ => return None,
        };
        Some((*comparison.op(), bound))
    }
}

/// What a filter knows about its keys.
enum KeyBits {
    /// Rows tested by the filter's expression so far.
    Counting(usize),
    /// Bit `i` is the filter's result for the key `min + i`.
    Built(BooleanBuffer),
    /// The memory pool had no room for the bits.
    Refused,
}

/// A filter over one column whose keys lie in `range`. Its expression is a
/// membership test of the key, which no key makes fail.
pub(super) struct KeyRangeFilter {
    range: KeyRange,
    bits: RefCell<KeyBits>,
    /// Holds the bits' memory. They are optional, so a full pool keeps the
    /// filter's own expression, as a join skips its `KeyRangeBitmap`.
    reservation: MemoryReservation,
}

impl KeyRangeFilter {
    pub(super) fn new(range: KeyRange, memory_pool: &Arc<dyn MemoryPool>) -> Self {
        Self {
            range,
            bits: RefCell::new(KeyBits::Counting(0)),
            reservation: MemoryConsumer::new("KeyRangeFilter").register(memory_pool),
        }
    }

    /// The rows of `batch`, whose only column holds the keys, that `expr`
    /// accepts. A key outside the range, or NULL, is one the bounds of the
    /// same conjunction reject.
    pub(super) fn evaluate(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &SchemaRef,
        batch: &RecordBatch,
    ) -> Result<ArrayRef> {
        let mut bits = self.bits.borrow_mut();
        if let KeyBits::Counting(rows) = &mut *bits {
            if *rows < self.range.keys {
                *rows += batch.num_rows();
            } else {
                *bits = self.build(expr, schema)?;
            }
        }
        let KeyBits::Built(bits) = &*bits else {
            return expr.evaluate(batch)?.into_array(batch.num_rows());
        };
        let keys = batch.column(0);
        Ok(match keys.data_type() {
            DataType::Int16 => self.test::<Int16Type>(bits, keys),
            DataType::Int32 => self.test::<Int32Type>(bits, keys),
            _ => self.test::<Int64Type>(bits, keys),
        })
    }

    /// The result of `expr` for every key of the range, if the memory pool has
    /// room for it.
    fn build(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &SchemaRef,
    ) -> Result<KeyBits> {
        // The capacity Arrow allocates for the bits.
        let bytes = round_upto_multiple_of_64(self.range.keys.div_ceil(8));
        if self.reservation.try_grow(bytes).is_err() {
            return Ok(KeyBits::Refused);
        }
        let mut bits = BooleanBufferBuilder::new(self.range.keys);
        for start in (0..self.range.keys).step_by(BATCH_KEYS) {
            let end = self.range.keys.min(start + BATCH_KEYS);
            let keys = self.keys(start..end, schema.field(0).data_type());
            let batch = RecordBatch::try_new(Arc::clone(schema), vec![keys])?;
            let accepted = expr.evaluate(&batch)?.into_array(end - start)?;
            let accepted = as_boolean_array(&accepted)?;
            match accepted.nulls() {
                Some(valid) => {
                    bits.append_buffer(&(accepted.values() & valid.inner()));
                }
                None => bits.append_buffer(accepted.values()),
            }
        }
        Ok(KeyBits::Built(bits.finish()))
    }

    /// The keys at `offsets` of the range. They lie between two values of
    /// `data_type`, so the narrowing keeps them.
    fn keys(&self, offsets: Range<usize>, data_type: &DataType) -> ArrayRef {
        let keys = offsets.map(|offset| self.range.min + offset as i64);
        match data_type {
            DataType::Int16 => Arc::new(
                keys.map(|key| key as i16)
                    .collect::<arrow_array::Int16Array>(),
            ),
            DataType::Int32 => Arc::new(
                keys.map(|key| key as i32)
                    .collect::<arrow_array::Int32Array>(),
            ),
            _ => Arc::new(keys.collect::<arrow_array::Int64Array>()),
        }
    }

    fn test<T>(&self, bits: &BooleanBuffer, keys: &ArrayRef) -> ArrayRef
    where
        T: ArrowPrimitiveType<Native: Into<i64>>,
    {
        let keys = keys.as_primitive::<T>();
        let values = keys.values();
        let accepted = BooleanBuffer::collect_bool(values.len(), |row| {
            let key: i64 = values[row].into();
            // A key below the minimum wraps past the end of the range.
            let offset = key.wrapping_sub(self.range.min) as u64;
            // SAFETY: `bits` has one bit for each of the range's keys.
            offset < self.range.keys as u64
                && unsafe { bits.value_unchecked(offset as usize) }
        });
        let accepted = match keys.nulls() {
            Some(valid) => &accepted & valid.inner(),
            None => accepted,
        };
        Arc::new(BooleanArray::new(accepted, None))
    }
}
