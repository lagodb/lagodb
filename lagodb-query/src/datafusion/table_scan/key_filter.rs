//! A row filter over one integer column, as a bit per key.
//!
//! The membership test of a join's dynamic filter looks every key up in the
//! build side's hash table, in its array indexed by key, or in a list. A bit
//! test costs less than any of them. The bits are set once the rows tested
//! without them pay for it, from the cheaper of two sources:
//!
//! - the keys the join published ([`BuildKeys`]), one bit set per build row;
//! - the test itself, over every key of the filter's bounds. A dimension's
//!   keys span a small range, and a fact table repeats them.
//!
//! A short list keeps its own comparisons. DataFusion's own `KeyRangeBitmap`
//! prunes containers: it can be coarser than one key per bit, and its
//! per-interval test costs more than the hash probe.

use std::cell::RefCell;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_buffer::BooleanBufferBuilder;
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

use super::batch_predicate::RowFilterCounters;
use super::build_keys::{BuildKeys, SharedBitmap};
use super::key_bitmap::{KeyBitmap, KeyRange};

/// Keys of the widest range whose bits are built by testing every key, 128 KiB
/// of bits, the cap of DataFusion's `KeyRangeBitmap`.
const MAXIMUM_TESTED_KEYS: usize = 1 << 20;

/// Keys of the longest list left to its own comparisons. DataFusion compares a
/// short list's keys with vector instructions, so a row costs in proportion to
/// the keys: measured on int4 columns, 4 keys cost less than a bit test and 25
/// keys more, which puts the balance near 13. int8 keys are twice as wide, so
/// theirs is lower.
const MAXIMUM_COMPARED_KEYS: usize = 8;

/// Keys tested per batch while the bits are built.
const BATCH_KEYS: usize = 8192;

/// What a filter knows about its keys.
enum KeyBits {
    /// The filter's expression has tested `rows` rows so far, and builds the
    /// bits of `range` once they are as many as its keys.
    Counting {
        range: KeyRange,
        rows: usize,
        reservation: MemoryReservation,
    },
    /// The join published its build keys, which span `range`. `reservation`
    /// is for the filter's own bits, should the keys not become a bitmap.
    Published {
        range: KeyRange,
        keys: Arc<BuildKeys>,
        reservation: MemoryReservation,
    },
    Built(Arc<KeyBitmap>),
    /// The filter's expression stays: the bits would take too much memory.
    Refused,
}

/// A filter over one integer column. Its expression is a membership test of
/// the key, which no key makes fail.
pub(super) struct KeyRangeFilter {
    bits: RefCell<KeyBits>,
    counters: Option<RowFilterCounters>,
}

impl KeyRangeFilter {
    /// The filter replacing the test of `expr`, a conjunct of the dynamic
    /// filter `conjuncts`: `None` unless `expr` is a join's membership test of
    /// one integer column that `conjuncts` bound on both sides, and either
    /// `build_keys` holds the join's keys or the bounds hold at most
    /// [`MAXIMUM_TESTED_KEYS`].
    pub(super) fn of_conjunct<'a>(
        expr: &Arc<dyn PhysicalExpr>,
        conjuncts: impl Iterator<Item = &'a Arc<dyn PhysicalExpr>>,
        build_keys: Option<&Arc<BuildKeys>>,
        memory_pool: &Arc<dyn MemoryPool>,
        counters: Option<&RowFilterCounters>,
    ) -> Option<Self> {
        // A lookup never leaves the process of the join that built its table,
        // so the keys published in this task are of the same build side.
        let build_keys = if expr.is::<HashTableLookupExpr>() {
            build_keys
        } else {
            if expr.is::<InListExpr>()
                && let Some(keys) = build_keys
            {
                // The join chose a list, for all of its filter's scans.
                keys.release();
            }
            None
        };
        let column = Self::tested_column(expr)?;
        let Some(range) = Self::bounds(column, conjuncts) else {
            if let Some(keys) = build_keys {
                // Every scan of the filter that tests its column reads the same
                // bounds, so none gets a range.
                keys.release();
            }
            return None;
        };
        let testable = Self::is_testable(range);
        let reservation = MemoryConsumer::new("KeyRangeFilter").register(memory_pool);
        let bits = match build_keys {
            Some(keys) if !testable || keys.rows() < range.keys() => {
                KeyBits::Published {
                    range,
                    keys: Arc::clone(keys),
                    reservation,
                }
            }
            _ if testable => {
                if let Some(keys) = build_keys {
                    keys.release();
                }
                KeyBits::Counting {
                    range,
                    rows: 0,
                    reservation,
                }
            }
            _ => return None,
        };
        Some(Self {
            bits: RefCell::new(bits),
            counters: counters.cloned(),
        })
    }

    /// Whether the bits of `range` may be set by testing each of its keys.
    const fn is_testable(range: KeyRange) -> bool {
        range.keys() <= MAXIMUM_TESTED_KEYS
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

    /// The range `conjuncts` bound `column` by on both sides.
    fn bounds<'a>(
        column: &Column,
        conjuncts: impl Iterator<Item = &'a Arc<dyn PhysicalExpr>>,
    ) -> Option<KeyRange> {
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
        KeyRange::new(min?, max?)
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
        match &mut *bits {
            KeyBits::Counting {
                range,
                rows,
                reservation,
            } => {
                if *rows < range.keys() {
                    *rows += batch.num_rows();
                } else {
                    let (range, reservation) = (*range, reservation.take());
                    *bits = Self::build(range, reservation, expr, schema)?;
                }
            }
            KeyBits::Published {
                range,
                keys,
                reservation,
            } => match keys.bitmap(*range, batch.num_rows()) {
                SharedBitmap::Pending => {}
                SharedBitmap::Built(bitmap) => {
                    if let Some(counters) = &self.counters {
                        counters.record_build_key_bitmap();
                    }
                    *bits = KeyBits::Built(bitmap);
                }
                SharedBitmap::Unavailable if Self::is_testable(*range) => {
                    *bits = KeyBits::Counting {
                        range: *range,
                        rows: batch.num_rows(),
                        reservation: reservation.take(),
                    };
                }
                SharedBitmap::Unavailable => *bits = KeyBits::Refused,
            },
            KeyBits::Built(_) | KeyBits::Refused => {}
        }
        match &*bits {
            KeyBits::Built(bitmap) => Ok(bitmap.test(batch.column(0))),
            KeyBits::Counting { .. }
            | KeyBits::Published { .. }
            | KeyBits::Refused => expr.evaluate(batch)?.into_array(batch.num_rows()),
        }
    }

    /// The result of `expr` for every key of `range`, if the memory pool has
    /// room for it: the bits are optional, so a full pool keeps the filter's
    /// own expression, as a join skips its `KeyRangeBitmap`.
    fn build(
        range: KeyRange,
        reservation: MemoryReservation,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &SchemaRef,
    ) -> Result<KeyBits> {
        if reservation.try_grow(range.bitmap_bytes()).is_err() {
            return Ok(KeyBits::Refused);
        }
        let mut bits = BooleanBufferBuilder::new(range.keys());
        for start in (0..range.keys()).step_by(BATCH_KEYS) {
            let end = range.keys().min(start + BATCH_KEYS);
            let keys = Self::keys(range, start..end, schema.field(0).data_type());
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
        Ok(KeyBits::Built(Arc::new(KeyBitmap::new(
            range,
            bits.build(),
            reservation,
        ))))
    }

    /// The keys at `offsets` of `range`. They lie between two values of
    /// `data_type`, so the narrowing keeps them.
    fn keys(
        range: KeyRange,
        offsets: Range<usize>,
        data_type: &DataType,
    ) -> ArrayRef {
        let keys = offsets.map(|offset| range.min() + offset as i64);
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
}
