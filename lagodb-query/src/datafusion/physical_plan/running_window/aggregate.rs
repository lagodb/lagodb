//! Running values of window aggregates: SUM, MIN and MAX over fixed-width
//! types, and COUNT.
//!
//! Each reads and returns the types the window expression was planned with and
//! computes with the arithmetic of the accumulator it replaces.

use std::marker::PhantomData;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Decimal256Type, Float64Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, Int64Array,
    PrimitiveArray, RecordBatch, downcast_primitive,
};
use arrow_buffer::{NullBuffer, NullBufferBuilder};
use arrow_schema::{DataType, Schema};
use datafusion::common::Result;
use datafusion::functions_aggregate::count::Count;
use datafusion::functions_aggregate::min_max::{Max, Min};
use datafusion::functions_aggregate::sum::Sum;
use datafusion::logical_expr::{
    AggregateUDF, ColumnarValue, WindowFrame, WindowFrameBound, WindowFrameUnits,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::window::{PlainAggregateWindowExpr, WindowExpr};

use super::partitions::BatchPartitions;
use crate::datafusion::decimal_sum::{
    DecimalSum, SumCoefficient, SumInput, SumType, numeric_overflow,
};

/// An aggregate's value after each row of its partition, carried from batch to
/// batch.
trait RunningAggregate: Send {
    /// The values for the rows of one batch, given the call's argument.
    fn evaluate(
        &mut self,
        argument: &ColumnarValue,
        partitions: &BatchPartitions,
    ) -> Result<ArrayRef>;
}

/// Starts an aggregate that returns values of a type.
type StartAggregate = fn(DataType) -> Box<dyn RunningAggregate>;

/// A window function planned to run as a [`RunningAggregate`].
#[derive(Debug, Clone)]
pub(super) struct RunningCall {
    argument: Arc<dyn PhysicalExpr>,
    result_type: DataType,
    start: StartAggregate,
}

impl RunningCall {
    /// `function` over an input of `schema`, or `None` when it is no running
    /// aggregate computed here. LagoDB plans window aggregates without
    /// DISTINCT and FILTER ([`WindowFunction::Aggregate`]).
    ///
    /// [`WindowFunction::Aggregate`]: crate::plan::WindowFunction::Aggregate
    pub(super) fn try_new(
        function: &Arc<dyn WindowExpr>,
        schema: &Schema,
    ) -> Result<Option<Self>> {
        if !Self::is_running(function.get_window_frame()) {
            return Ok(None);
        }
        let Some(window) =
            function.as_any().downcast_ref::<PlainAggregateWindowExpr>()
        else {
            return Ok(None);
        };
        let aggregate = window.get_aggregate_expr();
        let arguments = aggregate.expressions();
        let [argument] = arguments.as_slice() else {
            return Ok(None);
        };
        let Some(start) =
            Self::start_of(aggregate.fun(), &argument.data_type(schema)?)
        else {
            return Ok(None);
        };
        Ok(Some(Self {
            argument: Arc::clone(argument),
            result_type: function.field()?.data_type().clone(),
            start,
        }))
    }

    pub(super) const fn result_type(&self) -> &DataType {
        &self.result_type
    }

    /// The function at the start of an input, before any row.
    pub(super) fn start(&self) -> RunningFunction {
        RunningFunction {
            argument: Arc::clone(&self.argument),
            aggregate: (self.start)(self.result_type.clone()),
        }
    }

    /// `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`.
    fn is_running(frame: &WindowFrame) -> bool {
        frame.units == WindowFrameUnits::Rows
            && frame.start_bound.is_unbounded()
            && matches!(frame.end_bound, WindowFrameBound::CurrentRow)
    }

    fn start_of(function: &AggregateUDF, input: &DataType) -> Option<StartAggregate> {
        macro_rules! minimum {
            ($input:ty) => {
                RunningCall::minimum::<$input> as StartAggregate
            };
        }
        macro_rules! maximum {
            ($input:ty) => {
                RunningCall::maximum::<$input> as StartAggregate
            };
        }
        let function = function.inner();
        let start: StartAggregate = if function.is::<Count>() {
            Self::count
        } else if function.is::<DecimalSum>() {
            match input {
                DataType::Int64 => Self::checked_sum::<Int64Type, Decimal128Type>,
                DataType::Decimal128(..) => {
                    Self::checked_sum::<Decimal128Type, Decimal128Type>
                }
                DataType::Decimal256(..) => {
                    Self::checked_sum::<Decimal256Type, Decimal256Type>
                }
                _ => return None,
            }
        } else if function.is::<Sum>() {
            match input {
                DataType::Int64 => Self::sum::<Int64Type>,
                DataType::Float64 => Self::sum::<Float64Type>,
                DataType::Decimal128(..) => Self::sum::<Decimal128Type>,
                DataType::Decimal256(..) => Self::sum::<Decimal256Type>,
                _ => return None,
            }
        } else if function.is::<Min>() {
            downcast_primitive! {
                input => (minimum),
                _ => return None,
            }
        } else if function.is::<Max>() {
            downcast_primitive! {
                input => (maximum),
                _ => return None,
            }
        } else {
            return None;
        };
        Some(start)
    }

    fn count(_result_type: DataType) -> Box<dyn RunningAggregate> {
        Box::new(RunningCount { count: 0 })
    }

    /// DataFusion's SUM, which adds with wrapping.
    fn sum<T: ArrowPrimitiveType>(
        result_type: DataType,
    ) -> Box<dyn RunningAggregate> {
        Box::new(RunningFold::<T, T, _>::new(
            T::Native::ZERO,
            result_type,
            |sum: T::Native, value: T::Native| (sum.add_wrapping(value), false),
        ))
    }

    /// LagoDB's checked SUM (`decimal_sum`).
    fn checked_sum<T: SumInput<S>, S: SumType>(
        result_type: DataType,
    ) -> Box<dyn RunningAggregate> {
        Box::new(RunningFold::<T, S, _>::new(
            S::Native::ZERO,
            result_type,
            |sum: S::Native, value: T::Native| {
                SumCoefficient::overflowing_add(sum, value.into())
            },
        ))
    }

    /// MIN in Arrow's total order, as DataFusion's compares.
    fn minimum<T: ArrowPrimitiveType>(
        result_type: DataType,
    ) -> Box<dyn RunningAggregate> {
        Box::new(RunningFold::<T, T, _>::new(
            T::Native::MAX_TOTAL_ORDER,
            result_type,
            |least: T::Native, value: T::Native| {
                (if value.is_lt(least) { value } else { least }, false)
            },
        ))
    }

    /// MAX in Arrow's total order, as DataFusion's compares.
    fn maximum<T: ArrowPrimitiveType>(
        result_type: DataType,
    ) -> Box<dyn RunningAggregate> {
        Box::new(RunningFold::<T, T, _>::new(
            T::Native::MIN_TOTAL_ORDER,
            result_type,
            |greatest: T::Native, value: T::Native| {
                (
                    if value.is_gt(greatest) {
                        value
                    } else {
                        greatest
                    },
                    false,
                )
            },
        ))
    }
}

/// A [`RunningCall`] computing over one input stream.
pub(super) struct RunningFunction {
    argument: Arc<dyn PhysicalExpr>,
    aggregate: Box<dyn RunningAggregate>,
}

impl RunningFunction {
    /// The function's column for `batch`.
    pub(super) fn evaluate(
        &mut self,
        batch: &RecordBatch,
        partitions: &BatchPartitions,
    ) -> Result<ArrayRef> {
        let argument = self.argument.evaluate(batch)?;
        self.aggregate.evaluate(&argument, partitions)
    }
}

/// A SUM, MIN or MAX, NULL until its partition's first non-NULL input `I`.
///
/// `step` returns the value after one more input and whether it left the
/// value's integer.
struct RunningFold<I, S: ArrowPrimitiveType, F> {
    /// The value of the last partition read, `None` before a non-NULL input.
    current: Option<S::Native>,
    /// The value a partition's first input is combined with.
    identity: S::Native,
    result_type: DataType,
    step: F,
    input: PhantomData<fn(I)>,
}

impl<I, S: ArrowPrimitiveType, F> RunningFold<I, S, F> {
    const fn new(identity: S::Native, result_type: DataType, step: F) -> Self {
        Self {
            current: None,
            identity,
            result_type,
            step,
            input: PhantomData,
        }
    }
}

impl<I, S, F> RunningAggregate for RunningFold<I, S, F>
where
    I: ArrowPrimitiveType,
    S: ArrowPrimitiveType,
    F: Fn(S::Native, I::Native) -> (S::Native, bool) + Send,
{
    fn evaluate(
        &mut self,
        argument: &ColumnarValue,
        partitions: &BatchPartitions,
    ) -> Result<ArrayRef> {
        let rows = partitions.rows();
        let argument = argument.to_array(rows)?;
        let values = argument.as_primitive::<I>();
        let nulls = values.nulls().filter(|nulls| nulls.null_count() > 0);
        let mut results = Vec::with_capacity(rows);
        let mut validity = NullBufferBuilder::new(rows);
        let mut overflow = false;
        let mut advance = |current: S::Native, value: I::Native| {
            let (next, overflowed) = (self.step)(current, value);
            overflow |= overflowed;
            next
        };
        for (range, continues) in partitions.runs() {
            let carried = if continues { self.current } else { None };
            // A partition's results are NULL before its first non-NULL input
            // and never after it.
            let first = match nulls {
                Some(nulls) if carried.is_none() => range
                    .clone()
                    .find(|&row| nulls.is_valid(row))
                    .unwrap_or(range.end),
                _ => range.start,
            };
            if first > range.start {
                let unset = first - range.start;
                results.resize(results.len() + unset, S::Native::default());
                validity.append_n_nulls(unset);
            }
            if first == range.end {
                self.current = None;
                continue;
            }
            let mut value = carried.unwrap_or(self.identity);
            let inputs = &values.values()[first..range.end];
            if let Some(nulls) = nulls {
                results.extend((first..range.end).zip(inputs).map(
                    |(row, &input)| {
                        if nulls.is_valid(row) {
                            value = advance(value, input);
                        }
                        value
                    },
                ));
            } else {
                results.extend(inputs.iter().map(|&input| {
                    value = advance(value, input);
                    value
                }));
            }
            validity.append_n_non_nulls(inputs.len());
            self.current = Some(value);
        }
        if overflow {
            return Err(numeric_overflow());
        }
        Ok(Arc::new(
            PrimitiveArray::<S>::new(results.into(), validity.build())
                .with_data_type(self.result_type.clone()),
        ))
    }
}

/// `COUNT(*)`, planned as the count of a constant, and `COUNT(argument)`.
struct RunningCount {
    /// The count of the last partition read.
    count: i64,
}

impl RunningAggregate for RunningCount {
    fn evaluate(
        &mut self,
        argument: &ColumnarValue,
        partitions: &BatchPartitions,
    ) -> Result<ArrayRef> {
        let rows = partitions.rows();
        let nulls = match argument {
            ColumnarValue::Array(values) => values
                .logical_nulls()
                .filter(|nulls| nulls.null_count() > 0),
            ColumnarValue::Scalar(value) => {
                value.is_null().then(|| NullBuffer::new_null(rows))
            }
        };
        let mut counts = Vec::with_capacity(rows);
        for (range, continues) in partitions.runs() {
            let mut count = if continues { self.count } else { 0 };
            if let Some(nulls) = &nulls {
                counts.extend(range.map(|row| {
                    count += i64::from(nulls.is_valid(row));
                    count
                }));
            } else {
                let before = count;
                count += range.len() as i64;
                counts.extend(before + 1..=count);
            }
            self.count = count;
        }
        Ok(Arc::new(Int64Array::from(counts)))
    }
}
