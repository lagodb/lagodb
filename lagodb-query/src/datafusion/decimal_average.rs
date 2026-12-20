//! Checked AVG for wide NUMERIC inputs.
//!
//! DataFusion's native AVG keeps the running sum of a `Decimal256` input in
//! `Decimal256(76, s)` with a wrapping add, which holds every sum of fewer
//! than 2^64 values only up to 56 digits
//! ([`FixedDecimalType::average`](crate::plan::FixedDecimalType::average)).
//! This AVG reads a wider `Decimal256` input as it is, sums it through the
//! checked i256 addition of the checked SUM (`decimal_sum`) and raises
//! PostgreSQL's NUMERIC overflow error when a sum leaves i256. Everything else
//! is native AVG's: the result type `Decimal256(p + 4, s + 4)` capped at 76,
//! the state of a UInt64 count and a `Decimal256(76, s)` sum, both NULL for a
//! group without values, and the final checked scaling and truncating
//! division of DataFusion's `DecimalAverager`.

use std::fmt::{self, Debug, Formatter};
use std::mem::{size_of, size_of_val};
use std::sync::{Arc, LazyLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal256Type, UInt64Type};
use arrow_array::{Array, ArrayRef, BooleanArray, PrimitiveArray, UInt64Array};
use arrow_buffer::{NullBuffer, ScalarBuffer, i256};
use arrow_schema::{
    DECIMAL256_MAX_PRECISION, DECIMAL256_MAX_SCALE, DataType, Field, FieldRef,
};
use datafusion::arrow::compute::sum;
use datafusion::common::{Result, ScalarValue, internal_err, plan_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::{AggregateOrderSensitivity, format_state_name};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, Expr, GroupsAccumulator,
    ReversedUDAF, Signature, Volatility,
};
use datafusion::physical_expr::NullState;
use datafusion::physical_expr::aggregate::utils::DecimalAverager;
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::nulls::filtered_null_mask;

use super::decimal_sum::{add_values, numeric_overflow};

pub(super) const NAME: &str = "lagodb_decimal_average";

/// Digits DataFusion's AVG adds to both the precision and the scale of its
/// input (`average.rs` `avg_decimal_return_type`).
const AVERAGE_DIGITS: u8 = 4;

static DECIMAL_AVERAGE: LazyLock<Arc<AggregateUDF>> = LazyLock::new(|| {
    Arc::new(AggregateUDF::from(DecimalAverage {
        signature: Signature::any(1, Volatility::Immutable),
    }))
});

pub(super) fn average(argument: Expr) -> Expr {
    DECIMAL_AVERAGE.call(vec![argument])
}

pub(super) fn udaf() -> Arc<AggregateUDF> {
    Arc::clone(&DECIMAL_AVERAGE)
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct DecimalAverage {
    signature: Signature,
}

impl DecimalAverage {
    /// The scale of a non-DISTINCT call's `Decimal256` input. Planning never
    /// pushes a DISTINCT NUMERIC AVG down.
    fn input_scale(args: &AccumulatorArgs<'_>) -> Result<i8> {
        match args.expr_fields {
            [input] if !args.is_distinct => match input.data_type() {
                DataType::Decimal256(_, scale) => Ok(*scale),
                input => internal_err!("{NAME} cannot accumulate {input}"),
            },
            _ => internal_err!("{NAME} requires one non-DISTINCT argument"),
        }
    }

    /// The running sum type, native AVG's `avg_sum_data_type`.
    const fn sum_type(scale: i8) -> DataType {
        DataType::Decimal256(DECIMAL256_MAX_PRECISION, scale)
    }

    fn averages(args: &AccumulatorArgs<'_>) -> Result<Averages> {
        let scale = Self::input_scale(args)?;
        let result_type = args.return_type().clone();
        let DataType::Decimal256(precision, result_scale) = result_type else {
            return internal_err!("{NAME} returns {result_type}");
        };
        Ok(Averages {
            averager: DecimalAverager::try_new(scale, precision, result_scale)?,
            sum_type: Self::sum_type(scale),
            result_type,
        })
    }
}

impl AggregateUDFImpl for DecimalAverage {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [DataType::Decimal256(precision, scale)] => Ok(DataType::Decimal256(
                (precision + AVERAGE_DIGITS).min(DECIMAL256_MAX_PRECISION),
                scale
                    .saturating_add_unsigned(AVERAGE_DIGITS)
                    .min(DECIMAL256_MAX_SCALE),
            )),
            _ => plan_err!("{NAME} requires one Decimal256 argument"),
        }
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(CheckedAverage {
            count: 0,
            sum: i256::ZERO,
            averages: Self::averages(&args)?,
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let [input] = args.input_fields else {
            return internal_err!("{NAME} requires one argument");
        };
        let DataType::Decimal256(_, scale) = input.data_type() else {
            return internal_err!("{NAME} cannot accumulate {}", input.data_type());
        };
        Ok(vec![
            Field::new(
                format_state_name(args.name, "count"),
                DataType::UInt64,
                true,
            )
            .into(),
            Field::new(
                format_state_name(args.name, "sum"),
                Self::sum_type(*scale),
                true,
            )
            .into(),
        ])
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !args.is_distinct
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(CheckedGroupAverages {
            counts: Vec::new(),
            sums: Vec::new(),
            null_state: NullState::new(),
            averages: Self::averages(&args)?,
        }))
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    /// A reversed window frame no longer starts at the partition's first
    /// row, so DataFusion would evaluate it by retracting rows, which this
    /// accumulator does not support.
    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::NotSupported
    }
}

/// The types and final division shared by both accumulators.
struct Averages {
    averager: DecimalAverager<Decimal256Type>,
    sum_type: DataType,
    result_type: DataType,
}

/// `DecimalAverager` has no `Debug`; native AVG's accumulator also lists
/// only its types.
impl Debug for Averages {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Averages")
            .field("sum_type", &self.sum_type)
            .field("result_type", &self.result_type)
            .finish_non_exhaustive()
    }
}

impl Averages {
    /// The average of `count` values summing to `sum`; `count` is nonzero.
    fn average(&self, sum: i256, count: u64) -> Result<i256> {
        self.averager.avg(sum, i256::from_i128(i128::from(count)))
    }
}

/// The AVG of an aggregate without groups.
#[derive(Debug)]
struct CheckedAverage {
    count: u64,
    sum: i256,
    averages: Averages,
}

impl CheckedAverage {
    fn add(&mut self, sums: &PrimitiveArray<Decimal256Type>) -> Result<()> {
        if sums.null_count() != sums.len() {
            self.sum = add_values::<_, Decimal256Type>(self.sum, sums)?;
        }
        Ok(())
    }
}

impl Accumulator for CheckedAverage {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = values[0].as_primitive::<Decimal256Type>();
        self.count += (values.len() - values.null_count()) as u64;
        self.add(values)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.count += sum(states[0].as_primitive::<UInt64Type>()).unwrap_or_default();
        self.add(states[1].as_primitive::<Decimal256Type>())
    }

    /// Both fields are NULL without a non-NULL value, as native AVG's are.
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let (count, sum) = if self.count == 0 {
            (None, None)
        } else {
            (Some(self.count), Some(self.sum))
        };
        Ok(vec![
            ScalarValue::UInt64(count),
            ScalarValue::new_primitive::<Decimal256Type>(
                sum,
                &self.averages.sum_type,
            )?,
        ])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let average = if self.count == 0 {
            None
        } else {
            Some(self.averages.average(self.sum, self.count)?)
        };
        ScalarValue::new_primitive::<Decimal256Type>(
            average,
            &self.averages.result_type,
        )
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }
}

/// Per-group AVGs, following DataFusion's `AvgGroupsAccumulator`.
struct CheckedGroupAverages {
    counts: Vec<u64>,
    sums: Vec<i256>,
    /// Groups that have seen a non-NULL, unfiltered value.
    null_state: NullState,
    averages: Averages,
}

impl CheckedGroupAverages {
    /// The count and sum state arrays, NULL together.
    fn state_arrays(
        &self,
        counts: ScalarBuffer<u64>,
        sums: ScalarBuffer<i256>,
        nulls: Option<NullBuffer>,
    ) -> Vec<ArrayRef> {
        let counts = UInt64Array::new(counts, nulls.clone());
        let sums = PrimitiveArray::<Decimal256Type>::new(sums, nulls)
            .with_data_type(self.averages.sum_type.clone());
        vec![Arc::new(counts), Arc::new(sums)]
    }
}

impl GroupsAccumulator for CheckedGroupAverages {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        let values = values[0].as_primitive::<Decimal256Type>();
        self.counts.resize(total_num_groups, 0);
        self.sums.resize(total_num_groups, i256::ZERO);
        let (counts, sums) = (&mut self.counts, &mut self.sums);
        let mut overflow = false;
        self.null_state.accumulate(
            group_indices,
            values,
            opt_filter,
            total_num_groups,
            |group, value| {
                let (sum, overflowed) = sums[group].overflowing_add(value);
                sums[group] = sum;
                overflow |= overflowed;
                counts[group] += 1;
            },
        );
        if overflow {
            Err(numeric_overflow())
        } else {
            Ok(())
        }
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let counts = emit_to.take_needed(&mut self.counts);
        let sums = emit_to.take_needed(&mut self.sums);
        let nulls = self.null_state.build(emit_to);
        // A group without values has count 0 and a NULL slot.
        let averages = sums
            .into_iter()
            .zip(counts)
            .map(|(sum, count)| {
                if count == 0 {
                    Ok(i256::ZERO)
                } else {
                    self.averages.average(sum, count)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(
            PrimitiveArray::<Decimal256Type>::new(averages.into(), nulls)
                .with_data_type(self.averages.result_type.clone()),
        ))
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let counts = emit_to.take_needed(&mut self.counts);
        let sums = emit_to.take_needed(&mut self.sums);
        let nulls = self.null_state.build(emit_to);
        Ok(self.state_arrays(counts.into(), sums.into(), nulls))
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        let partial_counts = values[0].as_primitive::<UInt64Type>();
        let partial_sums = values[1].as_primitive::<Decimal256Type>();
        self.counts.resize(total_num_groups, 0);
        self.sums.resize(total_num_groups, i256::ZERO);
        let counts = &mut self.counts;
        self.null_state.accumulate(
            group_indices,
            partial_counts,
            None,
            total_num_groups,
            |group, partial_count| counts[group] += partial_count,
        );
        let sums = &mut self.sums;
        let mut overflow = false;
        self.null_state.accumulate(
            group_indices,
            partial_sums,
            None,
            total_num_groups,
            |group, partial_sum| {
                let (sum, overflowed) = sums[group].overflowing_add(partial_sum);
                sums[group] = sum;
                overflow |= overflowed;
            },
        );
        if overflow {
            Err(numeric_overflow())
        } else {
            Ok(())
        }
    }

    /// Each input row becomes the state of a one-row AVG: count 1 and the
    /// value as its sum, both NULL where the value is NULL or filtered out.
    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let values = values[0].as_primitive::<Decimal256Type>();
        let nulls = filtered_null_mask(opt_filter, values);
        Ok(self.state_arrays(
            vec![1; values.len()].into(),
            values.values().clone(),
            nulls,
        ))
    }

    fn size(&self) -> usize {
        self.counts.capacity() * size_of::<u64>()
            + self.sums.capacity() * size_of::<i256>()
            + self.null_state.size()
    }
}
