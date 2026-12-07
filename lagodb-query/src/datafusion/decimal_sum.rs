//! Checked SUM for int8 and wide NUMERIC inputs.
//!
//! PostgreSQL accumulates sum(int8) in int128 (`int8_avg_accum`) and never
//! overflows a NUMERIC sum. DataFusion's native SUM adds with `add_wrapping`,
//! which stays exact only while the input precision leaves room for every row
//! count ([`FixedDecimalType::sum`](crate::plan::FixedDecimalType::sum)). This
//! SUM reads its input as it is, without a widening cast, accumulates int8 and
//! Decimal128 inputs in i128 and a Decimal256 input in i256, and raises
//! PostgreSQL's NUMERIC overflow error when a sum leaves that integer. Its
//! result is `Decimal128(38, s)` or `Decimal256(76, s)`: Arrow never validates
//! a decimal precision, so a sum beyond those digits that fits the integer is
//! exact.
//!
//! A batch accumulates without branching on overflow and checks one flag at
//! its end. Partial states are sums of the result type and merge through the
//! same checked addition, so no state carries a wrapped value. The checked
//! NUMERIC AVG (`decimal_average`) adds through the same addition.

use std::fmt::Debug;
use std::marker::PhantomData;
use std::mem::{size_of, size_of_val};
use std::ops::BitAnd;
use std::sync::{Arc, LazyLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Decimal256Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, BooleanArray, PrimitiveArray,
};
use arrow_buffer::{ArrowNativeType, NullBuffer, ScalarBuffer, i256};
use arrow_schema::{
    DECIMAL128_MAX_PRECISION, DECIMAL256_MAX_PRECISION, DataType, Field, FieldRef,
};
use datafusion::common::{
    DataFusionError, Result, ScalarValue, internal_err, plan_err,
};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::{AggregateOrderSensitivity, format_state_name};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, Expr, GroupsAccumulator,
    ReversedUDAF, Signature, Volatility,
};
use datafusion::physical_expr::NullState;

use super::error::QueryExecutionError;

pub(super) const NAME: &str = "lagodb_decimal_sum";

static DECIMAL_SUM: LazyLock<Arc<AggregateUDF>> = LazyLock::new(|| {
    Arc::new(AggregateUDF::from(DecimalSum {
        signature: Signature::any(1, Volatility::Immutable),
    }))
});

pub(super) fn sum(argument: Expr) -> Expr {
    DECIMAL_SUM.call(vec![argument])
}

pub(super) fn udaf() -> Arc<AggregateUDF> {
    Arc::clone(&DECIMAL_SUM)
}

/// PostgreSQL's NUMERIC overflow error, raised when a checked sum leaves its
/// integer.
#[cold]
pub(super) fn numeric_overflow() -> DataFusionError {
    DataFusionError::External(Box::new(QueryExecutionError::numeric_overflow()))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct DecimalSum {
    signature: Signature,
}

/// An input this SUM accumulates in the coefficients of `S`: int8 and
/// Decimal128 in i128, Decimal256 in i256.
pub(super) trait SumInput<S: ArrowPrimitiveType>:
    Sized + ArrowPrimitiveType<Native: Into<S::Native>> + Debug + Send + Sync
{
    /// The coefficients of one-row sums of `values`, the state
    /// `convert_to_state` emits. An input of the state's own type is its own
    /// state and shares its buffer.
    fn state_values(values: &PrimitiveArray<Self>) -> ScalarBuffer<S::Native>;
}

impl SumInput<Decimal128Type> for Int64Type {
    fn state_values(values: &PrimitiveArray<Self>) -> ScalarBuffer<i128> {
        values
            .values()
            .iter()
            .map(|&value| i128::from(value))
            .collect()
    }
}

impl SumInput<Decimal128Type> for Decimal128Type {
    fn state_values(values: &PrimitiveArray<Self>) -> ScalarBuffer<i128> {
        values.values().clone()
    }
}

impl SumInput<Decimal256Type> for Decimal256Type {
    fn state_values(values: &PrimitiveArray<Self>) -> ScalarBuffer<i256> {
        values.values().clone()
    }
}

/// The result and partial state type of a checked sum, whose partial sums
/// merge as inputs of the same type.
pub(super) trait SumType:
    Sized + SumInput<Self> + ArrowPrimitiveType<Native: SumCoefficient>
{
}

impl SumType for Decimal128Type {}

impl SumType for Decimal256Type {}

/// The integer a checked sum accumulates in: i128 or i256.
pub(super) trait SumCoefficient:
    ArrowNativeType + BitAnd<Output = Self>
{
    /// The wrapping sum, and whether the exact sum left the integer.
    fn overflowing_add(self, other: Self) -> (Self, bool);

    /// All ones for a valid slot's bit 1, zero for a NULL slot's bit 0.
    fn lane_mask(valid: u64) -> Self;
}

impl SumCoefficient for i128 {
    fn overflowing_add(self, other: Self) -> (Self, bool) {
        i128::overflowing_add(self, other)
    }

    fn lane_mask(valid: u64) -> Self {
        -Self::from(valid)
    }
}

impl SumCoefficient for i256 {
    fn overflowing_add(self, other: Self) -> (Self, bool) {
        i256::overflowing_add(self, other)
    }

    fn lane_mask(valid: u64) -> Self {
        Self::from_i128(-i128::from(valid))
    }
}

impl DecimalSum {
    /// The validated input type of a non-DISTINCT call. Compilation routes
    /// DISTINCT SUM(int8) to the native SUM, whose distinct state holds it.
    fn input_type<'a>(args: &'a AccumulatorArgs<'_>) -> Result<&'a DataType> {
        match args.expr_fields {
            [input] if !args.is_distinct => Ok(input.data_type()),
            _ => internal_err!("{NAME} requires one non-DISTINCT argument"),
        }
    }
}

impl AggregateUDFImpl for DecimalSum {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [DataType::Int64] => {
                Ok(DataType::Decimal128(DECIMAL128_MAX_PRECISION, 0))
            }
            [DataType::Decimal128(_, scale)] => {
                Ok(DataType::Decimal128(DECIMAL128_MAX_PRECISION, *scale))
            }
            [DataType::Decimal256(_, scale)] => {
                Ok(DataType::Decimal256(DECIMAL256_MAX_PRECISION, *scale))
            }
            _ => plan_err!("{NAME} requires one int8 or decimal argument"),
        }
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let result_type = args.return_type().clone();
        match Self::input_type(&args)? {
            DataType::Int64 => Ok(Box::new(
                CheckedSum::<Int64Type, Decimal128Type>::new(result_type),
            )),
            DataType::Decimal128(..) => Ok(Box::new(CheckedSum::<
                Decimal128Type,
                Decimal128Type,
            >::new(result_type))),
            DataType::Decimal256(..) => Ok(Box::new(CheckedSum::<
                Decimal256Type,
                Decimal256Type,
            >::new(result_type))),
            input => internal_err!("{NAME} cannot accumulate {input}"),
        }
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Field::new(
                format_state_name(args.name, "sum"),
                args.return_type().clone(),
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
        let result_type = args.return_type().clone();
        match Self::input_type(&args)? {
            DataType::Int64 => Ok(Box::new(CheckedGroupSums::<
                Int64Type,
                Decimal128Type,
            >::new(result_type))),
            DataType::Decimal128(..) => Ok(Box::new(CheckedGroupSums::<
                Decimal128Type,
                Decimal128Type,
            >::new(result_type))),
            DataType::Decimal256(..) => Ok(Box::new(CheckedGroupSums::<
                Decimal256Type,
                Decimal256Type,
            >::new(result_type))),
            input => internal_err!("{NAME} cannot accumulate {input}"),
        }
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

/// Slots per validity bitmap word.
const VALIDITY_WORD_BITS: usize = 64;

/// Add every value to `sum`, reporting whether any step left the integer.
fn add_all<C: SumCoefficient>(sum: C, values: impl Iterator<Item = C>) -> (C, bool) {
    values.fold((sum, false), |(sum, overflow), value| {
        let (sum, overflowed) = sum.overflowing_add(value);
        (sum, overflow | overflowed)
    })
}

/// Add every non-NULL value of `values` to `sum` in one pass, raising
/// PostgreSQL's NUMERIC overflow error if any step left the integer.
pub(super) fn add_values<A: SumInput<S>, S: SumType>(
    sum: S::Native,
    values: &PrimitiveArray<A>,
) -> Result<S::Native> {
    let (sum, overflow) = match values.nulls() {
        None => add_all(
            sum,
            values
                .values()
                .iter()
                .map(|&value| Into::<S::Native>::into(value)),
        ),
        // One validity word masks each 64 values, as Arrow's nullable `sum`
        // lanes do: a valid bit widens to an all-ones mask and a NULL slot
        // adds zero, so its arbitrary value never sets the overflow flag.
        Some(nulls) => add_all(
            sum,
            values
                .values()
                .chunks(VALIDITY_WORD_BITS)
                .zip(nulls.inner().bit_chunks().iter_padded())
                .flat_map(|(chunk, valid)| {
                    chunk.iter().enumerate().map(move |(lane, &value)| {
                        Into::<S::Native>::into(value)
                            & <S::Native as SumCoefficient>::lane_mask(
                                valid >> lane & 1,
                            )
                    })
                }),
        ),
    };
    if overflow {
        Err(numeric_overflow())
    } else {
        Ok(sum)
    }
}

/// The validity of a state built row by row from `values`: NULL where the
/// value is NULL or `opt_filter` drops the row.
pub(super) fn state_nulls(
    values: Option<&NullBuffer>,
    opt_filter: Option<&BooleanArray>,
) -> Option<NullBuffer> {
    let filter = opt_filter.map(|filter| {
        NullBuffer::new(match filter.nulls() {
            Some(valid) => valid.inner() & filter.values(),
            None => filter.values().clone(),
        })
    });
    NullBuffer::union(values, filter.as_ref())
}

/// The SUM of an aggregate without groups.
#[derive(Debug)]
struct CheckedSum<T, S: ArrowPrimitiveType> {
    sum: Option<S::Native>,
    result_type: DataType,
    input: PhantomData<T>,
}

impl<T: SumInput<S>, S: SumType> CheckedSum<T, S> {
    const fn new(result_type: DataType) -> Self {
        Self {
            sum: None,
            result_type,
            input: PhantomData,
        }
    }

    fn add<A: SumInput<S>>(&mut self, values: &PrimitiveArray<A>) -> Result<()> {
        if values.null_count() == values.len() {
            return Ok(());
        }
        self.sum = Some(add_values(self.sum.unwrap_or_default(), values)?);
        Ok(())
    }
}

impl<T: SumInput<S>, S: SumType> Accumulator for CheckedSum<T, S> {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add(values[0].as_primitive::<T>())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.add(states[0].as_primitive::<S>())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        ScalarValue::new_primitive::<S>(self.sum, &self.result_type)
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }
}

/// Per-group sums, following DataFusion's `PrimitiveGroupsAccumulator`.
struct CheckedGroupSums<T, S: ArrowPrimitiveType> {
    sums: Vec<S::Native>,
    /// Groups that have seen a non-NULL, unfiltered value.
    null_state: NullState,
    result_type: DataType,
    input: PhantomData<T>,
}

impl<T: SumInput<S>, S: SumType> CheckedGroupSums<T, S> {
    fn new(result_type: DataType) -> Self {
        Self {
            sums: Vec::new(),
            null_state: NullState::new(),
            result_type,
            input: PhantomData,
        }
    }

    fn add<A: SumInput<S>>(
        &mut self,
        values: &PrimitiveArray<A>,
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.sums.resize(total_num_groups, S::Native::default());
        let sums = &mut self.sums;
        let mut overflow = false;
        self.null_state.accumulate(
            group_indices,
            values,
            opt_filter,
            total_num_groups,
            |group, value| {
                let (sum, overflowed) = sums[group].overflowing_add(value.into());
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

    fn sum_array(
        &self,
        sums: ScalarBuffer<S::Native>,
        nulls: Option<NullBuffer>,
    ) -> ArrayRef {
        Arc::new(
            PrimitiveArray::<S>::new(sums, nulls)
                .with_data_type(self.result_type.clone()),
        )
    }
}

impl<T: SumInput<S>, S: SumType> GroupsAccumulator for CheckedGroupSums<T, S> {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.add(
            values[0].as_primitive::<T>(),
            group_indices,
            opt_filter,
            total_num_groups,
        )
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let sums = emit_to.take_needed(&mut self.sums);
        let nulls = self.null_state.build(emit_to);
        Ok(self.sum_array(sums.into(), nulls))
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        self.evaluate(emit_to).map(|sums| vec![sums])
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.add(
            values[0].as_primitive::<S>(),
            group_indices,
            None,
            total_num_groups,
        )
    }

    /// Each input row becomes the state of a one-row sum, NULL where the
    /// value is NULL or filtered out.
    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let values = values[0].as_primitive::<T>();
        let nulls = state_nulls(values.nulls(), opt_filter);
        Ok(vec![self.sum_array(T::state_values(values), nulls)])
    }

    fn size(&self) -> usize {
        self.sums.capacity() * size_of::<S::Native>() + self.null_state.size()
    }
}
