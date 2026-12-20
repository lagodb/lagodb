//! AVG over the partial sums and counts of a finer grouping.
//!
//! A grouping-set aggregate first computing its finest groups
//! ([`AggCall::decompose`](crate::plan::AggCall::decompose)) splits an AVG
//! over integers or `float8` into a partial `float8` SUM and a partial COUNT
//! of the non-NULL arguments. This aggregate reads both, as `Float64` and
//! `Int64`, and returns the sum of the sums over the sum of the counts in
//! `Float64`, the type native AVG over those inputs returns, or NULL for a
//! group whose counts sum to 0, as AVG over no value. A partial sum is NULL
//! exactly where its count is 0, so a NULL row adds nothing.

use std::mem::size_of;
use std::sync::{Arc, LazyLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{ArrayRef, BooleanArray, Float64Array, Int64Array};
use arrow_schema::{DataType, Field, FieldRef};
use datafusion::arrow::compute::sum;
use datafusion::common::{Result, ScalarValue, internal_err, plan_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::{AggregateOrderSensitivity, format_state_name};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, Expr, GroupsAccumulator,
    ReversedUDAF, Signature, Volatility,
};
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::accumulate::accumulate;
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::nulls::{
    filtered_null_mask, set_nulls,
};

pub(super) const NAME: &str = "lagodb_average_combine";

static AVERAGE_COMBINE: LazyLock<Arc<AggregateUDF>> = LazyLock::new(|| {
    Arc::new(AggregateUDF::from(AverageCombine {
        signature: Signature::exact(
            vec![DataType::Float64, DataType::Int64],
            Volatility::Immutable,
        ),
    }))
});

/// The AVG of the partial sums `sum`, a `Float64`, and the partial counts
/// `count`, an `Int64`.
pub(super) fn average(sum: Expr, count: Expr) -> Expr {
    AVERAGE_COMBINE.call(vec![sum, count])
}

pub(super) fn udaf() -> Arc<AggregateUDF> {
    Arc::clone(&AVERAGE_COMBINE)
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct AverageCombine {
    signature: Signature,
}

impl AggregateUDFImpl for AverageCombine {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [DataType::Float64, DataType::Int64] => Ok(DataType::Float64),
            _ => plan_err!("{NAME} requires a Float64 sum and an Int64 count"),
        }
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(CombinedAverage { sum: 0.0, count: 0 }))
    }

    /// A state row [`CombinedGroupAverages::convert_to_state`] masks is NULL
    /// in both fields, as DataFusion's own AVG states are nullable.
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Field::new(format_state_name(args.name, "sum"), DataType::Float64, true)
                .into(),
            Field::new(format_state_name(args.name, "count"), DataType::Int64, true)
                .into(),
        ])
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !args.is_distinct
    }

    fn create_groups_accumulator(
        &self,
        _args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(CombinedGroupAverages {
            sums: Vec::new(),
            counts: Vec::new(),
        }))
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    /// The accumulators do not retract rows, which a reversed window frame
    /// would need.
    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::NotSupported
    }
}

/// The partial sums and counts of `values`, the aggregate's two inputs or
/// its two state columns.
fn inputs(values: &[ArrayRef]) -> Result<(&Float64Array, &Int64Array)> {
    let [sums, counts] = values else {
        return internal_err!("{NAME} reads a sum and a count");
    };
    Ok((
        sums.as_primitive::<Float64Type>(),
        counts.as_primitive::<Int64Type>(),
    ))
}

/// The average of `sum` over `count` values, NULL over none.
fn average_of(sum: f64, count: i64) -> Option<f64> {
    // Fewer than 2^53 values convert to f64 exactly.
    (count != 0).then(|| sum / count as f64)
}

#[derive(Debug)]
struct CombinedAverage {
    sum: f64,
    count: i64,
}

impl Accumulator for CombinedAverage {
    /// Each column summed by Arrow's `sum` kernel, as DataFusion's own
    /// `AvgAccumulator` sums its input. A partial sum is NULL only where its
    /// count is 0, so the two columns sum separately; `sum` skips NULLs and
    /// returns `None` over none.
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (sums, counts) = inputs(values)?;
        self.sum += sum(sums).unwrap_or_default();
        self.count += sum(counts).unwrap_or_default();
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Float64(Some(self.sum)),
            ScalarValue::Int64(Some(self.count)),
        ])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Float64(average_of(self.sum, self.count)))
    }

    fn size(&self) -> usize {
        size_of::<Self>()
    }
}

/// Per-group sums and counts.
struct CombinedGroupAverages {
    sums: Vec<f64>,
    counts: Vec<i64>,
}

impl CombinedGroupAverages {
    /// Add each row of `values` that `opt_filter` keeps to its group. A
    /// partial sum is NULL only where its count is 0 or the row is a masked
    /// state ([`GroupsAccumulator::convert_to_state`]), whose count is NULL
    /// too, so the two columns accumulate separately, skipping NULLs, as
    /// DataFusion's own AVG merges its partial counts and sums
    /// (`AvgGroupsAccumulator::merge_batch`).
    fn add(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        let (sums, counts) = inputs(values)?;
        self.sums.resize(total_num_groups, 0.0);
        self.counts.resize(total_num_groups, 0);
        accumulate(group_indices, sums, opt_filter, |group, sum| {
            self.sums[group] += sum;
        });
        accumulate(group_indices, counts, opt_filter, |group, count| {
            self.counts[group] += count;
        });
        Ok(())
    }
}

impl GroupsAccumulator for CombinedGroupAverages {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.add(values, group_indices, opt_filter, total_num_groups)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let sums = emit_to.take_needed(&mut self.sums);
        let counts = emit_to.take_needed(&mut self.counts);
        let averages = sums
            .into_iter()
            .zip(counts)
            .map(|(sum, count)| average_of(sum, count))
            .collect::<Float64Array>();
        Ok(Arc::new(averages))
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let sums = emit_to.take_needed(&mut self.sums);
        let counts = emit_to.take_needed(&mut self.counts);
        Ok(vec![
            Arc::new(Float64Array::from(sums)),
            Arc::new(Int64Array::from(counts)),
        ])
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.add(values, group_indices, None, total_num_groups)
    }

    /// Each input row becomes its own state, reusing the input buffers, as
    /// DataFusion's `AvgGroupsAccumulator::convert_to_state` does: a row
    /// with a NULL partial sum, whose count is 0, or one `opt_filter` drops
    /// is NULL in both columns, which [`Self::add`] skips.
    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let (sums, counts) = inputs(values)?;
        let nulls = filtered_null_mask(opt_filter, sums);
        Ok(vec![
            Arc::new(set_nulls(sums.clone(), nulls.clone())),
            Arc::new(set_nulls(counts.clone(), nulls)),
        ])
    }

    fn supports_convert_to_state(&self) -> bool {
        true
    }

    fn size(&self) -> usize {
        self.sums.capacity() * size_of::<f64>()
            + self.counts.capacity() * size_of::<i64>()
    }
}
