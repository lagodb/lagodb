//! Shared aggregate expression lowering for admission and execution.

use std::sync::Arc;

use arrow_schema::DataType;
use datafusion::common::{Column, DFSchema, DataFusionError};
use datafusion::functions_aggregate::expr_fn::{
    array_agg, avg, bool_and, bool_or, count, max, min, stddev, stddev_pop, sum,
    var_pop, var_sample,
};
use datafusion::functions_aggregate::grouping::grouping_udaf;
use datafusion::logical_expr::expr::{AggregateFunction, GroupingSet, Sort};
use datafusion::logical_expr::expr_fn::cast;
use datafusion::logical_expr::{Expr, ScalarUDF, lit};
use pgrx::pg_sys;

use crate::datafusion::{
    decimal_average, decimal_sum, postgres_string_agg, real_sum,
};
use crate::plan::{
    AggCall, AggregateKind, AggregateNode, ExecutionExpr, FixedDecimalType,
    GroupingSets, SortDirection,
};

use super::DataFusionPlanError;
use super::expression::DataFusionExpressionCompiler;
use super::logical::DataFusionLogicalPlanCompiler;

impl DataFusionLogicalPlanCompiler<'_> {
    /// The keys `groups` grouped by `grouping_sets`, with `aggregates` and a
    /// DataFusion `grouping` call per `GROUPING` call over the same key
    /// expressions. DataFusion's `ResolveGroupingFunction` analyzer computes
    /// each from `__grouping_id`, whose bit for a key is set when the row's
    /// set lacks it, the last argument lowest, as PostgreSQL's GROUPING.
    pub(super) fn group_by_sets(
        groups: &[Expr],
        mut aggregates: Vec<Expr>,
        grouping_sets: &GroupingSets,
    ) -> (Vec<Expr>, Vec<Expr>) {
        let keys = |indexes: &[u16]| {
            indexes
                .iter()
                .map(|index| groups[usize::from(*index)].clone())
                .collect::<Vec<_>>()
        };
        for call in grouping_sets.calls() {
            aggregates.push(
                grouping_udaf()
                    .call(keys(call.groups()))
                    .alias(DataFusionExpressionCompiler::output_name(call.output())),
            );
        }
        let sets = grouping_sets.sets().iter().map(|set| keys(set)).collect();
        (
            vec![Expr::GroupingSet(GroupingSet::GroupingSets(sets))],
            aggregates,
        )
    }

    /// The columns of `aggregate`'s outputs: a grouping-set aggregate also
    /// emits DataFusion's internal `__grouping_id`, which no parent reads.
    pub(super) fn aggregate_outputs(aggregate: &AggregateNode) -> Vec<Expr> {
        aggregate
            .outputs()
            .map(|output| {
                Expr::Column(Column::from_name(
                    DataFusionExpressionCompiler::output_name(output),
                ))
            })
            .collect()
    }

    /// Adapt a native aggregate result before parent expressions consume it.
    /// Planning applies the same UDF to infer the adapted type; execution calls
    /// it after aggregation, without changing partial or final aggregate state.
    pub(in crate::datafusion) fn aggregate_result_adapter(
        aggregate: &AggCall,
    ) -> Option<Arc<ScalarUDF>> {
        (aggregate.kind() == AggregateKind::Sum
            && aggregate.result_type().type_oid == pg_sys::FLOAT4OID)
            .then(real_sum::result)
    }

    pub(in crate::datafusion) fn aggregate(
        aggregate: &AggCall,
        expressions: &DataFusionExpressionCompiler<'_>,
    ) -> Result<Expr, DataFusionPlanError> {
        let expression = Self::aggregate_function(aggregate, expressions)?;
        let expression =
            Self::apply_aggregate_modifiers(expression, aggregate, expressions)?;
        Ok(expression.alias(DataFusionExpressionCompiler::output_name(
            aggregate.output(),
        )))
    }

    /// The aggregate function over its argument, without DISTINCT, FILTER or
    /// ORDER BY.
    pub(super) fn aggregate_function(
        aggregate: &AggCall,
        expressions: &DataFusionExpressionCompiler<'_>,
    ) -> Result<Expr, DataFusionPlanError> {
        let argument = aggregate
            .argument()
            .map(|argument| expressions.compile(argument))
            .transpose()?;
        let expression = match (aggregate.kind(), argument) {
            (AggregateKind::Count, None) => count(lit(1_i64)),
            (AggregateKind::Count, Some(argument)) => count(argument),
            // Float MIN/MAX delegates to DataFusion. Its grouped accumulator
            // replaces the state whenever `partial_cmp` is None (min_max.rs),
            // so any comparison involving NaN keeps the later value; PostgreSQL
            // treats NaN as greater than every non-NaN value. The result depends
            // on input order, an accepted engine difference recorded in
            // docs/query-offload-semantics.md.
            (AggregateKind::Min, Some(argument)) => min(argument),
            (AggregateKind::Max, Some(argument)) => max(argument),
            // Keep integer-input SUM/AVG on DataFusion's native AggregateExec
            // path. Native Int64 SUM wraps, so SUM(int8) accumulates in
            // checked i128 like PostgreSQL's int128 state; its DISTINCT state
            // holds at most 2^64 distinct int8 values, whose native Decimal128
            // sum cannot wrap. SUM(int2/int4) wraps in Int64 like PostgreSQL's
            // unchecked int4_sum. Integer AVG returns Float64, an accepted
            // difference recorded in docs/query-offload-semantics.md.
            (AggregateKind::Sum, Some(argument)) => {
                match aggregate.int8_sum_decimal() {
                    Some(decimal) if aggregate.uses_distinct_state() => sum(cast(
                        argument,
                        DataType::Decimal128(decimal.precision(), decimal.scale()),
                    )),
                    Some(_) => decimal_sum::sum(argument),
                    None => sum(argument),
                }
            }
            (AggregateKind::Average, Some(argument)) => avg(argument),
            // NUMERIC SUM and AVG stay native while their wrapping
            // accumulator holds every sum (FixedDecimalType::sum, ::average),
            // and otherwise accumulate in their width's checked integer.
            (AggregateKind::NumericSum, Some(argument)) => {
                match Self::decimal_argument(aggregate)?.native_sum_input() {
                    Some(input) => sum(cast(argument, input)),
                    None => decimal_sum::sum(argument),
                }
            }
            (AggregateKind::NumericAverage, Some(argument)) => {
                match Self::decimal_argument(aggregate)?.native_average_input() {
                    Some(input) => avg(cast(argument, input)),
                    None => decimal_average::average(argument),
                }
            }
            // Native variance/stddev coerces integer input to Float64 before
            // accumulation, then the output codec constructs the declared PG
            // NUMERIC result. Values beyond exact Float64 integer precision do
            // not retain PostgreSQL's arbitrary-precision transition semantics.
            (AggregateKind::VarianceSample, Some(argument)) => var_sample(argument),
            (AggregateKind::VariancePopulation, Some(argument)) => var_pop(argument),
            (AggregateKind::StddevSample, Some(argument)) => stddev(argument),
            (AggregateKind::StddevPopulation, Some(argument)) => stddev_pop(argument),
            (AggregateKind::BoolAnd, Some(argument)) => bool_and(argument),
            (AggregateKind::BoolOr, Some(argument)) => bool_or(argument),
            (AggregateKind::ArrayAgg, Some(argument)) => array_agg(argument),
            (AggregateKind::StringAgg, Some(argument)) => {
                let delimiter = aggregate
                    .arguments()
                    .delimiter()
                    .expect("validated STRING_AGG has a delimiter")
                    .to_str()
                    .map_err(|_| DataFusionPlanError::InvalidStringAggDelimiter)?;
                postgres_string_agg::string_agg(argument, lit(delimiter.to_owned()))
            }
            _ => {
                return Err(DataFusionError::Plan(
                    "invalid aggregate semantics".to_owned(),
                )
                .into());
            }
        };
        Ok(expression)
    }

    /// A decimal aggregate result must have the fixed type planning gave it
    /// ([`AggCall::execution_result_type`]), from which every parent
    /// expression is typed. That type is DataFusion's own result type, whose
    /// rules DataFusion may change; a divergence then declines at admission,
    /// which compiles the same plan, instead of failing execution.
    pub(super) fn check_decimal_result(
        aggregate: &AggCall,
        schema: &DFSchema,
    ) -> Result<(), DataFusionPlanError> {
        let Some(planned) =
            FixedDecimalType::for_type(aggregate.execution_result_type())
        else {
            return Ok(());
        };
        let name = DataFusionExpressionCompiler::output_name(aggregate.output());
        let found = schema.field_with_unqualified_name(&name)?.data_type();
        let planned = planned.data_type();
        if *found != planned {
            return Err(DataFusionPlanError::AggregateTypeMismatch {
                output: aggregate.output().index(),
                planned,
                found: found.clone(),
            });
        }
        Ok(())
    }

    /// The fixed decimal type of a NUMERIC aggregate's argument.
    fn decimal_argument(
        aggregate: &AggCall,
    ) -> Result<FixedDecimalType, DataFusionPlanError> {
        aggregate
            .argument()
            .and_then(ExecutionExpr::decimal_type)
            .ok_or(DataFusionPlanError::UntypedDecimalOperand)
    }

    fn apply_aggregate_modifiers(
        expression: Expr,
        aggregate: &AggCall,
        expressions: &DataFusionExpressionCompiler<'_>,
    ) -> Result<Expr, DataFusionPlanError> {
        let Expr::AggregateFunction(AggregateFunction { mut params, func }) =
            expression
        else {
            return Err(DataFusionError::Plan(
                "aggregate lowering produced a non-aggregate expression".to_owned(),
            )
            .into());
        };
        // The first aggregate-DISTINCT capability intentionally uses
        // DataFusion's native state semantics. In DataFusion, floating-point
        // DISTINCT keys use their bit representation: -0/+0 and distinct NaN
        // payloads remain separate even though PostgreSQL considers each pair
        // equal. DataFusion's own `=`, join keys and GROUP BY fold -0 into +0,
        // so this is an upstream-owned defect, not engine-wide behavior, and
        // is not worked around here. Upstream tracks `count(DISTINCT)` as an
        // open step of https://github.com/apache/datafusion/issues/26138 (no
        // fix yet); NaN payload equality is
        // https://github.com/apache/datafusion/issues/26091.
        // AVG/variance coerce integer inputs to Float64 before
        // DISTINCT evaluation, so distinct int8 values outside Float64's exact
        // integer domain (above 2^53 in magnitude) can collapse to one key.
        // Collated text uses Arrow byte equality, and growing distinct state is
        // reserved after accumulator update.
        // These limitations are recorded at the capability boundary and do
        // not add per-datum normalization or reservation checks to the hot
        // path.
        params.distinct = aggregate.uses_distinct_state();
        params.filter = aggregate
            .filter()
            .map(|filter| expressions.compile(filter))
            .transpose()?
            .map(Box::new);
        params.order_by = aggregate
            .order_by()
            .iter()
            .map(|order| {
                Ok(Sort::new(
                    expressions.compile(order.expression())?,
                    matches!(order.direction(), SortDirection::Ascending),
                    order.nulls_first(),
                ))
            })
            .collect::<Result<Vec<_>, DataFusionPlanError>>()?;
        Ok(Expr::AggregateFunction(AggregateFunction { func, params }))
    }
}
