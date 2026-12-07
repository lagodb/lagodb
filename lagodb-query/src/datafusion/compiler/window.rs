//! Window nodes as DataFusion window plans.

use datafusion::common::{Column, DataFusionError, ScalarValue};
use datafusion::logical_expr::expr::{AggregateFunction, Sort, WindowFunction};
use datafusion::logical_expr::{
    Expr, LogicalPlanBuilder, WindowFrame, WindowFrameBound, WindowFrameUnits,
    WindowFunctionDefinition,
};

use super::DataFusionPlanError;
use super::expression::DataFusionExpressionCompiler;
use super::logical::DataFusionLogicalPlanCompiler;
use crate::datafusion::pg_ranking;
use crate::plan::{
    SortDirection, WindowCall, WindowFrame as PlanWindowFrame,
    WindowFunction as PlanWindowFunction, WindowNode,
};

impl DataFusionLogicalPlanCompiler<'_> {
    /// The input's columns, then each call's output under the output
    /// relation. DataFusion sorts once per distinct key list and nests the
    /// windows (`LogicalPlanBuilder::window_plan`).
    pub(super) fn window(
        &self,
        window: &WindowNode,
    ) -> Result<LogicalPlanBuilder, DataFusionPlanError> {
        let input = self.node(window.input())?;
        let passthrough = input
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        let calls = window
            .calls()
            .iter()
            .map(|call| self.window_call(call))
            .collect::<Result<Vec<_>, _>>()?;
        let output = LogicalPlanBuilder::window_plan(input.build()?, calls)?;
        for call in window.calls() {
            if let PlanWindowFunction::Aggregate(aggregate) = call.function() {
                Self::check_decimal_result(aggregate, output.schema())?;
            }
        }
        let mut projection = passthrough;
        projection.extend(window.calls().iter().map(|call| {
            let name = DataFusionExpressionCompiler::output_name(call.output());
            Expr::Column(Column::from_name(&name)).alias_qualified(
                Some(DataFusionExpressionCompiler::output_relation()),
                name,
            )
        }));
        LogicalPlanBuilder::from(output)
            .project(projection)
            .map_err(Into::into)
    }

    fn window_call(&self, call: &WindowCall) -> Result<Expr, DataFusionPlanError> {
        let expressions = &self.expressions;
        let (function, args) = match call.function() {
            // PostgreSQL's int8 counts (`pg_ranking`).
            PlanWindowFunction::RowNumber => (
                WindowFunctionDefinition::WindowUDF(pg_ranking::row_number()),
                Vec::new(),
            ),
            PlanWindowFunction::Rank => (
                WindowFunctionDefinition::WindowUDF(pg_ranking::rank()),
                Vec::new(),
            ),
            PlanWindowFunction::DenseRank => (
                WindowFunctionDefinition::WindowUDF(pg_ranking::dense_rank()),
                Vec::new(),
            ),
            PlanWindowFunction::Aggregate(aggregate) => {
                let Expr::AggregateFunction(AggregateFunction { func, params }) =
                    Self::aggregate_function(aggregate, expressions)?
                else {
                    return Err(DataFusionError::Plan(
                        "window aggregate lowering produced a non-aggregate"
                            .to_owned(),
                    )
                    .into());
                };
                (WindowFunctionDefinition::AggregateUDF(func), params.args)
            }
        };
        let mut window = WindowFunction::new(function, args);
        window.params.partition_by = call
            .partition_by()
            .iter()
            .map(|key| expressions.compile(key))
            .collect::<Result<_, _>>()?;
        window.params.order_by = call
            .order_by()
            .iter()
            .map(|order| {
                Ok(Sort::new(
                    expressions.compile(order.expression())?,
                    matches!(order.direction(), SortDirection::Ascending),
                    order.nulls_first(),
                ))
            })
            .collect::<Result<_, DataFusionPlanError>>()?;
        window.params.window_frame = Self::window_frame(call);
        Ok(Expr::from(window)
            .alias(DataFusionExpressionCompiler::output_name(call.output())))
    }

    /// Every admitted frame starts at the partition's first row, so
    /// DataFusion grows one accumulator without retracting rows.
    fn window_frame(call: &WindowCall) -> WindowFrame {
        let unbounded = || ScalarValue::UInt64(None);
        match call.frame() {
            // Without ORDER BY every row is a peer: the whole partition.
            PlanWindowFrame::ThroughPeers if call.order_by().is_empty() => {
                WindowFrame::new(None)
            }
            PlanWindowFrame::ThroughPeers => WindowFrame::new(Some(false)),
            PlanWindowFrame::ThroughRow => WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::Preceding(unbounded()),
                WindowFrameBound::CurrentRow,
            ),
            PlanWindowFrame::Partition => WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::Preceding(unbounded()),
                WindowFrameBound::Following(unbounded()),
            ),
        }
    }
}
