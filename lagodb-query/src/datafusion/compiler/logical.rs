//! Shared relational lowering for planning admission and physical execution.
//!
//! Only leaf bindings differ: planning uses schemas and typed runtime values;
//! execution uses bound providers, evaluated values and PostgreSQL UDF state.

use std::sync::Arc;

use datafusion::common::{Column, DataFusionError};
use datafusion::functions::string::expr_fn::rtrim;
use datafusion::logical_expr::utils::split_conjunction_owned;
use datafusion::logical_expr::{
    Expr, JoinType as DataFusionJoinType, LogicalPlan, LogicalPlanBuilder, lit,
};
use lagodb_core::expr::{RuntimeValue, RuntimeValueLayout};

use crate::datafusion::parallel::CteStore;
use crate::datafusion::postgres_eval::PgExprRuntime;
use crate::datafusion::scan_binding::ScanBindings;
use crate::plan::{
    ExecutionExpr, JoinType, QueryNode, SortComparison, SortDirection,
};

use super::DataFusionPlanError;
use super::cte::CompiledCtes;
use super::expression::DataFusionExpressionCompiler;
use super::null_sensitive::NullSensitiveAntiJoin;
use super::runtime_value::LimitWindow;
use super::scalar::CompiledScalars;

pub(in crate::datafusion) struct DataFusionLogicalPlanCompiler<'a> {
    scans: &'a ScanBindings,
    pub(super) expressions: DataFusionExpressionCompiler<'a>,
    values: Option<&'a [RuntimeValue]>,
    pub(super) ctes: CompiledCtes,
    pub(super) scalars: CompiledScalars,
}

impl<'a> DataFusionLogicalPlanCompiler<'a> {
    pub(super) fn new(
        scans: &'a ScanBindings,
        values: &'a [RuntimeValue],
        postgres: PgExprRuntime,
    ) -> Self {
        Self {
            scans,
            expressions: DataFusionExpressionCompiler::new(scans, values, postgres),
            values: Some(values),
            ctes: CompiledCtes::default(),
            scalars: CompiledScalars::default(),
        }
    }

    /// Compile each CTE definition and scalar subquery as a pre-stage of a
    /// parallel run: CTEs over `store` ([`CompiledCtes::staged`]), scalars
    /// through their slots ([`CompiledScalars::Staged`]).
    pub(super) fn staged(mut self, store: Arc<CteStore>) -> Self {
        self.ctes = CompiledCtes::staged(store);
        self.scalars = CompiledScalars::Staged(Vec::new());
        self
    }

    pub(in crate::datafusion) fn for_planning(
        scans: &'a ScanBindings,
        values: &'a RuntimeValueLayout,
    ) -> Self {
        Self {
            scans,
            expressions: DataFusionExpressionCompiler::for_planning(scans, values),
            values: None,
            ctes: CompiledCtes::default(),
            scalars: CompiledScalars::default(),
        }
    }

    pub(in crate::datafusion) fn compile(
        &self,
        node: &QueryNode,
    ) -> Result<LogicalPlan, DataFusionPlanError> {
        self.output(node)?.build().map_err(Into::into)
    }

    pub(super) fn node(
        &self,
        node: &QueryNode,
    ) -> Result<LogicalPlanBuilder, DataFusionPlanError> {
        let expressions = &self.expressions;
        match node {
            QueryNode::Scan(scan) => {
                let binding = self.scans.get(scan.scan()).ok_or(
                    DataFusionPlanError::MissingScan {
                        index: scan.scan().index(),
                    },
                )?;
                // A shared CTE's derived condition filters with the scan's
                // own, so the provider prunes by both.
                let mut predicate = None;
                for filter in scan.filters() {
                    let filter = expressions.compile(filter)?;
                    predicate = Some(match predicate {
                        Some(predicate) => Expr::and(predicate, filter),
                        None => filter,
                    });
                }
                binding.plan(predicate).map_err(Into::into)
            }
            QueryNode::Aggregate(aggregate) => {
                let input = self.node(aggregate.input())?;
                let groups = aggregate
                    .groups()
                    .iter()
                    .map(|group| {
                        Ok(expressions.compile(group.expression())?.alias(
                            DataFusionExpressionCompiler::output_name(group.output()),
                        ))
                    })
                    .collect::<Result<Vec<_>, DataFusionPlanError>>()?;
                let aggregates = aggregate
                    .aggregates()
                    .iter()
                    .map(|aggregate| {
                        Self::aggregate(aggregate, input.schema(), expressions)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                // Parents read only the node's own outputs, so DataFusion
                // adds no input column that the keys functionally determine
                // (its SQL planner's implicit GROUP BY expansion): that would
                // hash an extra key per row, and an input aggregate's output
                // would share an output name with this node's.
                let mut output = match aggregate.grouping_sets() {
                    Some(grouping_sets) => {
                        let (groups, aggregates) =
                            Self::group_by_sets(&groups, aggregates, grouping_sets);
                        input
                            .aggregate(groups, aggregates)?
                            .project(Self::aggregate_outputs(aggregate))?
                    }
                    None => input.aggregate(groups, aggregates)?,
                };
                // Adapt results after native partial/final aggregation and
                // before any parent HAVING or expression.
                for call in aggregate.aggregates() {
                    let name =
                        DataFusionExpressionCompiler::output_name(call.output());
                    let value = Expr::Column(Column::from_name(&name));
                    if let Some(adapted) = Self::aggregate_result_adapter(call, value)
                    {
                        let replacement = adapted.alias(&name);
                        let projection = output
                            .schema()
                            .columns()
                            .into_iter()
                            .map(|column| {
                                if column.name == name {
                                    replacement.clone()
                                } else {
                                    Expr::Column(column)
                                }
                            })
                            .collect::<Vec<_>>();
                        output = output.project(projection)?;
                    }
                }
                for call in aggregate.aggregates() {
                    Self::check_decimal_result(call, output.schema())?;
                }
                output
                    .alias(DataFusionExpressionCompiler::output_relation())
                    .map_err(Into::into)
            }
            QueryNode::Join(join) => {
                let left = self.node(join.left())?;
                let right = self.node(join.right())?.build()?;
                if let Some(mode) = join.null_sensitive_anti_mode() {
                    let [key] = join.keys() else {
                        return Err(DataFusionError::Plan(
                            "NULL-sensitive anti join requires exactly one key"
                                .to_owned(),
                        )
                        .into());
                    };
                    return Ok(LogicalPlanBuilder::from(
                        NullSensitiveAntiJoin::plan(
                            mode,
                            left.build()?,
                            right,
                            expressions.compile(&key.left().expression())?,
                            expressions.compile(&key.right().expression())?,
                        ),
                    ));
                }
                let mut on = Vec::with_capacity(
                    join.keys().len() + usize::from(join.on_filter().is_some()),
                );
                for key in join.keys() {
                    on.push(
                        expressions
                            .compile(&key.left().expression())?
                            .eq(expressions.compile(&key.right().expression())?),
                    );
                }
                if let Some(filter) = join.on_filter() {
                    // DataFusion makes any equality between the two sides a
                    // hash key, which it evaluates once per input row. As a
                    // truth test, a volatile condition stays a join filter,
                    // which runs on pairs of rows. The other conditions can
                    // still become keys.
                    let conditions =
                        split_conjunction_owned(expressions.compile(filter)?);
                    on.extend(conditions.into_iter().map(|condition| {
                        if condition.is_volatile() {
                            condition.is_true()
                        } else {
                            condition
                        }
                    }));
                }
                // A keyless inner join with no filter is a cross product.
                // DataFusion rejects a non-inner join with no condition.
                // EXISTS/NOT EXISTS are exactly keyless semi/anti joins;
                // a constant-true filter preserves their empty/non-empty
                // semantics and selects the nested-loop implementation.
                if on.is_empty()
                    && matches!(
                        join.join_type(),
                        JoinType::LeftSemi | JoinType::LeftAnti
                    )
                {
                    on.push(lit(true));
                }
                let mark_consumed =
                    join.mark_filter().is_some() || join.mark_output().is_some();
                let left_projection = mark_consumed.then(|| {
                    left.schema()
                        .columns()
                        .into_iter()
                        .map(Expr::Column)
                        .collect::<Vec<_>>()
                });
                // DataFusion lowers join_on through join_detailed with
                // NullEqualsNothing. That matches ordinary PostgreSQL
                // equality and filter-only semi/anti join semantics.
                let joined =
                    left.join_on(right, Self::join_type(join.join_type()), on)?;
                // DataFusion appends the synthetic mark field to the LeftMark
                // schema. Resolve that exact qualified field instead of
                // looking up the public name "mark", which can also be a
                // real left-table column.
                let mark = || {
                    Expr::Column(
                        joined
                            .schema()
                            .columns()
                            .last()
                            .cloned()
                            .expect("LeftMark always appends its mark column"),
                    )
                };
                if let Some(output) = join.mark_output() {
                    let mut projection = left_projection
                        .expect("mark output captured its left projection");
                    projection.push(mark().alias_qualified(
                        Some(DataFusionExpressionCompiler::output_relation()),
                        DataFusionExpressionCompiler::output_name(output),
                    ));
                    return joined.project(projection).map_err(Into::into);
                }
                if let Some(filter) = join.mark_filter() {
                    // An anti Mark is a NULL-sensitive anti join above, so
                    // this mark is the `x IN (subquery)` test itself.
                    let mark = mark();
                    let outer_null = expressions
                        .compile(&ExecutionExpr::Column(filter.null_test()))?
                        .is_null();
                    joined
                        .filter(mark.or(outer_null))?
                        .project(
                            left_projection
                                .expect("mark filter captured its left projection"),
                        )
                        .map_err(Into::into)
                } else {
                    Ok(joined)
                }
            }
            QueryNode::Filter(filter) => {
                let input = self.node(filter.input())?;
                let scalars = filter
                    .scalars()
                    .iter()
                    .map(|scalar| {
                        Ok((scalar.output(), self.scalar_reference(scalar)?))
                    })
                    .collect::<Result<Vec<_>, DataFusionPlanError>>()?;
                let predicate = expressions.with_scalars(scalars, |expressions| {
                    expressions.compile(filter.predicate())
                })?;
                input.filter(predicate).map_err(Into::into)
            }
            QueryNode::Project(project) => {
                // A derived relation's exit: ancestors read its outputs, as
                // they read an aggregate's.
                let input = self.node(project.input())?;
                let expressions = project
                    .expressions()
                    .iter()
                    .map(|expression| {
                        Ok(expressions.compile(expression.expression())?.alias(
                            DataFusionExpressionCompiler::output_name(
                                expression.output(),
                            ),
                        ))
                    })
                    .collect::<Result<Vec<_>, DataFusionPlanError>>()?;
                input
                    .project(expressions)?
                    .alias(DataFusionExpressionCompiler::output_relation())
                    .map_err(Into::into)
            }
            QueryNode::SetOperation(operation) => self.set_operation(operation),
            QueryNode::Window(window) => self.window(window),
            QueryNode::Cte(cte) => self.cte(cte),
            QueryNode::CteScan(scan) => self.cte_scan(scan),
            QueryNode::Sort(_) | QueryNode::Limit(_) => self.output(node),
        }
    }

    /// The fragment's output shaping: LIMIT and ORDER BY over the output
    /// projection, whose columns are read by position.
    fn output(
        &self,
        node: &QueryNode,
    ) -> Result<LogicalPlanBuilder, DataFusionPlanError> {
        let expressions = &self.expressions;
        match node {
            QueryNode::Project(project) => {
                let input = self.node(project.input())?;
                let expressions = project
                    .expressions()
                    .iter()
                    .enumerate()
                    .map(|(position, expression)| {
                        Ok(expressions
                            .compile(expression.expression())?
                            .alias(Self::result_name(position)))
                    })
                    .collect::<Result<Vec<_>, DataFusionPlanError>>()?;
                input.project(expressions).map_err(Into::into)
            }
            QueryNode::Sort(sort) => {
                let input = self.output(sort.input())?;
                let QueryNode::Project(project) = sort.input() else {
                    unreachable!("validated Sort input is the output Project")
                };
                let keys = sort
                    .keys()
                    .iter()
                    .map(|key| {
                        let position = project
                            .expressions()
                            .iter()
                            .position(|expression| {
                                expression.output() == key.output()
                            })
                            .expect("validated Sort key names one Project output");
                        let value = Expr::Column(Column::from_name(
                            Self::result_name(position),
                        ));
                        // The trimmed value is compared inside the sort and
                        // never leaves it: the output keeps its blanks.
                        let expression = match key.comparison() {
                            SortComparison::Value => value,
                            SortComparison::BlankTrimmed => rtrim(vec![value]),
                        };
                        expression.sort(
                            matches!(key.direction(), SortDirection::Ascending),
                            key.nulls_first(),
                        )
                    })
                    .collect::<Vec<_>>();
                input.sort(keys).map_err(Into::into)
            }
            QueryNode::Limit(limit) => {
                let input = self.output(limit.input())?;
                match self.values {
                    Some(values) => {
                        let window = LimitWindow::bind(limit, values)?;
                        input.limit(window.offset, window.count).map_err(Into::into)
                    }
                    None => {
                        let offset = limit
                            .offset()
                            .map(|id| expressions.compile(&ExecutionExpr::Value(id)))
                            .transpose()?;
                        let count = limit
                            .count()
                            .map(|id| expressions.compile(&ExecutionExpr::Value(id)))
                            .transpose()?;
                        input.limit_by_expr(offset, count).map_err(Into::into)
                    }
                }
            }
            _ => self.node(node),
        }
    }

    const fn join_type(join_type: JoinType) -> DataFusionJoinType {
        match join_type {
            JoinType::Inner => DataFusionJoinType::Inner,
            JoinType::Left => DataFusionJoinType::Left,
            JoinType::Right => DataFusionJoinType::Right,
            JoinType::Full => DataFusionJoinType::Full,
            JoinType::LeftSemi => DataFusionJoinType::LeftSemi,
            JoinType::LeftAnti => DataFusionJoinType::LeftAnti,
            JoinType::LeftMark => DataFusionJoinType::LeftMark,
        }
    }

    /// Physical result names belong to PostgreSQL slot positions, not semantic
    /// output identities. A SELECT list may legally project the same group or
    /// aggregate output more than once, while DataFusion requires projection
    /// field names to be unique.
    fn result_name(position: usize) -> String {
        format!("__lagodb_result_{position}")
    }
}
