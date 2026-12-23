//! Keeping only the best rows of each window partition below a rank limit.
//!
//! A window under `rk <= k` needs no more of a partition than the rows that
//! can pass, and DataFusion's `PartitionedTopKExec` keeps just those instead
//! of sorting every row. DataFusion's own rule (`WindowTopN`,
//! `enable_window_topn`) recognizes only its UInt64 ranking functions, not
//! LagoDB's Int64 ones (`pg_ranking`), and has no estimate to decide by, so
//! this rule places the same operator. The window and the filter stay above
//! it and compute the same ranks from the rows kept.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::{
    LexOrdering, OrderingRequirements, PhysicalExpr, PhysicalSortExpr,
    split_conjunction,
};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::partitioned_topk::{
    PartitionedTopKExec, WindowFnKind,
};
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};

use crate::datafusion::compiler::DataFusionExpressionCompiler;
use crate::plan::{QueryFragment, WindowFunction, WindowInputEstimate};

/// A filter's requirement that the input column at `column` be at most `rank`.
#[derive(Debug, Clone, Copy)]
struct RankLimit {
    column: usize,
    rank: usize,
}

impl RankLimit {
    /// The limits among the conjuncts of `predicate`. Ranks start at 1, so a
    /// lower limit, which no row passes, is left to the filter.
    fn of_predicate(predicate: &Arc<dyn PhysicalExpr>) -> Vec<Self> {
        split_conjunction(predicate)
            .into_iter()
            .filter_map(Self::of_conjunct)
            .collect()
    }

    fn of_conjunct(conjunct: &Arc<dyn PhysicalExpr>) -> Option<Self> {
        let comparison = conjunct.downcast_ref::<BinaryExpr>()?;
        let (left, right) = (comparison.left(), comparison.right());
        let (column, operator, literal) =
            if let Some(column) = left.downcast_ref::<Column>() {
                (column, *comparison.op(), right.downcast_ref::<Literal>()?)
            } else {
                (
                    right.downcast_ref::<Column>()?,
                    comparison.op().swap()?,
                    left.downcast_ref::<Literal>()?,
                )
            };
        // DataFusion compares a rank with a literal of its own type.
        let &ScalarValue::Int64(Some(value)) = literal.value() else {
            return None;
        };
        let rank = match operator {
            Operator::LtEq | Operator::Eq => value,
            Operator::Lt => value.checked_sub(1)?,
            _ => return None,
        };
        Some(Self {
            column: column.index(),
            rank: usize::try_from(rank).ok().filter(|&rank| rank > 0)?,
        })
    }
}

/// The input of a ranking function whose limit can drop rows, by PostgreSQL's
/// estimates.
#[derive(Debug)]
struct RankedInput {
    kind: WindowFnKind,
    rows: f64,
    estimate: WindowInputEstimate,
}

impl RankedInput {
    /// The alignment and the tuple header PostgreSQL adds to a row's width
    /// when it asks whether rows fit in memory (`subplan_is_hashable`).
    const ALIGNMENT: u32 = 8;
    const ROW_HEADER_BYTES: u32 = 24;

    /// The rows ranked up to `rank`: that many of each partition, with the
    /// peers of the last one.
    fn kept_rows(&self, rank: usize) -> f64 {
        let partitions = self.estimate.partitions().max(1.0);
        let per_partition = rank as f64 + self.estimate.peers() - 1.0;
        partitions * per_partition.min(self.rows / partitions)
    }

    fn row_bytes(&self) -> f64 {
        let width = self
            .estimate
            .width()
            .unsigned_abs()
            .next_multiple_of(Self::ALIGNMENT);
        f64::from(width + Self::ROW_HEADER_BYTES)
    }
}

/// Places `PartitionedTopKExec` below each window whose rank a filter limits.
///
/// The operator cannot spill where the sort it replaces can, so it is used
/// only when the rows it is estimated to keep fit in `work_mem`. More rows
/// than estimated are kept beyond that, as for a TopK. It must also drop at
/// least half of the input, PostgreSQL's bound for a bounded heapsort
/// (`tuplesort.c`): each input row costs it a hash lookup and a comparison.
///
/// It runs before EnsureRequirements, which then finds the window's input
/// ordered and partitioned by the operator.
///
/// A limit on DENSE_RANK never places it: DataFusion's operator then holds
/// every input batch with a row it keeps, sums over all partitions after each
/// batch and gives its reservation back before the output is read.
#[derive(Debug)]
pub(in crate::datafusion) struct WindowTopNRule {
    /// The fragment's ranking functions by their physical output names, with
    /// their input when a limit on them can drop rows.
    rankings: HashMap<String, Option<RankedInput>>,
    work_mem_bytes: usize,
}

impl WindowTopNRule {
    /// The rule for `fragment`, or `None` when it limits no rank.
    pub(in crate::datafusion) fn for_fragment(
        fragment: &QueryFragment,
        work_mem_bytes: usize,
    ) -> Option<Self> {
        let mut rankings = HashMap::new();
        for window in fragment.windows() {
            for call in window.calls() {
                let kind = match call.function() {
                    WindowFunction::RowNumber => Some(WindowFnKind::RowNumber),
                    WindowFunction::Rank => Some(WindowFnKind::Rank),
                    WindowFunction::DenseRank => None,
                    WindowFunction::Aggregate(_) => continue,
                };
                let input =
                    kind.zip(call.input_estimate()).map(|(kind, estimate)| {
                        RankedInput {
                            kind,
                            rows: window.estimated_rows(),
                            estimate,
                        }
                    });
                rankings.insert(
                    DataFusionExpressionCompiler::output_name(call.output()),
                    input,
                );
            }
        }
        rankings.values().any(Option::is_some).then_some(Self {
            rankings,
            work_mem_bytes,
        })
    }

    /// `plan`, the input of a filter with `limits`, over fewer rows. Between
    /// the two only column projections are passed: an expression in between
    /// would run for fewer rows than PostgreSQL runs it for.
    fn limit_window(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        limits: &[RankLimit],
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            let columns = projection
                .expr()
                .iter()
                .map(|output| output.expr.downcast_ref::<Column>().map(Column::index))
                .collect::<Option<Vec<_>>>();
            let Some(columns) = columns else {
                return Ok(None);
            };
            let limits = limits
                .iter()
                .map(|limit| RankLimit {
                    column: columns[limit.column],
                    ..*limit
                })
                .collect::<Vec<_>>();
            return self
                .limit_window(projection.input(), &limits)?
                .map(|input| {
                    replace_children_if_necessary(Arc::clone(plan), vec![input])
                })
                .transpose();
        }
        let Some(window) = plan.downcast_ref::<BoundedWindowAggExec>() else {
            return Ok(None);
        };
        self.best_rows(window, limits)?
            .map(|input| {
                replace_children_if_necessary(Arc::clone(plan), vec![Arc::new(input)])
            })
            .transpose()
    }

    /// The rows of `window`'s input that can pass one of `limits`, or `None`
    /// when the window needs all rows or keeping fewer does not pay.
    fn best_rows(
        &self,
        window: &BoundedWindowAggExec,
        limits: &[RankLimit],
    ) -> Result<Option<PartitionedTopKExec>> {
        let functions = window.window_expr();
        // A ranking function reads no row after the current one; an aggregate
        // may. A function computed twice has a name of DataFusion's.
        let Some(rankings) = functions
            .iter()
            .map(|function| self.rankings.get(function.name()))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        // One window node computes the functions of one key list.
        let Some(first) = functions.first() else {
            return Ok(None);
        };
        let Some(partition_by) = LexOrdering::new(
            first
                .partition_by()
                .iter()
                .map(|key| PhysicalSortExpr::new_default(Arc::clone(key))),
        ) else {
            return Ok(None);
        };
        // The keys without duplicates. Without a key of its own ORDER BY makes
        // every row a peer, which the operator does not accept.
        let partition_keys = partition_by.len();
        let Some(ordering) = LexOrdering::new(
            partition_by
                .into_iter()
                .chain(first.order_by().iter().cloned()),
        )
        .filter(|ordering| ordering.len() > partition_keys) else {
            return Ok(None);
        };
        if Self::is_sorted_by_window(window) {
            return Ok(None);
        }
        let input_columns = window.input().schema().fields().len();
        let best = limits
            .iter()
            .filter_map(|limit| {
                let column = limit.column.checked_sub(input_columns)?;
                let input = rankings.get(column).copied()?.as_ref()?;
                let rows = self.admitted_rows(input, limit.rank)?;
                Some((rows, input.kind, limit.rank))
            })
            .min_by(|(left, ..), (right, ..)| left.total_cmp(right));
        best.map(|(_, kind, rank)| {
            PartitionedTopKExec::try_new(
                Arc::clone(window.input()),
                ordering,
                partition_keys,
                rank,
                kind,
            )
        })
        .transpose()
    }

    /// The rows estimated to be kept for ranks up to `rank`, when keeping them
    /// instead of sorting is admitted.
    fn admitted_rows(&self, input: &RankedInput, rank: usize) -> Option<f64> {
        let rows = input.kept_rows(rank);
        (rows * 2.0 <= input.rows
            && rows * input.row_bytes() <= self.work_mem_bytes as f64)
            .then_some(rows)
    }

    /// Whether `window` reads a window whose sort also serves it: DataFusion
    /// puts the one with more keys of two such windows below. No other operator
    /// below a window is ordered yet.
    fn is_sorted_by_window(window: &BoundedWindowAggExec) -> bool {
        let input = window.input();
        if !(input.is::<BoundedWindowAggExec>() || input.is::<WindowAggExec>()) {
            return false;
        }
        let required = |plan: &dyn ExecutionPlan| {
            let ordering = plan.required_input_ordering().into_iter().next()?;
            ordering.map(OrderingRequirements::into_single)
        };
        let (Some(provided), Some(needed)) =
            (required(input.as_ref()), required(window))
        else {
            return false;
        };
        provided.len() >= needed.len()
            && provided
                .iter()
                .zip(needed.iter())
                .all(|(provided, needed)| provided.compatible(needed))
    }
}

impl PhysicalOptimizerRule for WindowTopNRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_down(|node| {
            let Some(filter) = node.downcast_ref::<FilterExec>() else {
                return Ok(Transformed::no(node));
            };
            let limits = RankLimit::of_predicate(filter.predicate());
            if limits.is_empty() {
                return Ok(Transformed::no(node));
            }
            match self.limit_window(filter.input(), &limits)? {
                Some(input) => replace_children_if_necessary(node, vec![input])
                    .map(Transformed::yes),
                None => Ok(Transformed::no(node)),
            }
        })
        .data()
    }

    fn name(&self) -> &str {
        "WindowTopNRule"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
