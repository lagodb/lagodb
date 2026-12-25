//! The optimizer rules of one fragment's DataFusion planning session: which
//! default rules run, and where LagoDB's rules join them.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::session_state::{SessionState, SessionStateBuilder};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::combine_partial_final_agg::CombinePartialFinalAggregate;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};

use super::join_planning::{DynamicFilterPlacementRule, JoinSessionRules};
use super::memory::QueryExecutionLimits;
use super::physical_plan::{
    EagerAggregateRule, GroupingCascadeRule, PlainStringSortRule, RunningWindowRule,
    SerialCteRule, WindowTopNRule,
};
use super::table_scan::PublishedBuildKeys;
use crate::plan::QueryFragment;

/// Query-specific session rules shared by serial and parallel planning.
pub(in crate::datafusion) struct QuerySessionRules<'a> {
    fragment: &'a QueryFragment,
    limits: QueryExecutionLimits,
}

impl<'a> QuerySessionRules<'a> {
    pub(in crate::datafusion) const fn new(
        fragment: &'a QueryFragment,
        limits: QueryExecutionLimits,
    ) -> Self {
        Self { fragment, limits }
    }

    /// The physical planner of every LagoDB session. A session installs it
    /// before the distributed planner, which wraps the planner it finds.
    pub(in crate::datafusion) fn query_planner() -> Arc<dyn QueryPlanner + Send + Sync>
    {
        JoinSessionRules::query_planner()
    }

    pub(in crate::datafusion) fn apply(
        self,
        mut state: SessionState,
    ) -> SessionState {
        // The plan's hash joins and scans meet in this session's store.
        state
            .config_mut()
            .set_extension(Arc::new(PublishedBuildKeys::default()));
        // A dynamic filter drops rows below the operator that produces it,
        // before the expressions between them run: a TopK, join or ungrouped
        // MIN/MAX filter reaches the scan through a FilterExec, a join's
        // probe side or an aggregate's FILTER. PostgreSQL evaluates a volatile
        // function there once per row it reaches, so with a filter the engine
        // calls it fewer times (`nextval` advances less, and a later FILTER
        // decision shifts). The producers decide whether to publish a filter
        // while the plan is optimized, so turning them off here covers serial
        // and parallel runs.
        let has_volatile = self.fragment.has_volatile_expression();
        if has_volatile {
            let optimizer = &mut state.config_mut().options_mut().optimizer;
            optimizer.enable_topk_dynamic_filter_pushdown = false;
            optimizer.enable_join_dynamic_filter_pushdown = false;
            optimizer.enable_aggregate_dynamic_filter_pushdown = false;
        }
        let joins = JoinSessionRules::for_fragment(self.fragment, self.limits);
        let has_join = joins.is_some();
        let has_having = self.fragment.has_having_filter();
        // `eliminate_cross_join` flattens every chain of inner joins, keyed or
        // not, and rebuilds it left-deep from its first leaf without
        // statistics. A fragment's joins already carry PostgreSQL's cost-based
        // join order, and the cost model prices the build and probe roles of
        // that tree (`plan::costing::join`). The rule's own purpose, turning a
        // comma-join cross product into joins, never arises: inner join keys
        // are planned as join conditions, which `extract_equijoin_predicate`
        // turns into equijoin keys before this rule runs, and a keyless inner
        // join is a cross product PostgreSQL chose with no clause to join on.
        //
        // `push_down_filter` moves a conjunct below Aggregate whenever every
        // column it reads is a grouping column, with no check for volatility
        // or for an aggregate without groups, and only after
        // `simplify_expressions` has rewritten it:
        // `NOT (count(*) = count(*)) OR random() < 0.5` becomes the
        // column-free `random() < 0.5` and runs per input row. PostgreSQL's
        // HAVING classification therefore cannot gate the rule, and the rule
        // recurses into itself past any wrapper, so a fragment with HAVING
        // runs without it and keeps all other DataFusion rewrites.
        //
        // At a join the rule has no check for volatility either: a volatile
        // condition of the join, or of a filter above it, that reads one side
        // or no column moves into that side and runs once per input row, not
        // once per joined row. A condition it infers for the other side of a
        // join key also drops rows before a volatile filter there sees them.
        // A fragment with a volatile expression therefore runs without the
        // rule too. PostgreSQL has already placed the conditions of both kinds
        // of fragment where its own rules allow. Scan
        // restrictions, and the conditions the relation tree derives for a
        // shared CTE's scans (`ScanNode::derived_filter`), reach the provider
        // through the scan binding either way.
        let optimizer_rules = state
            .optimizers()
            .iter()
            .filter(|rule| match rule.name() {
                "eliminate_cross_join" => !has_join,
                "push_down_filter" => !has_having && !has_volatile,
                _ => true,
            })
            .cloned()
            .collect();

        let mut physical_rules = state.physical_optimizers().to_vec();
        if let Some(joins) = &joins {
            joins.install(&mut physical_rules);
        }
        // Before the serial rule below, which would merge the partial stage
        // this rule keeps into its final one.
        if let Some(eager) = EagerAggregateRule::for_fragment(self.fragment) {
            Self::insert_before_requirements(&mut physical_rules, Arc::new(eager));
        }
        let windows = self.fragment.windows();
        if let Some(top_n) =
            WindowTopNRule::for_windows(&windows, self.limits.work_mem_bytes())
        {
            Self::insert_before_requirements(&mut physical_rules, Arc::new(top_n));
        }
        if state.config().target_partitions() == 1 {
            Self::combine_serial_aggregates(&mut physical_rules);
            // After `FilterPushdown(Post)` attaches the filters to the scans. The
            // workers of a parallel run place them in the stages they receive.
            if has_join {
                physical_rules.push(Arc::new(DynamicFilterPlacementRule));
            }
        }
        // After the rules that plan or inspect DataFusion's sort node.
        if self.limits.spill_enabled() {
            physical_rules.push(Arc::new(PlainStringSortRule));
        }
        // After the rules that plan DataFusion's window node.
        if let Some(running) = RunningWindowRule::for_windows(&windows) {
            physical_rules.push(Arc::new(running));
        }
        // After the rules that merge, distribute and inspect DataFusion's
        // aggregate node.
        if self.fragment.has_grouping_sets() {
            physical_rules.push(Arc::new(GroupingCascadeRule));
        }
        if self.fragment.has_ctes() {
            physical_rules
                .push(Arc::new(SerialCteRule::new(self.limits.work_mem_bytes())));
        }

        // TODO(piecewise-merge-join): a join whose only condition is one
        // `<`, `<=`, `>` or `>=` comparison runs as NestedLoopJoinExec, which
        // evaluates the comparison for every pair of rows. DataFusion's
        // PiecewiseMergeJoinExec sorts the buffered side and each streamed
        // batch, binary-searches each streamed row's first match and emits
        // the remaining suffix without comparing every pair. It is
        // experimental and off by default
        // (`optimizer.enable_piecewise_merge_join`). Enabling it needs: the
        // engine's sort order to match PostgreSQL's comparison for the key
        // types (collations, NaN, NULLs; `OrderingSemantics` decides this for
        // sort keys), and the IR, cost model and EXPLAIN to know the join
        // runs as a merge, not a nested loop. It pays off most when few
        // pairs match; an output of most pairs costs the same either way.
        let mut builder = SessionStateBuilder::new_from_existing(state)
            .with_optimizer_rules(optimizer_rules)
            .with_physical_optimizer_rules(physical_rules);
        if let Some(joins) = joins {
            builder = builder.with_statistics_registry(joins.statistics_registry());
        }
        builder.build()
    }

    /// Merge each partial aggregate into its final one before
    /// EnsureRequirements, in a session of one target partition.
    ///
    /// DataFusion plans every grouped aggregate as a partial stage feeding a
    /// final one, and merges them only when no exchange separates them
    /// (`CombinePartialFinalAggregate`, after EnsureRequirements). With one
    /// target partition the final stage needs a single input partition, so
    /// an input of several partitions, such as the branches of a UNION, gets
    /// a CoalescePartitionsExec between the stages and both run: the final
    /// stage hashes again every row the partial stage emits. The partial
    /// stage gains nothing in one task, as no exchange carries its output.
    /// Merged first, the single stage hashes each input row once, and
    /// EnsureRequirements coalesces its input instead. The rule keeps its own
    /// conditions: a filter or limit that differ between the stages keep both
    /// stages. [`CombineSerialAggregates`] also merges the stages of grouping
    /// sets and keeps a partial stage that produces a dynamic filter. It
    /// replaces the default rule, which ran after
    /// EnsureRequirements: once the stages are merged, a second run finds
    /// nothing to merge.
    fn combine_serial_aggregates(
        rules: &mut Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
    ) {
        let default_rule = CombinePartialFinalAggregate::new();
        rules.retain(|rule| rule.name() != default_rule.name());
        Self::insert_before_requirements(rules, Arc::new(CombineSerialAggregates));
    }

    /// Add `rule` to run directly before EnsureRequirements, after the rules
    /// already added there.
    fn insert_before_requirements(
        rules: &mut Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
        rule: Arc<dyn PhysicalOptimizerRule + Send + Sync>,
    ) {
        let ensure_requirements = rules
            .iter()
            .position(|rule| rule.name() == "EnsureRequirements")
            .expect("the default physical optimizer includes EnsureRequirements");
        rules.insert(ensure_requirements, rule);
    }
}

/// `CombinePartialFinalAggregate`, except for the stages of grouping sets and
/// for a partial stage that produces a dynamic filter.
///
/// DataFusion merges two stages only when both list the same grouping sets.
/// The partial stage expands each row into the sets and tags it with the
/// grouping id; the final stage groups by the expanded keys and that id as a
/// plain `GROUP BY` (`PhysicalGroupBy::as_final`), so the two never list the
/// same sets, and a serial ROLLUP hashes every partial group a second time.
/// A `Single` stage reads raw input as the partial stage does and expands the
/// sets itself, so [`Self::merge_grouping_sets`] merges that pair.
///
/// DataFusion builds the MIN/MAX dynamic filter of an ungrouped aggregate
/// only on its `Partial` stage, deciding once when the node is built
/// (`AggregateExec::init_dynamic_filter`). A merged `Single` stage is a new
/// node without one, so a serial `min(x)` would read every row where the
/// filter lets the scan skip the files that cannot lower the minimum, as it
/// does in a parallel run. The kept final stage reads one row per partition.
#[derive(Debug)]
struct CombineSerialAggregates;

impl CombineSerialAggregates {
    /// The single stage over raw input that `plan`, the final stage of a
    /// grouping-set aggregate directly over its partial stage, computes.
    fn merge_grouping_sets(
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(final_stage) = plan.downcast_ref::<AggregateExec>() else {
            return Ok(None);
        };
        let Some(partial) = final_stage.input().downcast_ref::<AggregateExec>()
        else {
            return Ok(None);
        };
        // The conditions of `AggregateExec::try_combine_partial_final`, with
        // `as_final` relating the two GROUP BYs. Stages with a DISTINCT limit
        // stay apart: the new stage would lose it.
        if !partial.group_expr().has_grouping_set()
            || !final_stage.matches_partial(partial)
            || final_stage.limit_options().is_some()
            || partial.limit_options().is_some()
            || final_stage.aggr_expr() != partial.aggr_expr()
            || final_stage.filter_expr() != partial.filter_expr()
        {
            return Ok(None);
        }
        Ok(Some(Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            partial.group_expr().clone(),
            partial.aggr_expr().to_vec(),
            partial.filter_expr().to_vec(),
            Arc::clone(partial.input()),
            partial.input_schema(),
        )?)))
    }

    /// A final stage directly over a partial stage that produces a dynamic
    /// filter, DataFusion's own decision as `dynamic_expressions_produced`
    /// reports it.
    fn keeps_partial_stage(plan: &Arc<dyn ExecutionPlan>) -> bool {
        let Some(final_stage) = plan.downcast_ref::<AggregateExec>() else {
            return false;
        };
        if !matches!(
            final_stage.mode(),
            AggregateMode::Final | AggregateMode::FinalPartitioned
        ) {
            return false;
        }
        final_stage
            .input()
            .downcast_ref::<AggregateExec>()
            .is_some_and(|partial| {
                *partial.mode() == AggregateMode::Partial
                    && !partial.dynamic_expressions_produced().is_empty()
            })
    }
}

impl PhysicalOptimizerRule for CombineSerialAggregates {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // The same switch under which the partial stage hands its filter to
        // its input (`AggregateExec::gather_filters_for_pushdown`).
        let keep_filters = config.optimizer.enable_aggregate_dynamic_filter_pushdown;
        plan.transform_down(|plan| {
            if keep_filters && Self::keeps_partial_stage(&plan) {
                return Ok(Transformed::no(plan));
            }
            if let Some(merged) = Self::merge_grouping_sets(&plan)? {
                return Ok(Transformed::yes(merged));
            }
            // The function `CombinePartialFinalAggregate` applies to each node.
            AggregateExec::try_combine_partial_final(plan)
        })
        .data()
    }

    fn name(&self) -> &str {
        "CombineSerialAggregates"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
