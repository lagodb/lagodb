//! The optimizer rules of one fragment's DataFusion planning session: which
//! default rules run, and where LagoDB's rules join them.

use std::sync::Arc;

use datafusion::execution::context::QueryPlanner;
use datafusion::execution::session_state::{SessionState, SessionStateBuilder};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::combine_partial_final_agg::CombinePartialFinalAggregate;

use super::join_planning::JoinSessionRules;
use super::memory::QueryExecutionLimits;
use super::physical_plan::SerialCteRule;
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

    pub(in crate::datafusion) fn apply(self, state: SessionState) -> SessionState {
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
        // runs without it and keeps all other DataFusion rewrites. Scan
        // restrictions, and the conditions the relation tree derives for a
        // shared CTE's scans (`ScanNode::derived_filter`), reach the provider
        // through the scan binding either way.
        let optimizer_rules = state
            .optimizers()
            .iter()
            .filter(|rule| match rule.name() {
                "eliminate_cross_join" => !has_join,
                "push_down_filter" => !has_having,
                _ => true,
            })
            .cloned()
            .collect();

        let mut physical_rules = state.physical_optimizers().to_vec();
        if let Some(joins) = &joins {
            joins.install(&mut physical_rules);
        }
        if state.config().target_partitions() == 1 {
            Self::combine_serial_aggregates(&mut physical_rules);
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
    /// conditions: grouping sets, which only a raw-input stage expands, and
    /// a filter or limit that differ between the stages keep both stages.
    /// The default rule, after EnsureRequirements, moves before it: once the
    /// stages are merged a second run finds nothing to merge.
    fn combine_serial_aggregates(
        rules: &mut Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
    ) {
        let combine = CombinePartialFinalAggregate::new();
        rules.retain(|rule| rule.name() != combine.name());
        let ensure_requirements = rules
            .iter()
            .position(|rule| rule.name() == "EnsureRequirements")
            .expect("the default physical optimizer includes EnsureRequirements");
        rules.insert(ensure_requirements, Arc::new(combine));
    }
}
