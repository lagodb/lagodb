//! PostgreSQL planner knowledge applied to one DataFusion planning session.

mod adaptive;
mod dynamic_filter;
mod estimates;
mod hybrid_hash;
mod null_sensitive;
mod sort_merge;
mod staged_build;
mod statistics;
mod strategy;

pub(in crate::datafusion) use self::adaptive::AdaptiveHashJoinExec;
pub(in crate::datafusion) use self::null_sensitive::NullSensitiveAntiJoinExec;

use std::sync::Arc;

use datafusion::execution::context::QueryPlanner;
use datafusion::execution::session_state::{SessionState, SessionStateBuilder};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::operator_statistics::StatisticsRegistry;

use self::dynamic_filter::DynamicFilterPlacementRule;
use self::estimates::PlanEstimates;
use self::null_sensitive::{
    LagoQueryPlanner, NullSensitiveBuildSideRule, NullSensitiveProbeRule,
};
use self::statistics::PlanStatisticsProvider;
use self::strategy::JoinStrategyRule;
use super::memory::QueryExecutionLimits;
use crate::HashJoinFallback;
use crate::plan::QueryFragment;

/// Budgets and overflow policy shared by every adaptive join of one execution.
#[derive(Debug, Clone, Copy)]
pub(in crate::datafusion) struct JoinMemoryPolicy {
    /// `hash_mem` of the whole task, not of one partition.
    pub(in crate::datafusion) hash_memory_bytes: usize,
    /// Bound of each input's in-memory bucket run.
    pub(in crate::datafusion) work_mem_bytes: usize,
    pub(in crate::datafusion) fallback: HashJoinFallback,
}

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

    pub(in crate::datafusion) fn apply(self, state: SessionState) -> SessionState {
        let estimates = PlanEstimates::for_joins(self.fragment).map(Arc::new);
        let has_join = estimates.is_some();
        let has_having = self.fragment.has_having_filter();
        if !has_join && !has_having {
            return state;
        }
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
        // restrictions reach the provider through the scan binding either way.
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
        let physical_rules = has_join.then(|| self.physical_rules(&state));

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
            .with_optimizer_rules(optimizer_rules);
        if let Some(rules) = physical_rules {
            builder = builder.with_physical_optimizer_rules(rules);
        }
        if let Some(estimates) = estimates {
            builder =
                builder.with_statistics_registry(StatisticsRegistry::with_providers(
                    vec![Arc::new(PlanStatisticsProvider::new(estimates))],
                ));
        }
        builder.build()
    }

    /// The physical planner of every LagoDB session. A session installs it
    /// before the distributed planner, which wraps the planner it finds.
    pub(in crate::datafusion) fn query_planner() -> Arc<dyn QueryPlanner + Send + Sync>
    {
        Arc::new(LagoQueryPlanner)
    }

    /// The build-side and strategy rules need JoinSelection's build sides,
    /// and must run before EnsureRequirements adds the distribution each join
    /// mode requires. A NULL-sensitive anti join exists only in a fragment
    /// that joins, and its build side is restored first, so the strategy rule
    /// sees the final one. The probe rule removes a repartition that
    /// EnsureRequirements adds, so it runs right after it.
    fn physical_rules(
        &self,
        state: &SessionState,
    ) -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
        let mut rules = state.physical_optimizers().to_vec();
        let join_selection = rules
            .iter()
            .position(|rule| rule.name() == "join_selection")
            .expect("the default physical optimizer includes JoinSelection");
        rules.insert(join_selection + 1, Arc::new(NullSensitiveBuildSideRule));
        if self.limits.spill_enabled() {
            rules.insert(
                join_selection + 2,
                Arc::new(JoinStrategyRule::new(self.limits.join_policy())),
            );
        }
        let ensure_requirements = rules
            .iter()
            .position(|rule| rule.name() == "EnsureRequirements")
            .expect("the default physical optimizer includes EnsureRequirements");
        rules.insert(ensure_requirements + 1, Arc::new(NullSensitiveProbeRule));
        rules.push(Arc::new(DynamicFilterPlacementRule));
        rules
    }
}
