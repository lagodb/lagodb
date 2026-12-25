//! PostgreSQL planner knowledge applied to the joins of one DataFusion
//! planning session.

mod adaptive;
mod build_side;
mod dynamic_filter;
mod estimates;
mod hybrid_hash;
mod null_sensitive;
mod probe_bound;
mod sort_merge;
mod staged_build;
mod statistics;
mod strategy;

pub(in crate::datafusion) use self::adaptive::AdaptiveHashJoinExec;
pub(in crate::datafusion) use self::dynamic_filter::DynamicFilterPlacementRule;
pub(in crate::datafusion) use self::null_sensitive::NullSensitiveAntiJoinExec;
pub(in crate::datafusion) use self::probe_bound::{ProbeBound, ProbeBoundExec};

use std::sync::Arc;

use datafusion::execution::context::QueryPlanner;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::operator_statistics::StatisticsRegistry;

use self::build_side::PreferredBuildSideRule;
use self::estimates::PlanEstimates;
use self::null_sensitive::{
    LagoQueryPlanner, NullSensitiveBuildSideRule, NullSensitiveProbeRule,
};
use self::probe_bound::ProbeBoundRule;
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

/// The join knowledge of one fragment: PostgreSQL's estimates for its join
/// decisions and the rules that apply them. Absent when the fragment never
/// joins, so no join decision exists.
pub(in crate::datafusion) struct JoinSessionRules {
    estimates: Arc<PlanEstimates>,
    limits: QueryExecutionLimits,
}

impl JoinSessionRules {
    /// The join rules of `fragment`, or `None` when it has no join. Metadata
    /// COUNT relies on DataFusion reading the exact row count of its scan,
    /// and that shape has no join.
    pub(in crate::datafusion) fn for_fragment(
        fragment: &QueryFragment,
        limits: QueryExecutionLimits,
    ) -> Option<Self> {
        let estimates = Arc::new(PlanEstimates::for_joins(fragment)?);
        Some(Self { estimates, limits })
    }

    /// The physical planner of every LagoDB session. A session installs it
    /// before the distributed planner, which wraps the planner it finds.
    pub(in crate::datafusion) fn query_planner() -> Arc<dyn QueryPlanner + Send + Sync>
    {
        Arc::new(LagoQueryPlanner)
    }

    /// The statistics provider answering DataFusion's join decisions with
    /// PostgreSQL's estimates.
    pub(in crate::datafusion) fn statistics_registry(&self) -> StatisticsRegistry {
        StatisticsRegistry::with_providers(vec![Arc::new(
            PlanStatisticsProvider::new(Arc::clone(&self.estimates)),
        )])
    }

    /// Add the join rules to the default physical rules `rules`.
    ///
    /// The build-side and strategy rules need JoinSelection's build sides,
    /// and must run before EnsureRequirements adds the distribution each join
    /// mode requires. A NULL-sensitive anti join exists only in a fragment
    /// that joins. Its build side is restored and the build sides PostgreSQL
    /// chose are applied first, so the strategy rule sees the final ones. The
    /// probe rule removes a repartition that EnsureRequirements adds, so it runs
    /// right after it.
    pub(in crate::datafusion) fn install(
        &self,
        rules: &mut Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
    ) {
        let join_selection = rules
            .iter()
            .position(|rule| rule.name() == "join_selection")
            .expect("the default physical optimizer includes JoinSelection");
        let mut build_rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> =
            vec![Arc::new(NullSensitiveBuildSideRule)];
        if self.estimates.has_preferred_builds() {
            build_rules.push(Arc::new(PreferredBuildSideRule::new(Arc::clone(
                &self.estimates,
            ))));
        }
        if self.limits.spill_enabled() {
            build_rules
                .push(Arc::new(JoinStrategyRule::new(self.limits.join_policy())));
        }
        let after_selection = join_selection + 1;
        rules.splice(after_selection..after_selection, build_rules);
        let ensure_requirements = rules
            .iter()
            .position(|rule| rule.name() == "EnsureRequirements")
            .expect("the default physical optimizer includes EnsureRequirements");
        rules.insert(ensure_requirements + 1, Arc::new(NullSensitiveProbeRule));
        if self.limits.spill_enabled() {
            let filter_pushdown = rules
                .iter()
                .position(|rule| rule.name() == "FilterPushdown(Post)")
                .expect("the default physical optimizer pushes dynamic filters");
            rules.insert(filter_pushdown, Arc::new(ProbeBoundRule));
        }
    }
}
