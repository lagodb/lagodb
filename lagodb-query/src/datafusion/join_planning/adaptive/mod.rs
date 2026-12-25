//! Hash join that chooses its algorithm from the build input it actually reads.

mod runtime;

use std::fmt::{self, Formatter};
use std::result::Result as StdResult;
use std::sync::{Arc, Mutex, OnceLock};

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion::common::{DataFusionError, Result, Statistics};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::filter_pushdown::{
    FilterDescription, FilterPushdownPhase,
};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricValue, MetricsSet,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    PlanProperties, ReplaceChildrenOptions, StatisticsArgs,
};
use futures::{TryStreamExt, stream};

use self::runtime::{
    BuildReportGuard, CollectLeftBuild, CollectLeftFuture, SharedJoinRuntime,
};
use super::JoinMemoryPolicy;
use super::hybrid_hash::HybridHashJoin;
use super::probe_bound::ProbeBoundExec;
use super::sort_merge::sort_merge_join;
use super::staged_build::StagedBuild;
pub(super) use super::staged_build::StagedInput;
use crate::HashJoinFallback;
use crate::datafusion::physical_plan::StagedInputExec;

type SharedRuntimeInit = StdResult<Arc<SharedJoinRuntime>, Arc<DataFusionError>>;

/// Per-partition plans that replaced the hash join, kept for their metrics.
/// A partition adds one sort-merge join, or with the hybrid join one per
/// group it could not hash at any level of splitting. They hold no rows: each
/// input stream is taken when the plan runs.
type FallbackPlans = Arc<Mutex<Vec<Arc<dyn ExecutionPlan>>>>;

/// Runs one fixed `HashJoinExec`, deciding at run time whether its build fits
/// in `hash_mem`.
///
/// Every partition of one execution shares a single [`SharedJoinRuntime`] and
/// its `HashJoinExec` instance:
/// - In `Partitioned` mode, each partition stages its own build under
///   `hash_mem / P`. Partitions that fit feed the shared `HashJoinExec` so its
///   `SharedBuildAccumulator` collects reports across partitions; partitions
///   that overflow, fail during staging, or drop before probing cancel their
///   slot on the shared join (`CanceledUnknown`, permissive) and run the
///   configured [`HashJoinFallback`] independently.
/// - In `CollectLeft` mode, all `P` probe partitions share one staged build
///   under the full `hash_mem`. When it fits, all `P` partitions probe the
///   single shared hash table while preserving output partitioning, and the
///   staged build publishes its keys for the probe side's scans
///   ([`BuildKeys`](crate::datafusion::table_scan::BuildKeys)); when it
///   overflows, dynamic filters mark complete as `true`, multi-partition builds
///   spill once through `SpillManager`, and each probe partition runs its own
///   fallback join over an independent spill reader.
///
/// Each build partition is also reported once to the [`ProbeBoundExec`] on the
/// probe input, if the join has one: the staged build when it fits, or as
/// unknown.
///
/// The planned `HashJoinExec` stays a child so DataFusion and distributed
/// planners inspect and rewrite it directly, and so the protobuf codec carries
/// it without duplicating join fields.
///
/// Recheck on every DataFusion upgrade:
/// - `HashJoinExec::builder()` preserves `dynamic_filter` and `metrics` when
///   replacing children, and `reset_state()` resets both `OnceAsync` and
///   `dynamic_filter`;
/// - dropping an unpolled `HashJoinStream` reports `CanceledUnknown` (permissive)
///   on `SharedBuildAccumulator`, whereas an empty build short-circuits probe;
/// - `HybridHashJoin` rebuilds per-group joins through `HashJoinExecBuilder::new`
///   without a dynamic filter so group builds never overwrite the outer filter;
/// - the distributed planner turns a `CollectLeft` join into a `Partitioned` one
///   by repartitioning its inputs, and rebuilds this node before it cuts stages
///   ([`ProbeBoundExec::above_repartition`]).
#[derive(Debug)]
pub(in crate::datafusion) struct AdaptiveHashJoinExec {
    join: Arc<dyn ExecutionPlan>,
    policy: JoinMemoryPolicy,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    fallback_plans: FallbackPlans,
    runtime: OnceLock<SharedRuntimeInit>,
}

impl AdaptiveHashJoinExec {
    /// `join` must be a `HashJoinExec`. LagoDB plans no null-aware one, which
    /// a sort-merge join could not express. Output order is dropped because a
    /// sort-merge partition does not keep the probe order; equivalences and
    /// partitioning hold for either algorithm.
    pub(in crate::datafusion) fn try_new(
        join: Arc<dyn ExecutionPlan>,
        policy: JoinMemoryPolicy,
    ) -> Result<Self> {
        if !join.is::<HashJoinExec>() {
            return Err(DataFusionError::Internal(format!(
                "AdaptiveHashJoinExec cannot run {}",
                join.name(),
            )));
        }
        Ok(Self::running(
            join,
            policy,
            ExecutionPlanMetricsSet::new(),
            Arc::default(),
        ))
    }

    /// Run `join`, a run-time plan of this node's join, under this node's
    /// policy, with its metrics and fallback plans reported here.
    pub(super) fn with_join(&self, join: HashJoinExec) -> Self {
        Self::running(
            Arc::new(join),
            self.policy,
            self.metrics.clone(),
            Arc::clone(&self.fallback_plans),
        )
    }

    fn running(
        join: Arc<dyn ExecutionPlan>,
        policy: JoinMemoryPolicy,
        metrics: ExecutionPlanMetricsSet,
        fallback_plans: FallbackPlans,
    ) -> Self {
        let child = join.properties();
        let mut equivalences = child.eq_properties.clone();
        equivalences.clear_orderings();
        let properties = PlanProperties::new(
            equivalences,
            child.partitioning.clone(),
            child.emission_type,
            child.boundedness,
        );
        Self {
            join,
            policy,
            properties: Arc::new(properties),
            metrics,
            fallback_plans,
            runtime: OnceLock::new(),
        }
    }

    pub(in crate::datafusion) const fn policy(&self) -> JoinMemoryPolicy {
        self.policy
    }

    pub(super) fn join(&self) -> &HashJoinExec {
        Self::hash_join(&self.join)
    }

    fn hash_join(join: &Arc<dyn ExecutionPlan>) -> &HashJoinExec {
        join.downcast_ref()
            .expect("try_new admits only HashJoinExec")
    }

    fn shared_runtime(&self) -> Result<Arc<SharedJoinRuntime>> {
        self.runtime
            .get_or_init(|| {
                SharedJoinRuntime::try_new(Arc::clone(&self.join)).map_err(Arc::new)
            })
            .clone()
            .map_err(DataFusionError::Shared)
    }

    /// Spill metrics of a fallback plan. Its operators are built at run time
    /// and appear nowhere else in EXPLAIN.
    fn collect_spill_metrics(plan: &dyn ExecutionPlan, metrics: &mut MetricsSet) {
        if let Some(set) = plan.metrics() {
            for metric in set.iter() {
                if matches!(
                    metric.value(),
                    MetricValue::SpillCount(_)
                        | MetricValue::SpilledBytes(_)
                        | MetricValue::SpilledRows(_)
                ) {
                    metrics.push(Arc::clone(metric));
                }
            }
        }
        for child in plan.children() {
            Self::collect_spill_metrics(child.as_ref(), metrics);
        }
    }
}

impl DisplayAs for AdaptiveHashJoinExec {
    fn fmt_as(
        &self,
        _format: DisplayFormatType,
        formatter: &mut Formatter<'_>,
    ) -> fmt::Result {
        formatter.write_str("AdaptiveHashJoinExec")
    }
}

impl ExecutionPlan for AdaptiveHashJoinExec {
    fn name(&self) -> &str {
        "AdaptiveHashJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.join]
    }

    /// The child's partitioning is the join's contract, so nothing may be
    /// inserted between this node and the join it runs.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _visitor: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    /// The distributed planner may have repartitioned the inputs of the new
    /// join, so its probe bounds move back onto its probe input.
    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let join = ProbeBoundExec::above_repartition(children.swap_remove(0))?;
        Ok(Arc::new(Self::try_new(join, self.policy)?))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        let join = Self::hash_join(&self.join)
            .builder()
            .reset_state()
            .build_exec()?;
        Ok(Arc::new(Self::try_new(join, self.policy)?))
    }

    /// Every algorithm this node may run emits the rows of the join it
    /// wraps, so the join's statistics are this node's.
    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        input_stats.first().cloned().ok_or_else(|| {
            DataFusionError::Internal(
                "AdaptiveHashJoinExec takes one input".to_owned(),
            )
        })
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        FilterDescription::from_children(parent_filters, &self.children())
    }

    /// Let the join narrow or embed a projection, as it would without this
    /// node, and keep this node directly above the resulting join.
    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(swapped) = self.join.try_swapping_with_projection(projection)?
        else {
            return Ok(None);
        };
        swapped
            .transform_down(|node| {
                if !node.is::<HashJoinExec>() {
                    return Ok(Transformed::no(node));
                }
                let adaptive = Self::try_new(node, self.policy)?;
                Ok(Transformed::new(
                    Arc::new(adaptive) as Arc<dyn ExecutionPlan>,
                    true,
                    TreeNodeRecursion::Stop,
                ))
            })
            .data()
            .map(Some)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let join = Self::hash_join(&self.join);
        let runtime = self.shared_runtime()?;
        let output_partitions = self.properties.partitioning.partition_count();
        let fallback_partitions = MetricBuilder::new(&self.metrics)
            .counter("fallback_partitions", partition);
        // Every fallback partition shares the task's `hash_mem` across all
        // output partitions, whether initial staging was Partitioned or
        // CollectLeft.
        let run = PartitionRun {
            join: Arc::clone(&self.join),
            partition,
            context: Arc::clone(&context),
            policy: self.policy,
            build_limit_bytes: self.policy.hash_memory_bytes / output_partitions,
            metrics: self.metrics.clone(),
            fallback_partitions,
            fallback_plans: Arc::clone(&self.fallback_plans),
        };
        match join.partition_mode() {
            PartitionMode::CollectLeft => {
                let shared_build = runtime.prepare_collect_left(
                    &context,
                    &self.metrics,
                    self.policy.hash_memory_bytes,
                    output_partitions,
                )?;
                let probe = join.right().execute(partition, context)?;
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    self.schema(),
                    stream::once(run.execute_collect_left(
                        runtime,
                        shared_build,
                        probe,
                    ))
                    .try_flatten(),
                )))
            }
            PartitionMode::Partitioned => {
                let build = join.left().execute(partition, Arc::clone(&context))?;
                let probe = join.right().execute(partition, Arc::clone(&context))?;
                let guard = runtime.partition_guard(partition, context);
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    self.schema(),
                    stream::once(
                        run.execute_partitioned(runtime, guard, build, probe),
                    )
                    .try_flatten(),
                )))
            }
            PartitionMode::Auto => Err(DataFusionError::Internal(
                "AdaptiveHashJoinExec cannot execute PartitionMode::Auto".to_owned(),
            )),
        }
    }

    fn metrics(&self) -> Option<MetricsSet> {
        let mut metrics = self.metrics.clone_inner();
        let plans = self
            .fallback_plans
            .lock()
            .expect("no code panics while holding the fallback plans");
        for plan in plans.iter() {
            Self::collect_spill_metrics(plan.as_ref(), &mut metrics);
        }
        Some(metrics)
    }
}

/// One output partition of an [`AdaptiveHashJoinExec`].
pub(super) struct PartitionRun {
    join: Arc<dyn ExecutionPlan>,
    partition: usize,
    context: Arc<TaskContext>,
    policy: JoinMemoryPolicy,
    build_limit_bytes: usize,
    metrics: ExecutionPlanMetricsSet,
    fallback_partitions: Count,
    fallback_plans: FallbackPlans,
}

impl PartitionRun {
    async fn execute_partitioned(
        self,
        runtime: Arc<SharedJoinRuntime>,
        guard: BuildReportGuard,
        build: SendableRecordBatchStream,
        probe: SendableRecordBatchStream,
    ) -> Result<SendableRecordBatchStream> {
        let staged = match self.stage(build).await {
            Ok(staged) => staged,
            Err(error) => {
                let _ = guard.cancel();
                return Err(error);
            }
        };
        let build = match staged {
            StagedInput::Fits(build) => {
                return runtime.execute_partitioned(
                    self.partition,
                    *build,
                    probe,
                    &self.context,
                    guard,
                );
            }
            StagedInput::Overflows(build) => build,
        };
        guard.cancel()?;
        self.fallback_partitions.add(1);
        self.run_fallback(build, probe).await
    }

    async fn execute_collect_left(
        self,
        runtime: Arc<SharedJoinRuntime>,
        shared_build: CollectLeftFuture,
        probe: SendableRecordBatchStream,
    ) -> Result<SendableRecordBatchStream> {
        let outcome = shared_build.await.map_err(DataFusionError::Shared)?;
        if matches!(outcome.as_ref(), CollectLeftBuild::Fits) {
            return runtime.execute_collect_left_probe(
                self.partition,
                probe,
                &self.context,
            );
        }
        let build = outcome.open_fallback_stream()?;
        self.fallback_partitions.add(1);
        self.run_fallback(build, probe).await
    }

    async fn run_fallback(
        self,
        build: SendableRecordBatchStream,
        probe: SendableRecordBatchStream,
    ) -> Result<SendableRecordBatchStream> {
        match self.policy.fallback {
            HashJoinFallback::SortMerge => self.sort_merge(build, probe),
            HashJoinFallback::HybridHash => {
                HybridHashJoin::execute(self, build, probe).await
            }
        }
    }

    pub(super) fn join(&self) -> &HashJoinExec {
        AdaptiveHashJoinExec::hash_join(&self.join)
    }

    pub(super) const fn partition(&self) -> usize {
        self.partition
    }

    pub(super) fn context(&self) -> &Arc<TaskContext> {
        &self.context
    }

    pub(super) const fn policy(&self) -> JoinMemoryPolicy {
        self.policy
    }

    pub(super) const fn build_limit_bytes(&self) -> usize {
        self.build_limit_bytes
    }

    pub(super) const fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.metrics
    }

    /// Read `build` until it ends or outgrows the partition's share.
    pub(super) async fn stage(
        &self,
        build: SendableRecordBatchStream,
    ) -> Result<StagedInput> {
        let reservation =
            MemoryConsumer::new(format!("AdaptiveHashJoinBuild[{}]", self.partition))
                .register(self.context.memory_pool());
        StagedBuild::stage(reservation, self.build_limit_bytes, build).await
    }

    /// Join `build` and `probe` by sort-merge instead.
    pub(super) fn sort_merge(
        &self,
        build: SendableRecordBatchStream,
        probe: SendableRecordBatchStream,
    ) -> Result<SendableRecordBatchStream> {
        let plan = sort_merge_join(
            self.join(),
            Arc::new(StagedInputExec::single_partition(build)),
            Arc::new(StagedInputExec::single_partition(probe)),
        )?;
        self.fallback_plans
            .lock()
            .expect("no code panics while holding the fallback plans")
            .push(Arc::clone(&plan));
        plan.execute(0, Arc::clone(&self.context))
    }
}
