//! Provider-neutral parallel scan leaf and worker-local Arrow stream.

mod stream;

use std::collections::HashSet;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, SchedulingType,
};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    Partitioning, PlanProperties, ReplaceChildrenOptions,
};
use datafusion_distributed::{
    DesiredTaskCountEvent, DesiredTaskCountEventResponse, DistributedLeafExec,
    ScaleUpLeafNodeEvent, ScaleUpLeafNodeEventResponse,
};
use lagodb_core::query_contract::ScanId;
use lagodb_core::runtime_api::SourceWorkId;

use super::host::ParallelWorkerHost;
use super::scan_metrics::ParallelScanMetrics;
use super::source_context::ParallelSourceContext;
use crate::datafusion::scan_callbacks::WorkerTableScanSource;
use crate::datafusion::table_scan::RuntimeFilterSet;
use crate::datafusion::table_scan::static_filters::StaticFilterSummary;
use stream::ParallelTableScanStream;

#[derive(Clone)]
pub(in crate::datafusion) struct ParallelTableScanExec {
    scan: ScanId,
    schema: SchemaRef,
    assignments: Arc<[Arc<[SourceWorkId]>]>,
    work_count: u32,
    maximum_batch_rows: u64,
    source: Option<Arc<WorkerTableScanSource>>,
    host: Option<Arc<dyn ParallelWorkerHost>>,
    supported: bool,
    runtime_filters: RuntimeFilterSet,
    static_filters: StaticFilterSummary,
    properties: Arc<PlanProperties>,
    scan_metrics: Option<ParallelScanMetrics>,
}

impl ParallelTableScanExec {
    /// The stream gives the thread back after every batch
    /// ([`ParallelSourceContext::schedule`]), so DataFusion adds no
    /// cooperative wrapper of its own.
    fn properties(schema: SchemaRef, partitions: usize) -> Arc<PlanProperties> {
        Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(partitions),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
            .with_scheduling_type(SchedulingType::Cooperative),
        )
    }

    pub(super) fn leader(
        scan: ScanId,
        schema: SchemaRef,
        maximum_batch_rows: u64,
        work_count: u32,
    ) -> Self {
        Self {
            scan,
            properties: Self::properties(Arc::clone(&schema), work_count as usize),
            schema,
            assignments: Arc::from([]),
            work_count,
            maximum_batch_rows,
            source: None,
            host: None,
            supported: true,
            runtime_filters: RuntimeFilterSet::default(),
            static_filters: StaticFilterSummary::default(),
            scan_metrics: None,
        }
    }

    pub(super) fn unsupported(
        scan: ScanId,
        schema: SchemaRef,
        maximum_batch_rows: u64,
    ) -> Self {
        Self {
            scan,
            properties: Self::properties(Arc::clone(&schema), 1),
            schema,
            assignments: Arc::from([]),
            work_count: 0,
            maximum_batch_rows,
            source: None,
            host: None,
            supported: false,
            runtime_filters: RuntimeFilterSet::default(),
            static_filters: StaticFilterSummary::default(),
            scan_metrics: None,
        }
    }

    pub(super) fn worker(
        scan: ScanId,
        schema: SchemaRef,
        assignments: Arc<[Arc<[SourceWorkId]>]>,
        maximum_batch_rows: u64,
        source: Arc<WorkerTableScanSource>,
        host: Arc<dyn ParallelWorkerHost>,
        collect_metrics: bool,
    ) -> Result<Self> {
        let mut plan =
            Self::dispatched(scan, schema, assignments, maximum_batch_rows)?;
        plan.source = Some(source);
        plan.host = Some(host);
        plan.scan_metrics = collect_metrics.then(|| ParallelScanMetrics::new(scan));
        Ok(plan)
    }

    /// Rebuilds a task-specialized scan before worker-local resources are
    /// attached. Distributed dynamic-filter isolation round-trips these plans
    /// on the leader; the same assignments are encoded again when dispatched
    /// to a worker, where [`Self::worker`] binds the source and host.
    pub(super) fn dispatched(
        scan: ScanId,
        schema: SchemaRef,
        assignments: Arc<[Arc<[SourceWorkId]>]>,
        maximum_batch_rows: u64,
    ) -> Result<Self> {
        if assignments.is_empty()
            || assignments.iter().any(|assignment| assignment.is_empty())
            || maximum_batch_rows == 0
        {
            return Err(DataFusionError::Plan(
                "parallel table scan has an empty assignment or zero batch size"
                    .to_owned(),
            ));
        }
        Ok(Self {
            scan,
            properties: Self::properties(Arc::clone(&schema), assignments.len()),
            schema,
            assignments,
            work_count: 0,
            maximum_batch_rows,
            source: None,
            host: None,
            supported: true,
            runtime_filters: RuntimeFilterSet::default(),
            static_filters: StaticFilterSummary::default(),
            scan_metrics: None,
        })
    }

    pub(in crate::datafusion) const fn scan(&self) -> ScanId {
        self.scan
    }

    pub(super) fn assignments(&self) -> &[Arc<[SourceWorkId]>] {
        &self.assignments
    }

    pub(super) const fn maximum_batch_rows(&self) -> u64 {
        self.maximum_batch_rows
    }

    pub(super) const fn runtime_filters(&self) -> &RuntimeFilterSet {
        &self.runtime_filters
    }

    pub(in crate::datafusion) fn has_runtime_filter_id(&self, expr_id: u64) -> bool {
        self.runtime_filters.has_expression_id(expr_id)
    }

    pub(in crate::datafusion) fn with_direct_probe_filters(
        &self,
        direct_ids: &HashSet<u64>,
    ) -> Option<Arc<dyn ExecutionPlan>> {
        self.runtime_filters
            .with_direct_probe_filters(direct_ids)
            .map(|updated| Arc::new(self.clone().with_runtime_filters(updated)) as _)
    }

    pub(super) fn with_runtime_filters(
        mut self,
        runtime_filters: RuntimeFilterSet,
    ) -> Self {
        self.runtime_filters = runtime_filters;
        self
    }

    pub(super) const fn static_filters(&self) -> &StaticFilterSummary {
        &self.static_filters
    }

    pub(super) fn with_static_filters(
        mut self,
        static_filters: StaticFilterSummary,
    ) -> Self {
        self.static_filters = static_filters;
        self
    }

    fn task_plan(
        &self,
        task: usize,
        task_count: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let work_ids: Arc<[SourceWorkId]> = (task..self.work_count as usize)
            .step_by(task_count)
            .map(|work| work as SourceWorkId)
            .collect::<Vec<_>>()
            .into();
        if work_ids.is_empty() {
            return Ok(Arc::new(EmptyExec::new(Arc::clone(&self.schema))));
        }
        Ok(Arc::new(Self {
            scan: self.scan,
            properties: Self::properties(Arc::clone(&self.schema), 1),
            schema: Arc::clone(&self.schema),
            assignments: Arc::from([work_ids]),
            work_count: 0,
            maximum_batch_rows: self.maximum_batch_rows,
            source: self.source.as_ref().map(Arc::clone),
            host: self.host.as_ref().map(Arc::clone),
            supported: self.supported,
            runtime_filters: self.runtime_filters.clone(),
            static_filters: self.static_filters.clone(),
            scan_metrics: self.scan_metrics.clone(),
        }))
    }
}

impl fmt::Debug for ParallelTableScanExec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ParallelTableScanExec")
            .field("scan", &self.scan)
            .field("assignments", &self.assignments.len())
            .field("work_count", &self.work_count)
            .field("maximum_batch_rows", &self.maximum_batch_rows)
            .field("supported", &self.supported)
            .field("runtime_filters", &self.runtime_filters.len())
            .finish_non_exhaustive()
    }
}

impl ParallelTableScanExec {
    pub(in crate::datafusion) fn desired_task_count(
        event: DesiredTaskCountEvent<'_>,
    ) -> Option<Result<DesiredTaskCountEventResponse>> {
        let scan = event.plan.downcast_ref::<Self>()?;
        // One task per provider work group: upstream sizes the stage from the
        // smallest maximum.
        let maximum = if scan.supported {
            NonZeroUsize::new(scan.work_count as usize).unwrap_or(NonZeroUsize::MIN)
        } else {
            NonZeroUsize::MIN
        };
        Some(Ok(DesiredTaskCountEventResponse::max(
            maximum,
            scan.work_count,
        )))
    }

    pub(in crate::datafusion) fn scale_up(
        event: ScaleUpLeafNodeEvent<'_>,
    ) -> Option<Result<ScaleUpLeafNodeEventResponse>> {
        let scan = event.plan.downcast_ref::<Self>()?;
        let variants = (0..event.task_count)
            .map(|task| scan.task_plan(task, event.task_count))
            .collect::<Result<Vec<_>>>();
        // The leader's scan holds no source, so only a task variant on a
        // worker can read it: upstream then never leaves it in the head stage.
        Some(variants.and_then(|variants| {
            DistributedLeafExec::try_new(Arc::clone(event.plan), variants).map(
                |leaf| {
                    ScaleUpLeafNodeEventResponse::new(Arc::new(
                        leaf.with_worker_only_original(),
                    ))
                },
            )
        }))
    }
}

impl DisplayAs for ParallelTableScanExec {
    fn fmt_as(
        &self,
        display: DisplayFormatType,
        formatter: &mut fmt::Formatter<'_>,
    ) -> fmt::Result {
        match display {
            DisplayFormatType::Default | DisplayFormatType::Verbose => write!(
                formatter,
                "ParallelTableScanExec: scan={}, work_units={}, runtime_filters={}{}",
                self.scan.index(),
                self.work_count as usize
                    + self
                        .assignments
                        .iter()
                        .map(|assignment| assignment.len())
                        .sum::<usize>(),
                self.runtime_filters.len(),
                self.static_filters.explain(),
            ),
            DisplayFormatType::TreeRender => formatter.write_str("ParallelTableScan"),
        }
    }
}

impl ExecutionPlan for ParallelTableScanExec {
    fn name(&self) -> &'static str {
        "ParallelTableScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        visitor: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.runtime_filters.visit(visitor)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Internal(
                "ParallelTableScanExec is a leaf and cannot accept children"
                    .to_owned(),
            ))
        }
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

    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        if matches!(phase, FilterPushdownPhase::Pre) {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                self.static_filters
                    .absorb(&child_pushdown_result.parent_filters, &self.schema),
            ));
        }
        let (runtime_filters, results, changed) = self
            .runtime_filters
            .merge(&child_pushdown_result.parent_filters);
        let propagation =
            FilterPushdownPropagation::with_parent_pushdown_result(results);
        Ok(if changed {
            propagation.with_updated_node(Arc::new(
                self.clone().with_runtime_filters(runtime_filters),
            ))
        } else {
            propagation
        })
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let work_ids = self.assignments.get(partition).ok_or_else(|| {
            DataFusionError::Internal(format!(
                "parallel source {} partition {partition} is outside {} assignments",
                self.scan.index(),
                self.assignments.len(),
            ))
        })?;
        let source = self.source.as_ref().ok_or_else(|| {
            DataFusionError::Internal(
                "leader attempted to execute an undispatched parallel source"
                    .to_owned(),
            )
        })?;
        let host = self.host.as_ref().ok_or_else(|| {
            DataFusionError::Internal(
                "worker parallel table scan has no cancellation host".to_owned(),
            )
        })?;
        Ok(ParallelSourceContext::of(&context)?.schedule(
            ParallelTableScanStream::new(
                Arc::clone(&self.schema),
                Arc::clone(work_ids),
                self.maximum_batch_rows,
                Arc::clone(source),
                Arc::clone(host),
                self.runtime_filters.clone(),
                self.scan_metrics.clone(),
            ),
        ))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.scan_metrics
            .as_ref()
            .map(ParallelScanMetrics::snapshot)
    }
}
