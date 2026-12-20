//! The serial CTE node and its scans, over a shared [`SerialCteBuffer`].
//!
//! Adapted from DataFusion 56.0.0's `MaterializedCteExec` and
//! `MaterializedCteScanExec` (`datafusion-physical-plan`,
//! `materialized_cte.rs`), Apache License 2.0, copyright The Apache Software
//! Foundation; see `buffer.rs` for what differs.

use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::coop::cooperative;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterDescription, ChildPushdownResult, FilterDescription,
    FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    PlanProperties, ReplaceChildrenOptions, StatisticsArgs,
};
use futures::TryStreamExt;

use super::buffer::SerialCteBuffer;

/// Computes a CTE body once and runs the continuation, whose
/// [`SerialCteScanExec`]s read the buffered body output.
///
/// Children: `[body, continuation]`. The output is the output of the
/// continuation.
#[derive(Debug)]
pub(in crate::datafusion) struct SerialCteExec {
    body: Arc<dyn ExecutionPlan>,
    continuation: Arc<dyn ExecutionPlan>,
    buffer: Arc<SerialCteBuffer>,
    cache: Arc<PlanProperties>,
}

impl SerialCteExec {
    pub(super) fn new(
        body: Arc<dyn ExecutionPlan>,
        continuation: Arc<dyn ExecutionPlan>,
        buffer: Arc<SerialCteBuffer>,
    ) -> Self {
        buffer.set_body(Arc::clone(&body));
        let cache = Arc::clone(continuation.properties());
        Self {
            body,
            continuation,
            buffer,
            cache,
        }
    }

    /// The plan of the CTE body.
    pub(in crate::datafusion) fn body(&self) -> &Arc<dyn ExecutionPlan> {
        &self.body
    }
}

impl DisplayAs for SerialCteExec {
    fn fmt_as(
        &self,
        format: DisplayFormatType,
        formatter: &mut fmt::Formatter<'_>,
    ) -> fmt::Result {
        match format {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(formatter, "SerialCteExec: name={}", self.buffer.name())
            }
            DisplayFormatType::TreeRender => {
                write!(formatter, "name={}", self.buffer.name())
            }
        }
    }
}

impl ExecutionPlan for SerialCteExec {
    fn name(&self) -> &str {
        "SerialCteExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.body, &self.continuation]
    }

    fn apply_expressions(
        &self,
        _visitor: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [body, continuation]: [Arc<dyn ExecutionPlan>; 2] =
            children.try_into().map_err(|_| {
                DataFusionError::Internal("SerialCteExec takes 2 children".to_owned())
            })?;
        Ok(Arc::new(Self::new(
            body,
            continuation,
            Arc::clone(&self.buffer),
        )))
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

    /// Clears the shared buffer in place and returns `self`, as DataFusion's
    /// `MaterializedCteExec` does: a new buffer would also need new scans,
    /// and a scan in a scalar subquery is not below this node, so this node
    /// cannot rebind it. A rescan resets the whole plan before it runs again,
    /// never while a run is in progress.
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        self.buffer.reset();
        Ok(self)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false, true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![true, false]
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        // The body runs lazily, when the first scan polls it.
        self.buffer.set_body(Arc::clone(&self.body));
        self.continuation.execute(partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.buffer.metrics())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::Skip, ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        input_stats.get(1).cloned().ok_or_else(|| {
            DataFusionError::Internal("SerialCteExec takes 2 children".to_owned())
        })
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    /// The output is the output of the continuation, so parent filters go to
    /// the continuation only. The body is shared by every scan and must not
    /// be filtered for one consumer.
    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        Ok(FilterDescription::new()
            .with_child(ChildFilterDescription::all_unsupported(&parent_filters))
            .with_child(ChildFilterDescription::from_child(
                &parent_filters,
                &self.continuation,
            )?))
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        // The body always reports `No`, so a filter is handled when the
        // continuation handles it.
        Ok(FilterPushdownPropagation::if_any(child_pushdown_result))
    }
}

/// Reads the buffered output of a [`SerialCteExec`] body.
#[derive(Debug)]
pub(in crate::datafusion) struct SerialCteScanExec {
    schema: SchemaRef,
    /// The statistics of all partitions of the body. Valid because the scan
    /// always returns every row of the body.
    statistics: Arc<Statistics>,
    buffer: Arc<SerialCteBuffer>,
    metrics: ExecutionPlanMetricsSet,
    cache: Arc<PlanProperties>,
}

impl SerialCteScanExec {
    /// A scan of `buffer` with the properties and body statistics of the
    /// DataFusion scan it replaces.
    pub(super) fn new(
        schema: SchemaRef,
        properties: Arc<PlanProperties>,
        statistics: Arc<Statistics>,
        buffer: Arc<SerialCteBuffer>,
    ) -> Self {
        buffer.add_scan(properties.partitioning.partition_count());
        Self {
            schema,
            statistics,
            buffer,
            metrics: ExecutionPlanMetricsSet::new(),
            cache: properties,
        }
    }
}

impl DisplayAs for SerialCteScanExec {
    fn fmt_as(
        &self,
        format: DisplayFormatType,
        formatter: &mut fmt::Formatter<'_>,
    ) -> fmt::Result {
        match format {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(formatter, "SerialCteScanExec: name={}", self.buffer.name())
            }
            DisplayFormatType::TreeRender => {
                write!(formatter, "name={}", self.buffer.name())
            }
        }
    }
}

impl ExecutionPlan for SerialCteScanExec {
    fn name(&self) -> &str {
        "SerialCteScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _visitor: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    /// The same scan of the same buffer with fresh metrics, as DataFusion's
    /// operators replace their metrics in `reset_state`. The buffer already
    /// counts this scan's partitions, so [`Self::new`], which adds them,
    /// is not called.
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            schema: Arc::clone(&self.schema),
            statistics: Arc::clone(&self.statistics),
            buffer: Arc::clone(&self.buffer),
            metrics: ExecutionPlanMetricsSet::new(),
            cache: Arc::clone(&self.cache),
        }))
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

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let output_partitions = self.cache.partitioning.partition_count();
        let stream = self.buffer.scan(partition, output_partitions, context)?;
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let stream =
            stream.inspect_ok(move |batch| baseline.record_output(batch.num_rows()));
        // The replay of in-memory batches never returns `Pending`, so it must
        // consume the Tokio budget explicitly.
        Ok(Box::pin(cooperative(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        ))))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    /// The statistics copied from the CTE body. The statistics of one
    /// partition are known only when the scan has one partition.
    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        if args.partition().is_none()
            || self.cache.partitioning.partition_count() == 1
        {
            Ok(Arc::clone(&self.statistics))
        } else {
            Ok(Arc::new(Statistics::new_unknown(&self.schema)))
        }
    }
}
