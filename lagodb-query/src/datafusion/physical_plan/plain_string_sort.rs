//! Sorts that can spill, over plain strings instead of string views.
//!
//! Engine strings are views, whose bytes rows and batches share. DataFusion's
//! external sort reserves about twice the size of each batch it holds, and
//! expects that to cover the sort keys, which merging two or more keys encodes
//! row by row. PostgreSQL's sort can count on the same: every tuple it holds is
//! a copy of its own (`tuplesort_puttupleslot`). Views break this twice:
//! - rows of one batch share the strings they repeat, so the encoded keys can
//!   take many times the batch. The merge that should free memory is refused
//!   it, and the query fails (apache/datafusion#26940; the fix in 57 leaves out
//!   batches whose views share bytes);
//! - batches share buffers, and each is charged for all of them, so the sort
//!   spills early (apache/datafusion#25791).
//!
//! [`PlainStringSortExec`] copies the strings of each batch before the sort
//! takes it. Recheck on every DataFusion upgrade whether it is still needed.

use std::fmt;
use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, StringArray, StringViewArray};
use arrow_schema::{ArrowError, DataType, Schema, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion::common::{Result, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_expr::{
    LexOrdering, OrderingRequirements, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::metrics::{
    ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, Time,
};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    ExecutionPlanProperties, InputDistributionRequirements, PlanProperties,
    ReplaceChildrenOptions, StatisticsArgs,
};
use futures::StreamExt;

use super::StagedInputExec;

/// Replaces each `SortExec` that can spill and reads string views with
/// [`PlainStringSortExec`]. Only a session that spills needs it: without a
/// memory limit no reservation is refused.
///
/// It runs after every rule that plans or inspects DataFusion's sort node. A
/// task's plan reaches a worker with DataFusion's node in it, so the worker
/// session applies [`Self::replace_sorts`] to the plan it decodes.
#[derive(Debug, Clone, Copy)]
pub(in crate::datafusion) struct PlainStringSortRule;

impl PlainStringSortRule {
    pub(in crate::datafusion) fn replace_sorts(
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let Some(sort) = node.downcast_ref::<SortExec>() else {
                return Ok(Transformed::no(node));
            };
            Ok(match PlainStringSortExec::try_new(sort)? {
                Some(plain) => {
                    Transformed::yes(Arc::new(plain) as Arc<dyn ExecutionPlan>)
                }
                None => Transformed::no(node),
            })
        })
        .data()
    }
}

impl PhysicalOptimizerRule for PlainStringSortRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Self::replace_sorts(plan)
    }

    fn name(&self) -> &str {
        "PlainStringSortRule"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Runs a `SortExec` over a copy of its input whose string views are plain
/// strings, and returns the sorted strings as views.
///
/// It is that sort in everything but the layout it sorts, so the node describes
/// it to DataFusion and to EXPLAIN: its properties and requirements are the
/// node's, and `downcast_delegate` makes a plan encoder write the node and a
/// planner recognize a sort.
///
/// A `ProjectionExec` above the sort could also restore the views, but deriving
/// its output ordering takes DataFusion time exponential in the string keys: it
/// lists every choice between a key and its cast.
#[derive(Debug)]
pub(in crate::datafusion) struct PlainStringSortExec {
    /// The sort computed, which is never executed. Its input is this operator's
    /// only child.
    sort: SortExec,
    /// `sort` over the plain strings, which is executed.
    plain: SortExec,
    /// The input of `plain`: the batches of `sort`'s input, copied.
    plain_input: Arc<StagedInputExec>,
    /// The time spent converting batches, which `plain` does not see.
    metrics: ExecutionPlanMetricsSet,
}

impl PlainStringSortExec {
    /// The operator that computes `sort`, or `None` when `sort` reads no string
    /// view, or returns only its first rows and so never spills.
    ///
    /// Every view column is copied, not only the sort keys: with one left,
    /// DataFusion charges each batch for all the buffers it shares.
    pub(in crate::datafusion) fn try_new(sort: &SortExec) -> Result<Option<Self>> {
        let schema = sort.input().schema();
        let plain_schema = Self::plain_schema(&schema);
        if sort.fetch().is_some() || plain_schema == schema {
            return Ok(None);
        }
        let keys = sort
            .expr()
            .iter()
            .map(|key| {
                let value = Self::over_plain(Arc::clone(&key.expr), &schema)?;
                Ok(PhysicalSortExpr::new(value, key.options))
            })
            .collect::<Result<Vec<_>>>()?;
        let keys = LexOrdering::new(keys).expect("a sort has at least one key");
        let plain_input = Arc::new(StagedInputExec::unordered(
            plain_schema,
            sort.input().output_partitioning().partition_count(),
        ));
        let plain =
            SortExec::new(keys, Arc::clone(&plain_input) as Arc<dyn ExecutionPlan>)
                .with_preserve_partitioning(sort.preserve_partitioning());
        Ok(Some(Self {
            sort: sort.clone(),
            plain,
            plain_input,
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }

    /// `schema` with each string view column as a plain one.
    fn plain_schema(schema: &SchemaRef) -> SchemaRef {
        let fields = schema
            .fields()
            .iter()
            .map(|field| match field.data_type() {
                DataType::Utf8View => {
                    let plain = field.as_ref().clone();
                    Arc::new(plain.with_data_type(DataType::Utf8))
                }
                _ => Arc::clone(field),
            })
            .collect::<Vec<_>>();
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
    }

    /// The sort key `key` over the plain strings of a column that `schema` has
    /// as views. A column is compared as it is; any other expression was planned
    /// for views, so it reads the column as one.
    fn over_plain(
        key: Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        if key.is::<Column>() {
            return Ok(key);
        }
        key.transform_up(|node| {
            let reads_view = node.downcast_ref::<Column>().is_some_and(|column| {
                *schema.field(column.index()).data_type() == DataType::Utf8View
            });
            Ok(if reads_view {
                Transformed::yes(Arc::new(CastExpr::new(
                    node,
                    DataType::Utf8View,
                    None,
                )) as Arc<dyn PhysicalExpr>)
            } else {
                Transformed::no(node)
            })
        })
        .data()
    }

    /// `batch` of the input with the columns of `plain_schema`.
    fn with_plain_strings(
        plain_schema: &SchemaRef,
        batch: &RecordBatch,
    ) -> Result<RecordBatch> {
        let columns = batch
            .columns()
            .iter()
            .map(|column| {
                Ok(match column.data_type() {
                    DataType::Utf8View => {
                        Arc::new(Self::plain_strings(column.as_string_view())?)
                            as ArrayRef
                    }
                    _ => Arc::clone(column),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(RecordBatch::try_new(Arc::clone(plain_schema), columns)?)
    }

    /// A copy of `views`. Arrow's cast makes the same one, but panics when the
    /// strings exceed the 2 GiB a plain column can address, and a panic in a
    /// worker reaches the leader without its message. This fails as Arrow's
    /// `take` of plain strings does, before it allocates them.
    fn plain_strings(views: &StringViewArray) -> Result<StringArray> {
        let bytes = views.total_bytes_len();
        if i32::try_from(bytes).is_err() {
            return Err(ArrowError::OffsetOverflowError(bytes).into());
        }
        let mut plain = StringBuilder::with_capacity(views.len(), bytes);
        for value in views {
            plain.append_option(value);
        }
        Ok(plain.finish())
    }

    /// `batch` of the plain sort with the columns of `schema`. The views refer to
    /// the batch's own strings, which are not copied again.
    fn with_views(schema: &SchemaRef, batch: &RecordBatch) -> Result<RecordBatch> {
        let columns = batch
            .columns()
            .iter()
            .zip(schema.fields())
            .map(|(column, field)| match field.data_type() {
                DataType::Utf8View => {
                    Arc::new(StringViewArray::from(column.as_string::<i32>()))
                        as ArrayRef
                }
                _ => Arc::clone(column),
            })
            .collect();
        Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
    }

    /// The batches of `input` as `convert` makes them for `schema`, timing only
    /// `convert`: the streams below time their own work.
    fn convert(
        input: SendableRecordBatchStream,
        schema: SchemaRef,
        elapsed_compute: Time,
        convert: fn(&SchemaRef, &RecordBatch) -> Result<RecordBatch>,
    ) -> SendableRecordBatchStream {
        let converted_schema = Arc::clone(&schema);
        let batches = input.map(move |batch| {
            let batch = batch?;
            let _timer = elapsed_compute.timer();
            convert(&converted_schema, &batch)
        });
        Box::pin(RecordBatchStreamAdapter::new(schema, batches))
    }
}

impl DisplayAs for PlainStringSortExec {
    fn fmt_as(
        &self,
        format: DisplayFormatType,
        formatter: &mut fmt::Formatter<'_>,
    ) -> fmt::Result {
        self.sort.fmt_as(format, formatter)
    }
}

impl ExecutionPlan for PlainStringSortExec {
    fn name(&self) -> &str {
        self.sort.name()
    }

    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        Some(&self.sort)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.sort.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![self.sort.input()]
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        self.sort.input_distribution_requirements()
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        self.sort.required_input_ordering()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        self.sort.maintains_input_order()
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        self.sort.benefits_from_input_partitioning()
    }

    fn apply_expressions(
        &self,
        visitor: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.sort.apply_expressions(visitor)
    }

    /// Also how a rescan gets a sort without state or metrics (`reset_state`).
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let sort = Arc::new(self.sort.clone()).replace_children(children, options)?;
        let sort = sort
            .downcast_ref::<SortExec>()
            .expect("a sort over another input is still a sort");
        let plain = Self::try_new(sort)?.expect("a new input has the same columns");
        Ok(Arc::new(plain))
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
        let converting = MetricBuilder::new(&self.metrics).elapsed_compute(partition);
        let input = self.sort.input().execute(partition, Arc::clone(&context))?;
        let plain_input = Self::convert(
            input,
            self.plain_input.schema(),
            converting.clone(),
            Self::with_plain_strings,
        );
        self.plain_input.put(partition, plain_input)?;
        let sorted = self.plain.execute(partition, context)?;
        Ok(Self::convert(
            sorted,
            self.schema(),
            converting,
            Self::with_views,
        ))
    }

    /// The sort's own metrics, whose compute time includes the conversions.
    fn metrics(&self) -> Option<MetricsSet> {
        let mut metrics = self.metrics.clone_inner();
        for metric in self.plain.metrics().iter().flat_map(MetricsSet::iter) {
            metrics.push(Arc::clone(metric));
        }
        Some(metrics)
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        self.sort.child_stats_requests(partition)
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        self.sort.statistics_from_inputs(input_stats, args)
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        self.sort.cardinality_effect()
    }
}
