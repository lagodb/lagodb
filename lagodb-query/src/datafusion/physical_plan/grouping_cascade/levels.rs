//! The aggregates of a grouping cascade, one per grouping set.

use std::cmp::Reverse;
use std::sync::Arc;

use arrow_array::{RecordBatch, new_null_array};
use arrow_schema::SchemaRef;
use datafusion::common::{Result, ScalarValue};
use datafusion::functions_aggregate::bool_and_or::{BoolAnd, BoolOr};
use datafusion::functions_aggregate::count::Count;
use datafusion::functions_aggregate::min_max::{Max, Min};
use datafusion::functions_aggregate::sum::Sum;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{
    AggregateExec, AggregateMode, PhysicalGroupBy,
};
use datafusion::physical_plan::metrics::{MetricValue, MetricsSet};

use crate::datafusion::decimal_sum::DecimalSum;
use crate::datafusion::physical_plan::StagedInputExec;
use crate::plan::GroupingCascade;

/// The aggregates computing the sets of one grouping-set aggregate, a level per
/// set in the aggregate's order.
#[derive(Debug)]
pub(super) struct CascadeLevels {
    levels: Box<[CascadeLevel]>,
    finest: usize,
}

/// The aggregate computing one grouping set.
#[derive(Debug)]
pub(super) struct CascadeLevel {
    /// The set's groups, by its own keys only.
    pub(super) aggregate: AggregateExec,
    /// The aggregate's input, which the finer level's output is deposited in;
    /// `None` for the finest level, which reads the operator's input.
    pub(super) input: Option<Arc<StagedInputExec>>,
    /// The levels reading this one's output.
    pub(super) coarser: Vec<CoarserLevel>,
    /// For each key of the grouping-set aggregate, its column in this level's
    /// output; `None` when the set lacks it.
    keys: Box<[Option<usize>]>,
    /// The set's `__grouping_id`.
    grouping_id: ScalarValue,
}

/// How a level reads the output of a finer one.
#[derive(Debug)]
pub(super) struct CoarserLevel {
    pub(super) level: usize,
    /// The finer level's columns it reads: its keys and every state.
    columns: Box<[usize]>,
    pub(super) schema: SchemaRef,
}

impl CoarserLevel {
    /// The columns of `batch`, a finer level's output, this level reads.
    pub(super) fn select(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let columns = self
            .columns
            .iter()
            .map(|&column| Arc::clone(batch.column(column)))
            .collect();
        Ok(RecordBatch::try_new(Arc::clone(&self.schema), columns)?)
    }
}

impl CascadeLevels {
    /// The levels computing `aggregate`, or `None` when it has no grouping sets
    /// over raw input, or its sets cannot be computed from each other.
    pub(super) fn try_new(aggregate: &AggregateExec) -> Result<Option<Self>> {
        // A level hands its states to coarser levels and to the operator's
        // parent alike, in the stage's output layout, which `state_is_result`
        // makes the state's for a single stage too.
        let coarser_mode = match aggregate.mode() {
            AggregateMode::Single => AggregateMode::Final,
            AggregateMode::Partial => AggregateMode::PartialReduce,
            _ => return Ok(None),
        };
        let functions = aggregate.aggr_expr();
        if !aggregate.group_expr().has_grouping_set()
            || aggregate.limit_options().is_some()
            || functions.is_empty()
        {
            return Ok(None);
        }
        for function in functions {
            if !Self::state_is_result(function)? {
                return Ok(None);
            }
        }
        let group_by = aggregate.group_expr();
        let sets = group_by
            .groups()
            .iter()
            .map(|nulls| {
                nulls
                    .iter()
                    .rev()
                    .fold(0_u64, |keys, &null| (keys << 1) | u64::from(!null))
            })
            .collect::<Vec<_>>();
        let key_count = group_by.expr().len();
        let Some(cascade) = GroupingCascade::try_new(&sets, key_count) else {
            return Ok(None);
        };

        // Each level's input schema is its source's output, so build the
        // sources, which have more keys, first.
        let mut order = (0..sets.len()).collect::<Vec<_>>();
        order.sort_by_key(|&level| Reverse(sets[level].count_ones()));
        let finest = order[0];
        let mut levels: Vec<Option<CascadeLevel>> =
            (0..sets.len()).map(|_| None).collect();
        for level in order {
            let nulls = &group_by.groups()[level];
            let built = match cascade.sources()[level] {
                None => CascadeLevel::finest(aggregate, nulls)?,
                Some(source) => {
                    let source = levels[source]
                        .as_mut()
                        .expect("a level's source has more keys, so is built first");
                    source.add_coarser(aggregate, coarser_mode, level, nulls)?
                }
            };
            levels[level] = Some(built);
        }
        Ok(Some(Self {
            levels: levels.into_iter().flatten().collect(),
            finest,
        }))
    }

    /// Whether `function`'s partial state is its result, so that coarser sets
    /// combine what finer ones return; the engine's counterpart of
    /// [`AggCall::state_is_result`](crate::plan::AggCall::state_is_result). The
    /// types are DataFusion's own layout, which DataFusion may change.
    fn state_is_result(function: &AggregateFunctionExpr) -> Result<bool> {
        let implementation = function.fun().inner();
        let combines = implementation.is::<Count>()
            || implementation.is::<Sum>()
            || implementation.is::<DecimalSum>()
            || implementation.is::<Min>()
            || implementation.is::<Max>()
            || implementation.is::<BoolAnd>()
            || implementation.is::<BoolOr>();
        if !combines || function.is_distinct() || !function.order_bys().is_empty() {
            return Ok(false);
        }
        let result = function.field();
        Ok(matches!(
            function.state_fields()?.as_slice(),
            [state] if state.data_type() == result.data_type()
        ))
    }

    /// The level that reads the operator's input.
    pub(super) const fn finest(&self) -> usize {
        self.finest
    }

    pub(super) fn len(&self) -> usize {
        self.levels.len()
    }

    pub(super) fn get(&self, level: usize) -> &CascadeLevel {
        &self.levels[level]
    }

    /// Adds the levels' work and spills to `metrics`. Their output is the
    /// operator's own, which it counts itself, and a ratio of one level says
    /// nothing about the operator.
    pub(super) fn collect_metrics(&self, metrics: &mut MetricsSet) {
        for level in &self.levels {
            for metric in level.aggregate.metrics().iter().flat_map(MetricsSet::iter)
            {
                if !matches!(
                    metric.value(),
                    MetricValue::OutputRows(_)
                        | MetricValue::OutputBytes(_)
                        | MetricValue::OutputBatches(_)
                        | MetricValue::StartTimestamp(_)
                        | MetricValue::EndTimestamp(_)
                        | MetricValue::Ratio { .. }
                ) {
                    metrics.push(Arc::clone(metric));
                }
            }
        }
    }
}

impl CascadeLevel {
    /// The level of the set with every key: `aggregate` itself, without its
    /// grouping sets.
    fn finest(aggregate: &AggregateExec, nulls: &[bool]) -> Result<Self> {
        let finest = AggregateExec::try_new(
            *aggregate.mode(),
            PhysicalGroupBy::new_single(aggregate.group_expr().expr().to_vec()),
            aggregate.aggr_expr().to_vec(),
            aggregate.filter_expr().to_vec(),
            Arc::clone(aggregate.input()),
            aggregate.input_schema(),
        )?;
        Self::try_new(aggregate, finest, None, nulls)
    }

    /// The level of the set lacking the keys `nulls` marks, as the `level`th,
    /// which combines this level's states. The finest level applied the
    /// aggregates' FILTERs.
    fn add_coarser(
        &mut self,
        aggregate: &AggregateExec,
        mode: AggregateMode,
        level: usize,
        nulls: &[bool],
    ) -> Result<Self> {
        let source_keys = self.keys.iter().flatten().count();
        let functions = aggregate.aggr_expr();
        let mut columns = Vec::with_capacity(source_keys + functions.len());
        let mut keys: Vec<(Arc<dyn PhysicalExpr>, String)> = Vec::new();
        for ((&null, (_, name)), column) in nulls
            .iter()
            .zip(aggregate.group_expr().expr())
            .zip(&self.keys)
        {
            if null {
                continue;
            }
            let column = column.expect("a level's source has every key of the level");
            keys.push((Arc::new(Column::new(name, columns.len())), name.clone()));
            columns.push(column);
        }
        columns.extend(source_keys..source_keys + functions.len());
        let schema = Arc::new(self.aggregate.schema().project(&columns)?);
        let partitions = self
            .aggregate
            .properties()
            .output_partitioning()
            .partition_count();
        let input =
            Arc::new(StagedInputExec::unordered(Arc::clone(&schema), partitions));
        let coarser = AggregateExec::try_new(
            mode,
            PhysicalGroupBy::new_single(keys),
            functions.to_vec(),
            vec![None; functions.len()],
            Arc::clone(&input) as Arc<dyn ExecutionPlan>,
            aggregate.input_schema(),
        )?;
        self.coarser.push(CoarserLevel {
            level,
            columns: columns.into_boxed_slice(),
            schema,
        });
        Self::try_new(aggregate, coarser, Some(input), nulls)
    }

    fn try_new(
        aggregate: &AggregateExec,
        level: AggregateExec,
        input: Option<Arc<StagedInputExec>>,
        nulls: &[bool],
    ) -> Result<Self> {
        // As DataFusion numbers a set (`group_id_array`): a bit per key, the
        // last key lowest, set when the set lacks the key. No set repeats, so
        // no ordinal follows them.
        let id = nulls
            .iter()
            .fold(0_u64, |id, &null| (id << 1) | u64::from(null));
        let schema = aggregate.schema();
        let grouping_id =
            ScalarValue::from(id).cast_to(schema.field(nulls.len()).data_type())?;
        let keys = nulls
            .iter()
            .scan(0, |next, &null| {
                Some((!null).then(|| {
                    let column = *next;
                    *next += 1;
                    column
                }))
            })
            .collect();
        Ok(Self {
            aggregate: level,
            input,
            coarser: Vec::new(),
            keys,
            grouping_id,
        })
    }

    /// `batch`, this level's output, as rows of the grouping-set aggregate
    /// returning `schema`.
    pub(super) fn grouping_set_rows(
        &self,
        schema: &SchemaRef,
        batch: &RecordBatch,
    ) -> Result<RecordBatch> {
        let rows = batch.num_rows();
        let mut columns = Vec::with_capacity(schema.fields().len());
        for (key, field) in self.keys.iter().zip(schema.fields()) {
            columns.push(match key {
                Some(column) => Arc::clone(batch.column(*column)),
                None => new_null_array(field.data_type(), rows),
            });
        }
        columns.push(self.grouping_id.to_array_of_size(rows)?);
        let key_count = self.keys.iter().flatten().count();
        columns.extend_from_slice(&batch.columns()[key_count..]);
        Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
    }
}
