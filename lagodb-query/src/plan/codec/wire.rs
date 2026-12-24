//! Wire encoding for query IR nodes and output layouts.

use lagodb_core::expr::RuntimeValueId;
use lagodb_core::expr::{
    ExprType, ExpressionPlanDataDecode, ExpressionPlanDataEncode, PgComparisonOp,
};
use lagodb_core::plan_data::{PlanDataReader, PlanDataWriter};
use lagodb_core::query_contract::{OutputId, ScalarId, ScanId};

use super::expression::ExecutionExprCodec;
use super::{QueryPlanData, QueryPlanDataError};
use crate::plan::ir::{
    AggregateNode, FilterNode, GroupExpr, JoinKey, JoinNode, JoinType, LimitEstimate,
    LimitNode, MarkFilter, ProjectExpr, ProjectNode, QueryNode, QueryPlanError,
    ScalarSubquery, ScanNode, SortDirection, SortExpr, SortFamily, SortNode,
    SortOperator,
};
use crate::plan::layout::{QueryTupleLayout, QueryTupleSlot};

const NODE_SCAN: i32 = 1;
const NODE_AGGREGATE: i32 = 2;
const NODE_FILTER: i32 = 3;
const NODE_PROJECT: i32 = 4;
const NODE_JOIN: i32 = 6;
const NODE_SORT: i32 = 7;
const NODE_LIMIT: i32 = 8;
const NODE_SET_OPERATION: i32 = 9;
const NODE_WINDOW: i32 = 10;
const NODE_CTE: i32 = 11;
const NODE_CTE_SCAN: i32 = 12;

impl QueryPlanData {
    pub(super) fn encode_node(node: &QueryNode, writer: &mut PlanDataWriter) {
        match node {
            QueryNode::Scan(scan) => {
                writer
                    .append_i32(NODE_SCAN)
                    .append_count(scan.scan().index())
                    .append_i64(scan.estimated_rows().to_bits() as i64)
                    .append_i32(scan.estimated_width())
                    .append_count(scan.columns().len());
                for column in scan.columns() {
                    writer.append_nested(|record| {
                        ExecutionExprCodec::encode_column(*column, record)
                    });
                }
                for filter in [scan.filter(), scan.derived_filter()] {
                    writer.append_bool(filter.is_some());
                    if let Some(filter) = filter {
                        writer.append_nested(|record| {
                            ExecutionExprCodec::encode(filter, record)
                        });
                    }
                }
            }
            QueryNode::Aggregate(aggregate) => {
                writer
                    .append_i32(NODE_AGGREGATE)
                    .append_i64(aggregate.estimated_rows().to_bits() as i64)
                    .append_i32(aggregate.estimated_width())
                    .append_nested(|input| {
                        Self::encode_node(aggregate.input(), input)
                    })
                    .append_count(aggregate.groups().len());
                for group in aggregate.groups() {
                    writer.append_nested(|record| {
                        ExecutionExprCodec::encode(group.expression(), record);
                        group.result_type().encode_plan_data(record);
                        group.execution_type().encode_plan_data(record);
                        record.append_count(group.output().index());
                    });
                }
                writer.append_count(aggregate.aggregates().len());
                for aggregate in aggregate.aggregates() {
                    writer.append_nested(|record| {
                        Self::encode_aggregate(aggregate, record)
                    });
                }
                Self::encode_grouping_sets(aggregate.grouping_sets(), writer);
            }
            QueryNode::Join(join) => {
                writer
                    .append_i32(NODE_JOIN)
                    .append_i32(join.join_type().wire_id())
                    .append_bool(join.null_aware())
                    .append_bool(join.prefers_right_build())
                    .append_i64(join.estimated_key_rows().to_bits() as i64)
                    .append_i64(join.estimated_rows().to_bits() as i64)
                    .append_nested(|input| Self::encode_node(join.left(), input))
                    .append_nested(|input| Self::encode_node(join.right(), input))
                    .append_count(join.keys().len());
                for key in join.keys() {
                    writer.append_nested(|record| {
                        ExecutionExprCodec::encode_relation_value(key.left(), record);
                        ExecutionExprCodec::encode_relation_value(
                            key.right(),
                            record,
                        );
                        key.operator().encode_plan_data(record);
                    });
                }
                writer.append_bool(join.on_filter().is_some());
                if let Some(filter) = join.on_filter() {
                    writer.append_nested(|record| {
                        ExecutionExprCodec::encode(filter, record)
                    });
                }
                writer.append_bool(join.mark_filter().is_some());
                if let Some(filter) = join.mark_filter() {
                    writer.append_nested(|record| {
                        ExecutionExprCodec::encode_column(filter.null_test(), record);
                        record.append_bool(filter.anti());
                    });
                }
                writer.append_bool(join.mark_output().is_some());
                if let Some(output) = join.mark_output() {
                    writer.append_count(output.index());
                }
            }
            QueryNode::Filter(filter) => {
                writer
                    .append_i32(NODE_FILTER)
                    .append_i64(filter.estimated_rows().to_bits() as i64)
                    .append_bool(filter.is_having())
                    .append_nested(|input| Self::encode_node(filter.input(), input))
                    .append_nested(|record| {
                        ExecutionExprCodec::encode(filter.predicate(), record)
                    })
                    .append_count(filter.scalars().len());
                for scalar in filter.scalars() {
                    writer
                        .append_count(scalar.id().index())
                        .append_count(scalar.output().index())
                        .append_nested(|input| {
                            Self::encode_node(scalar.input(), input)
                        });
                }
            }
            QueryNode::Project(project) => {
                writer
                    .append_i32(NODE_PROJECT)
                    .append_i32(project.estimated_width())
                    .append_nested(|input| Self::encode_node(project.input(), input))
                    .append_count(project.expressions().len());
                for expression in project.expressions() {
                    writer.append_nested(|record| {
                        ExecutionExprCodec::encode(expression.expression(), record);
                        expression.result_type().encode_plan_data(record);
                        record
                            .append_count(expression.output().index())
                            .append_bool(expression.nullable());
                    });
                }
            }
            QueryNode::SetOperation(operation) => {
                writer.append_i32(NODE_SET_OPERATION);
                Self::encode_set_operation(operation, writer);
            }
            QueryNode::Window(window) => {
                writer.append_i32(NODE_WINDOW);
                Self::encode_window(window, writer);
            }
            QueryNode::Cte(cte) => {
                writer.append_i32(NODE_CTE);
                Self::encode_cte(cte, writer);
            }
            QueryNode::CteScan(scan) => {
                writer.append_i32(NODE_CTE_SCAN);
                Self::encode_cte_scan(scan, writer);
            }
            QueryNode::Sort(sort) => {
                writer
                    .append_i32(NODE_SORT)
                    .append_nested(|input| Self::encode_node(sort.input(), input))
                    .append_count(sort.keys().len());
                for key in sort.keys() {
                    writer.append_count(key.output().index());
                    key.result_type().encode_plan_data(writer);
                    key.execution_type().encode_plan_data(writer);
                    writer
                        .append_bool(matches!(
                            key.direction(),
                            SortDirection::Ascending
                        ))
                        .append_bool(key.nulls_first())
                        .append_oid(key.operator().type_oid)
                        .append_bool(key.operator().family == SortFamily::Pattern)
                        .append_oid(key.operator().collation);
                }
            }
            QueryNode::Limit(limit) => {
                let estimate = limit.estimate();
                writer
                    .append_i32(NODE_LIMIT)
                    .append_i64(estimate.output_rows().to_bits() as i64)
                    .append_i64(estimate.offset_rows().to_bits() as i64)
                    .append_bool(estimate.count_rows().is_some());
                if let Some(count_rows) = estimate.count_rows() {
                    writer.append_i64(count_rows.to_bits() as i64);
                }
                writer
                    .append_nested(|input| Self::encode_node(limit.input(), input))
                    .append_bool(limit.offset().is_some());
                if let Some(offset) = limit.offset() {
                    writer.append_count(offset.index());
                }
                writer.append_bool(limit.count().is_some());
                if let Some(count) = limit.count() {
                    writer.append_count(count.index());
                }
            }
        }
    }

    pub(super) fn decode_node(
        reader: &mut PlanDataReader<'_>,
        runtime_value_count: usize,
    ) -> Result<QueryNode, QueryPlanDataError> {
        match reader.read_i32()? {
            NODE_SCAN => {
                let scan = ScanId::from_index(reader.read_count()?);
                let estimated_rows = f64::from_bits(reader.read_i64()? as u64);
                let estimated_width = reader.read_i32()?;
                let count = reader.read_count()?;
                let mut columns = Vec::with_capacity(count);
                for _ in 0..count {
                    columns
                        .push(reader.read_nested(ExecutionExprCodec::decode_column)?);
                }
                // The scan's own filter, then its derived filter.
                let mut filters = [None, None];
                for filter in &mut filters {
                    if reader.read_bool()? {
                        *filter = Some(reader.read_nested(|record| {
                            ExecutionExprCodec::decode(record, runtime_value_count)
                        })?);
                    }
                }
                let [filter, derived_filter] = filters;
                Ok(QueryNode::Scan(ScanNode::new(
                    scan,
                    columns.into_boxed_slice(),
                    filter,
                    derived_filter,
                    estimated_rows,
                    estimated_width,
                )?))
            }
            NODE_AGGREGATE => {
                let estimated_rows = f64::from_bits(reader.read_i64()? as u64);
                let estimated_width = reader.read_i32()?;
                let input = reader.read_nested(|record| {
                    Self::decode_node(record, runtime_value_count)
                })?;
                let group_count = reader.read_count()?;
                let mut groups = Vec::with_capacity(group_count);
                for _ in 0..group_count {
                    groups.push(reader.read_nested(|record| {
                        GroupExpr::try_new(
                            ExecutionExprCodec::decode(record, runtime_value_count)?,
                            ExprType::decode_plan_data(record, ())?,
                            ExprType::decode_plan_data(record, ())?,
                            OutputId::from_index(record.read_count()?),
                        )
                        .map_err(QueryPlanDataError::from)
                    })?);
                }
                let aggregate_count = reader.read_count()?;
                let mut aggregates = Vec::with_capacity(aggregate_count);
                for _ in 0..aggregate_count {
                    aggregates.push(reader.read_nested(|record| {
                        Self::decode_aggregate(record, runtime_value_count)
                    })?);
                }
                let grouping_sets = Self::decode_grouping_sets(reader, group_count)?;
                let aggregate = AggregateNode::new(
                    input,
                    groups.into_boxed_slice(),
                    aggregates.into_boxed_slice(),
                    estimated_rows,
                    estimated_width,
                )?;
                Ok(QueryNode::Aggregate(match grouping_sets {
                    Some(grouping_sets) => {
                        aggregate.with_grouping_sets(grouping_sets)?
                    }
                    None => aggregate,
                }))
            }
            NODE_JOIN => {
                let raw_type = reader.read_i32()?;
                let join_type = JoinType::from_wire_id(raw_type)
                    .ok_or(QueryPlanDataError::UnknownJoinType { found: raw_type })?;
                let null_aware = reader.read_bool()?;
                let prefers_right_build = reader.read_bool()?;
                let estimated_key_rows = f64::from_bits(reader.read_i64()? as u64);
                let estimated_rows = f64::from_bits(reader.read_i64()? as u64);
                let left = reader.read_nested(|record| {
                    Self::decode_node(record, runtime_value_count)
                })?;
                let right = reader.read_nested(|record| {
                    Self::decode_node(record, runtime_value_count)
                })?;
                let count = reader.read_count()?;
                let mut keys = Vec::with_capacity(count);
                for _ in 0..count {
                    keys.push(reader.read_nested(|record| {
                        JoinKey::try_new(
                            ExecutionExprCodec::decode_relation_value(record)?,
                            ExecutionExprCodec::decode_relation_value(record)?,
                            PgComparisonOp::decode_plan_data(record, ())?,
                        )
                        .map_err(QueryPlanDataError::from)
                    })?);
                }
                let on_filter = reader
                    .read_bool()?
                    .then(|| {
                        reader.read_nested(|record| {
                            ExecutionExprCodec::decode(record, runtime_value_count)
                        })
                    })
                    .transpose()?;
                let mark_filter = reader
                    .read_bool()?
                    .then(|| {
                        reader.read_nested(|record| {
                            Ok::<_, QueryPlanDataError>(MarkFilter::new(
                                ExecutionExprCodec::decode_column(record)?,
                                record.read_bool()?,
                            ))
                        })
                    })
                    .transpose()?;
                let mark_output = reader
                    .read_bool()?
                    .then(|| reader.read_count().map(OutputId::from_index))
                    .transpose()?;
                if let Some(output) = mark_output {
                    if null_aware
                        || mark_filter.is_some()
                        || join_type != JoinType::LeftMark
                    {
                        return Err(QueryPlanError::UnsupportedTopology.into());
                    }
                    return Ok(QueryNode::Join(JoinNode::new_mark_output(
                        left,
                        right,
                        keys.into_boxed_slice(),
                        on_filter,
                        output,
                        estimated_key_rows,
                        estimated_rows,
                    )?));
                }
                let join = match (null_aware, mark_filter) {
                    (true, None)
                        if join_type == JoinType::LeftAnti && on_filter.is_none() =>
                    {
                        let [key] = keys.as_slice() else {
                            return Err(QueryPlanError::UnsupportedTopology.into());
                        };
                        JoinNode::new_null_aware_anti(
                            left,
                            right,
                            *key,
                            estimated_key_rows,
                            estimated_rows,
                        )?
                    }
                    (false, Some(filter))
                        if join_type == JoinType::LeftMark && on_filter.is_none() =>
                    {
                        let [key] = keys.as_slice() else {
                            return Err(QueryPlanError::UnsupportedTopology.into());
                        };
                        JoinNode::new_filtered_mark_subplan(
                            left,
                            right,
                            *key,
                            filter.null_test(),
                            filter.anti(),
                            estimated_key_rows,
                            estimated_rows,
                        )?
                    }
                    (false, None) => JoinNode::new(
                        join_type,
                        left,
                        right,
                        keys.into_boxed_slice(),
                        on_filter,
                        estimated_key_rows,
                        estimated_rows,
                    )?,
                    _ => return Err(QueryPlanError::UnsupportedTopology.into()),
                };
                Ok(QueryNode::Join(
                    join.with_right_build_preference(prefers_right_build),
                ))
            }
            NODE_FILTER => {
                let estimated_rows = f64::from_bits(reader.read_i64()? as u64);
                let having = reader.read_bool()?;
                let input = reader.read_nested(|record| {
                    Self::decode_node(record, runtime_value_count)
                })?;
                let predicate = reader.read_nested(|record| {
                    ExecutionExprCodec::decode(record, runtime_value_count)
                })?;
                let count = reader.read_count()?;
                let mut scalars = Vec::with_capacity(count);
                for _ in 0..count {
                    let id = ScalarId::from_index(reader.read_count()?);
                    let output = OutputId::from_index(reader.read_count()?);
                    let input = reader.read_nested(|record| {
                        Self::decode_node(record, runtime_value_count)
                    })?;
                    scalars.push(ScalarSubquery::new(id, input, output));
                }
                Ok(QueryNode::Filter(FilterNode::with_role(
                    input,
                    predicate,
                    estimated_rows,
                    having,
                    scalars.into_boxed_slice(),
                )?))
            }
            NODE_PROJECT => {
                let estimated_width = reader.read_i32()?;
                let input = reader.read_nested(|record| {
                    Self::decode_node(record, runtime_value_count)
                })?;
                let count = reader.read_count()?;
                let mut expressions = Vec::with_capacity(count);
                for _ in 0..count {
                    expressions.push(reader.read_nested(|record| {
                        Ok::<_, QueryPlanDataError>(ProjectExpr::new(
                            ExecutionExprCodec::decode(record, runtime_value_count)?,
                            ExprType::decode_plan_data(record, ())?,
                            OutputId::from_index(record.read_count()?),
                            record.read_bool()?,
                        ))
                    })?);
                }
                Ok(QueryNode::Project(ProjectNode::new(
                    input,
                    expressions.into_boxed_slice(),
                    estimated_width,
                )))
            }
            NODE_SORT => {
                let input = reader.read_nested(|record| {
                    Self::decode_node(record, runtime_value_count)
                })?;
                let count = reader.read_count()?;
                let mut keys = Vec::with_capacity(count);
                for _ in 0..count {
                    let output = OutputId::from_index(reader.read_count()?);
                    let result_type = ExprType::decode_plan_data(reader, ())?;
                    let execution_type = ExprType::decode_plan_data(reader, ())?;
                    let direction = if reader.read_bool()? {
                        SortDirection::Ascending
                    } else {
                        SortDirection::Descending
                    };
                    let nulls_first = reader.read_bool()?;
                    let comparison_type = reader.read_oid()?;
                    let family = if reader.read_bool()? {
                        SortFamily::Pattern
                    } else {
                        SortFamily::Collated
                    };
                    let collation = reader.read_oid()?;
                    keys.push(SortExpr::try_new(
                        output,
                        result_type,
                        execution_type,
                        direction,
                        nulls_first,
                        SortOperator {
                            type_oid: comparison_type,
                            family,
                            collation,
                        },
                    )?);
                }
                Ok(QueryNode::Sort(SortNode::new(
                    input,
                    keys.into_boxed_slice(),
                )?))
            }
            NODE_LIMIT => {
                let estimated_rows = f64::from_bits(reader.read_i64()? as u64);
                let estimated_offset_rows = f64::from_bits(reader.read_i64()? as u64);
                let estimated_count_rows = if reader.read_bool()? {
                    Some(f64::from_bits(reader.read_i64()? as u64))
                } else {
                    None
                };
                let input = reader.read_nested(|record| {
                    Self::decode_node(record, runtime_value_count)
                })?;
                let offset = if reader.read_bool()? {
                    Some(RuntimeValueId::from_index(reader.read_count()?))
                } else {
                    None
                };
                let count = if reader.read_bool()? {
                    Some(RuntimeValueId::from_index(reader.read_count()?))
                } else {
                    None
                };
                Ok(QueryNode::Limit(LimitNode::new(
                    input,
                    offset,
                    count,
                    LimitEstimate::try_new(
                        estimated_rows,
                        estimated_offset_rows,
                        estimated_count_rows,
                    )?,
                )?))
            }
            NODE_SET_OPERATION => {
                Self::decode_set_operation(reader, runtime_value_count)
            }
            NODE_WINDOW => Self::decode_window(reader, runtime_value_count),
            NODE_CTE => Self::decode_cte(reader, runtime_value_count),
            NODE_CTE_SCAN => Self::decode_cte_scan(reader),
            found => Err(QueryPlanDataError::UnknownNodeKind { found }),
        }
    }

    /// A list of output identities.
    pub(super) fn encode_outputs(outputs: &[OutputId], writer: &mut PlanDataWriter) {
        writer.append_count(outputs.len());
        for output in outputs {
            writer.append_count(output.index());
        }
    }

    pub(super) fn decode_outputs(
        reader: &mut PlanDataReader<'_>,
    ) -> Result<Box<[OutputId]>, QueryPlanDataError> {
        let count = reader.read_count()?;
        let mut outputs = Vec::with_capacity(count);
        for _ in 0..count {
            outputs.push(OutputId::from_index(reader.read_count()?));
        }
        Ok(outputs.into_boxed_slice())
    }

    pub(super) fn encode_layout(
        layout: &QueryTupleLayout,
        writer: &mut PlanDataWriter,
    ) {
        writer.append_count(layout.len());
        for slot in layout.slots() {
            writer.append_nested(|record| {
                record
                    .append_count(slot.output().index())
                    .append_oid(slot.type_oid())
                    .append_i32(slot.typmod())
                    .append_oid(slot.collation())
                    .append_bool(slot.nullable());
            });
        }
    }

    pub(super) fn decode_layout(
        reader: &mut PlanDataReader<'_>,
    ) -> Result<QueryTupleLayout, QueryPlanDataError> {
        let count = reader.read_count()?;
        let mut slots = Vec::with_capacity(count);
        for _ in 0..count {
            slots.push(reader.read_nested(|record| {
                Ok::<_, QueryPlanDataError>(QueryTupleSlot::new(
                    OutputId::from_index(record.read_count()?),
                    record.read_oid()?,
                    record.read_i32()?,
                    record.read_oid()?,
                    record.read_bool()?,
                ))
            })?);
        }
        Ok(QueryTupleLayout::from_slots(slots.into_boxed_slice()))
    }
}
