//! Wire encoding of window nodes.

use lagodb_core::expr::{
    ExprType, ExpressionPlanDataDecode, ExpressionPlanDataEncode,
};
use lagodb_core::plan_data::{PlanDataReader, PlanDataWriter};
use lagodb_core::query_contract::OutputId;

use super::expression::ExecutionExprCodec;
use super::{QueryPlanData, QueryPlanDataError};
use crate::plan::ir::{
    QueryNode, SortDirection, WindowCall, WindowFunction, WindowInputEstimate,
    WindowNode, WindowOrderExpr,
};

const FUNCTION_ROW_NUMBER: i32 = 1;
const FUNCTION_RANK: i32 = 2;
const FUNCTION_DENSE_RANK: i32 = 3;
const FUNCTION_AGGREGATE: i32 = 4;

impl QueryPlanData {
    pub(super) fn encode_window(window: &WindowNode, writer: &mut PlanDataWriter) {
        writer
            .append_i64(window.estimated_rows().to_bits() as i64)
            .append_i32(window.estimated_width())
            .append_nested(|input| Self::encode_node(window.input(), input))
            .append_count(window.calls().len());
        for call in window.calls() {
            writer.append_nested(|record| Self::encode_window_call(call, record));
        }
    }

    fn encode_window_call(call: &WindowCall, writer: &mut PlanDataWriter) {
        match call.function() {
            WindowFunction::RowNumber => {
                writer.append_i32(FUNCTION_ROW_NUMBER);
            }
            WindowFunction::Rank => {
                writer.append_i32(FUNCTION_RANK);
            }
            WindowFunction::DenseRank => {
                writer.append_i32(FUNCTION_DENSE_RANK);
            }
            WindowFunction::Aggregate(aggregate) => {
                writer
                    .append_i32(FUNCTION_AGGREGATE)
                    .append_nested(|record| {
                        Self::encode_aggregate(aggregate, record)
                    });
            }
        }
        writer
            .append_i32(call.frame_wire_id())
            .append_count(call.output().index())
            .append_count(call.partition_by().len());
        for key in call.partition_by() {
            writer.append_nested(|record| ExecutionExprCodec::encode(key, record));
        }
        writer.append_count(call.order_by().len());
        for order in call.order_by() {
            writer.append_nested(|record| {
                ExecutionExprCodec::encode(order.expression(), record);
                order.value_type().encode_plan_data(record);
                order.execution_type().encode_plan_data(record);
                record
                    .append_bool(matches!(
                        order.direction(),
                        SortDirection::Ascending
                    ))
                    .append_bool(order.nulls_first());
            });
        }
        let estimate = call.input_estimate();
        writer.append_bool(estimate.is_some());
        if let Some(estimate) = estimate {
            writer
                .append_i64(estimate.partitions().to_bits() as i64)
                .append_i64(estimate.peers().to_bits() as i64)
                .append_i32(estimate.width());
        }
    }

    pub(super) fn decode_window(
        reader: &mut PlanDataReader<'_>,
        runtime_value_count: usize,
    ) -> Result<QueryNode, QueryPlanDataError> {
        let estimated_rows = f64::from_bits(reader.read_i64()? as u64);
        let estimated_width = reader.read_i32()?;
        let input = reader
            .read_nested(|record| Self::decode_node(record, runtime_value_count))?;
        let call_count = reader.read_count()?;
        let mut calls = Vec::with_capacity(call_count);
        for _ in 0..call_count {
            calls.push(reader.read_nested(|record| {
                Self::decode_window_call(record, runtime_value_count)
            })?);
        }
        Ok(QueryNode::Window(WindowNode::try_new(
            input,
            calls.into_boxed_slice(),
            estimated_rows,
            estimated_width,
        )?))
    }

    fn decode_window_call(
        reader: &mut PlanDataReader<'_>,
        runtime_value_count: usize,
    ) -> Result<WindowCall, QueryPlanDataError> {
        let function = match reader.read_i32()? {
            FUNCTION_ROW_NUMBER => WindowFunction::RowNumber,
            FUNCTION_RANK => WindowFunction::Rank,
            FUNCTION_DENSE_RANK => WindowFunction::DenseRank,
            FUNCTION_AGGREGATE => {
                WindowFunction::Aggregate(reader.read_nested(|record| {
                    Self::decode_aggregate(record, runtime_value_count)
                })?)
            }
            found => return Err(QueryPlanDataError::UnknownWindowFunction { found }),
        };
        let raw_frame = reader.read_i32()?;
        let frame = WindowCall::frame_from_wire_id(raw_frame)
            .ok_or(QueryPlanDataError::UnknownWindowFrame { found: raw_frame })?;
        let output = OutputId::from_index(reader.read_count()?);
        let partition_count = reader.read_count()?;
        let mut partition_by = Vec::with_capacity(partition_count);
        for _ in 0..partition_count {
            partition_by.push(reader.read_nested(|record| {
                ExecutionExprCodec::decode(record, runtime_value_count)
            })?);
        }
        let order_count = reader.read_count()?;
        let mut order_by = Vec::with_capacity(order_count);
        for _ in 0..order_count {
            order_by.push(reader.read_nested(|record| {
                let expression =
                    ExecutionExprCodec::decode(record, runtime_value_count)?;
                let value_type = ExprType::decode_plan_data(record, ())?;
                let execution_type = ExprType::decode_plan_data(record, ())?;
                let direction = if record.read_bool()? {
                    SortDirection::Ascending
                } else {
                    SortDirection::Descending
                };
                let nulls_first = record.read_bool()?;
                WindowOrderExpr::try_new(
                    expression,
                    value_type,
                    execution_type,
                    direction,
                    nulls_first,
                )
                .map_err(QueryPlanDataError::from)
            })?);
        }
        let mut call = WindowCall::try_new(
            function,
            partition_by.into_boxed_slice(),
            order_by.into_boxed_slice(),
            frame,
            output,
        )?;
        if reader.read_bool()? {
            let partitions = f64::from_bits(reader.read_i64()? as u64);
            let peers = f64::from_bits(reader.read_i64()? as u64);
            let width = reader.read_i32()?;
            call.set_input_estimate(WindowInputEstimate::try_new(
                partitions, peers, width,
            )?);
        }
        Ok(call)
    }
}
