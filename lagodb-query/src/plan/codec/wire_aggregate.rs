//! Wire encoding of aggregate calls.

use lagodb_core::expr::{
    ExprType, ExpressionPlanDataDecode, ExpressionPlanDataEncode,
};
use lagodb_core::plan_data::{PlanDataReader, PlanDataWriter};
use lagodb_core::query_contract::OutputId;

use super::expression::ExecutionExprCodec;
use super::{QueryPlanData, QueryPlanDataError};
use crate::plan::ir::{
    AggCall, AggregateArguments, AggregateOrderExpr, QueryPlanError, SortDirection,
};

const AGG_ARGUMENTS_NONE: i32 = 0;
const AGG_ARGUMENTS_UNARY: i32 = 1;
const AGG_ARGUMENTS_STRING_AGG: i32 = 2;
const AGG_ARGUMENTS_COMBINE: i32 = 3;

impl QueryPlanData {
    pub(super) fn encode_aggregate(aggregate: &AggCall, writer: &mut PlanDataWriter) {
        writer.append_oid(aggregate.function_oid());
        match aggregate.arguments() {
            AggregateArguments::None => {
                writer.append_i32(AGG_ARGUMENTS_NONE);
            }
            AggregateArguments::Unary(argument) => {
                writer
                    .append_i32(AGG_ARGUMENTS_UNARY)
                    .append_nested(|record| {
                        ExecutionExprCodec::encode(argument, record)
                    });
            }
            AggregateArguments::StringAgg { value, delimiter } => {
                writer
                    .append_i32(AGG_ARGUMENTS_STRING_AGG)
                    .append_nested(|record| ExecutionExprCodec::encode(value, record))
                    .append_cstr(delimiter);
            }
            AggregateArguments::Combine { partial, count } => {
                writer
                    .append_i32(AGG_ARGUMENTS_COMBINE)
                    .append_nested(|record| {
                        ExecutionExprCodec::encode(partial, record)
                    })
                    .append_bool(count.is_some());
                if let Some(count) = count {
                    writer.append_nested(|record| {
                        ExecutionExprCodec::encode(count, record)
                    });
                }
            }
        }
        if let Some(argument_type) = aggregate.argument_type() {
            argument_type.encode_plan_data(writer);
        }
        writer.append_bool(aggregate.is_distinct());
        writer.append_count(aggregate.order_by().len());
        for order in aggregate.order_by() {
            writer.append_nested(|record| {
                ExecutionExprCodec::encode(order.expression(), record);
                record
                    .append_bool(matches!(
                        order.direction(),
                        SortDirection::Ascending
                    ))
                    .append_bool(order.nulls_first());
            });
        }
        writer.append_bool(aggregate.filter().is_some());
        if let Some(filter) = aggregate.filter() {
            writer.append_nested(|record| ExecutionExprCodec::encode(filter, record));
        }
        aggregate.result_type().encode_plan_data(writer);
        writer.append_count(aggregate.output().index());
    }

    pub(super) fn decode_aggregate(
        reader: &mut PlanDataReader<'_>,
        runtime_value_count: usize,
    ) -> Result<AggCall, QueryPlanDataError> {
        let function_oid = reader.read_oid()?;
        let arguments = match reader.read_i32()? {
            AGG_ARGUMENTS_NONE => AggregateArguments::None,
            AGG_ARGUMENTS_UNARY => {
                AggregateArguments::Unary(reader.read_nested(|record| {
                    ExecutionExprCodec::decode(record, runtime_value_count)
                })?)
            }
            AGG_ARGUMENTS_STRING_AGG => AggregateArguments::StringAgg {
                value: reader.read_nested(|record| {
                    ExecutionExprCodec::decode(record, runtime_value_count)
                })?,
                delimiter: reader.read_cstr()?.to_owned(),
            },
            AGG_ARGUMENTS_COMBINE => {
                let partial = reader.read_nested(|record| {
                    ExecutionExprCodec::decode(record, runtime_value_count)
                })?;
                let count = if reader.read_bool()? {
                    Some(Box::new(reader.read_nested(|record| {
                        ExecutionExprCodec::decode(record, runtime_value_count)
                    })?))
                } else {
                    None
                };
                AggregateArguments::Combine { partial, count }
            }
            _ => return Err(QueryPlanError::UnsupportedAggregate.into()),
        };
        // A primary argument's type follows the arguments.
        let argument_type = match arguments.primary() {
            Some(_) => Some(ExprType::decode_plan_data(reader, ())?),
            None => None,
        };
        let distinct = reader.read_bool()?;
        let order_count = reader.read_count()?;
        let mut order_by = Vec::with_capacity(order_count);
        for _ in 0..order_count {
            order_by.push(reader.read_nested(|record| {
                let expression =
                    ExecutionExprCodec::decode(record, runtime_value_count)?;
                let direction = if record.read_bool()? {
                    SortDirection::Ascending
                } else {
                    SortDirection::Descending
                };
                AggregateOrderExpr::try_new(
                    expression,
                    direction,
                    record.read_bool()?,
                )
                .map_err(QueryPlanDataError::from)
            })?);
        }
        let filter = if reader.read_bool()? {
            Some(reader.read_nested(|record| {
                ExecutionExprCodec::decode(record, runtime_value_count)
            })?)
        } else {
            None
        };
        let result_type = ExprType::decode_plan_data(reader, ())?;
        let output = OutputId::from_index(reader.read_count()?);
        // A combining call has no DISTINCT, ordering or FILTER of its own.
        if let AggregateArguments::Combine { partial, count } = arguments {
            if distinct || !order_by.is_empty() || filter.is_some() {
                return Err(QueryPlanError::UnsupportedAggregate.into());
            }
            let argument_type =
                argument_type.ok_or(QueryPlanError::UnsupportedAggregate)?;
            return Ok(AggCall::try_combine(
                function_oid,
                partial,
                count,
                argument_type,
                result_type,
                output,
            )?);
        }
        let aggregate = AggCall::try_new(
            function_oid,
            arguments,
            argument_type,
            distinct,
            filter,
            result_type,
            output,
        )?;
        Ok(aggregate.try_with_order_by(order_by.into_boxed_slice())?)
    }
}
