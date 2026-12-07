//! Wire encoding for the query IR nodes that combine derived relations.

use lagodb_core::plan_data::{PlanDataReader, PlanDataWriter};

use super::{QueryPlanData, QueryPlanDataError};
use crate::plan::ir::{QueryNode, SetOperationKind, SetOperationNode};

impl QueryPlanData {
    pub(super) fn encode_set_operation(
        operation: &SetOperationNode,
        writer: &mut PlanDataWriter,
    ) {
        writer
            .append_i32(operation.kind().wire_id())
            .append_i64(operation.estimated_rows().to_bits() as i64)
            .append_i32(operation.estimated_width());
        Self::encode_outputs(operation.outputs(), writer);
        writer.append_count(operation.inputs().len());
        for input in operation.inputs() {
            writer.append_nested(|record| Self::encode_node(input, record));
        }
    }

    pub(super) fn decode_set_operation(
        reader: &mut PlanDataReader<'_>,
        runtime_value_count: usize,
    ) -> Result<QueryNode, QueryPlanDataError> {
        let raw_kind = reader.read_i32()?;
        let kind = SetOperationKind::from_wire_id(raw_kind)
            .ok_or(QueryPlanDataError::UnknownSetOperationKind { found: raw_kind })?;
        let estimated_rows = f64::from_bits(reader.read_i64()? as u64);
        let estimated_width = reader.read_i32()?;
        let outputs = Self::decode_outputs(reader)?;
        let input_count = reader.read_count()?;
        let mut inputs = Vec::with_capacity(input_count);
        for _ in 0..input_count {
            inputs.push(reader.read_nested(|record| {
                Self::decode_node(record, runtime_value_count)
            })?);
        }
        Ok(QueryNode::SetOperation(SetOperationNode::try_new(
            kind,
            inputs.into_boxed_slice(),
            outputs,
            estimated_rows,
            estimated_width,
        )?))
    }
}
