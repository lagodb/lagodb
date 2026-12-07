//! Wire encoding of CTE nodes and their scans.

use lagodb_core::plan_data::{PlanDataReader, PlanDataWriter};
use lagodb_core::query_contract::{CteId, RelationInstanceId};

use super::{QueryPlanData, QueryPlanDataError};
use crate::plan::ir::{CteDefinition, CteNode, CteScanNode, QueryNode};

impl QueryPlanData {
    pub(super) fn encode_cte(cte: &CteNode, writer: &mut PlanDataWriter) {
        writer.append_count(cte.definitions().len());
        for definition in cte.definitions() {
            writer.append_nested(|record| {
                record
                    .append_i64(definition.estimated_rows().to_bits() as i64)
                    .append_i32(definition.estimated_width())
                    .append_nested(|body| Self::encode_node(definition.body(), body));
                Self::encode_outputs(definition.outputs(), record);
            });
        }
        writer.append_nested(|input| Self::encode_node(cte.input(), input));
    }

    pub(super) fn decode_cte(
        reader: &mut PlanDataReader<'_>,
        runtime_value_count: usize,
    ) -> Result<QueryNode, QueryPlanDataError> {
        let definition_count = reader.read_count()?;
        let mut definitions = Vec::with_capacity(definition_count);
        for _ in 0..definition_count {
            definitions.push(reader.read_nested(|record| {
                let estimated_rows = f64::from_bits(record.read_i64()? as u64);
                let estimated_width = record.read_i32()?;
                let body = record.read_nested(|body| {
                    Self::decode_node(body, runtime_value_count)
                })?;
                let outputs = Self::decode_outputs(record)?;
                CteDefinition::try_new(body, outputs, estimated_rows, estimated_width)
                    .map_err(QueryPlanDataError::from)
            })?);
        }
        let input = reader
            .read_nested(|record| Self::decode_node(record, runtime_value_count))?;
        Ok(QueryNode::Cte(CteNode::try_new(
            definitions.into_boxed_slice(),
            input,
        )?))
    }

    pub(super) fn encode_cte_scan(scan: &CteScanNode, writer: &mut PlanDataWriter) {
        writer
            .append_count(scan.cte().index())
            .append_count(scan.instance().index())
            .append_i64(scan.estimated_rows().to_bits() as i64)
            .append_i32(scan.estimated_width());
        Self::encode_outputs(scan.outputs(), writer);
    }

    pub(super) fn decode_cte_scan(
        reader: &mut PlanDataReader<'_>,
    ) -> Result<QueryNode, QueryPlanDataError> {
        let cte = CteId::from_index(reader.read_count()?);
        let instance = RelationInstanceId::from_index(reader.read_count()?);
        let estimated_rows = f64::from_bits(reader.read_i64()? as u64);
        let estimated_width = reader.read_i32()?;
        let outputs = Self::decode_outputs(reader)?;
        Ok(QueryNode::CteScan(CteScanNode::try_new(
            cte,
            instance,
            outputs,
            estimated_rows,
            estimated_width,
        )?))
    }
}
