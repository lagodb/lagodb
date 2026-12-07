//! Wire encoding of an aggregate's grouping sets.

use lagodb_core::plan_data::{PlanDataReader, PlanDataWriter};
use lagodb_core::query_contract::OutputId;

use super::{QueryPlanData, QueryPlanDataError};
use crate::plan::ir::{GroupingCall, GroupingSets, QueryPlanError};

impl QueryPlanData {
    pub(super) fn encode_grouping_sets(
        grouping_sets: Option<&GroupingSets>,
        writer: &mut PlanDataWriter,
    ) {
        let Some(grouping_sets) = grouping_sets else {
            writer.append_bool(false);
            return;
        };
        writer
            .append_bool(true)
            .append_count(grouping_sets.sets().len());
        for set in grouping_sets.sets() {
            Self::encode_indexes(set, writer);
        }
        writer.append_count(grouping_sets.calls().len());
        for call in grouping_sets.calls() {
            Self::encode_indexes(call.groups(), writer);
            writer.append_count(call.output().index());
        }
    }

    pub(super) fn decode_grouping_sets(
        reader: &mut PlanDataReader<'_>,
        group_count: usize,
    ) -> Result<Option<GroupingSets>, QueryPlanDataError> {
        if !reader.read_bool()? {
            return Ok(None);
        }
        let set_count = reader.read_count()?;
        let mut sets = Vec::with_capacity(set_count);
        for _ in 0..set_count {
            sets.push(Self::decode_indexes(reader)?);
        }
        let call_count = reader.read_count()?;
        let mut calls = Vec::with_capacity(call_count);
        for _ in 0..call_count {
            let groups = Self::decode_indexes(reader)?;
            calls.push(GroupingCall::try_new(
                groups,
                OutputId::from_index(reader.read_count()?),
            )?);
        }
        Ok(Some(GroupingSets::try_new(
            sets.into_boxed_slice(),
            calls.into_boxed_slice(),
            group_count,
        )?))
    }

    fn encode_indexes(indexes: &[u16], writer: &mut PlanDataWriter) {
        writer.append_count(indexes.len());
        for index in indexes {
            writer.append_count(usize::from(*index));
        }
    }

    fn decode_indexes(
        reader: &mut PlanDataReader<'_>,
    ) -> Result<Box<[u16]>, QueryPlanDataError> {
        let count = reader.read_count()?;
        let mut indexes = Vec::with_capacity(count);
        for _ in 0..count {
            let index = reader.read_count()?;
            // An index beyond u16 names no grouping expression.
            indexes.push(
                u16::try_from(index)
                    .map_err(|_| QueryPlanError::UnsupportedAggregate)?,
            );
        }
        Ok(indexes.into_boxed_slice())
    }
}
