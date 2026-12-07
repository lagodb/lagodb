//! Wire form of the CTE nodes a parallel plan dispatches.
//!
//! A scan is encoded with the runs its task reads, which the leader knows
//! once the CTE's pre-stage committed; the coordinator encodes each task's
//! plan when it dispatches it, after every pre-stage before it finished.

use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::common::Result;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::protobuf::{self, proto_error};
use lagodb_core::query_contract::{CteId, RelationInstanceId};
use prost::Message;

use super::{CteScanExec, CteSegment, CteStore, CteWriteExec};
use crate::datafusion::physical_plan::CteScanInstanceExec;

#[derive(Clone, PartialEq, Message)]
pub(in crate::datafusion::parallel) struct CteWriteProto {
    #[prost(uint64, tag = "1")]
    cte: u64,
}

#[derive(Clone, PartialEq, Message)]
pub(in crate::datafusion::parallel) struct CteScanProto {
    #[prost(uint64, tag = "1")]
    cte: u64,
    #[prost(message, optional, tag = "2")]
    schema: Option<protobuf::Schema>,
    #[prost(message, repeated, tag = "3")]
    runs: Vec<CteRunProto>,
}

#[derive(Clone, PartialEq, Message)]
pub(in crate::datafusion::parallel) struct CteRunProto {
    #[prost(uint32, tag = "1")]
    task: u32,
    #[prost(uint32, tag = "2")]
    partition: u32,
    #[prost(uint64, tag = "3")]
    bytes: u64,
}

#[derive(Clone, PartialEq, Message)]
pub(in crate::datafusion::parallel) struct CteScanInstanceProto {
    #[prost(uint64, tag = "1")]
    instance: u64,
}

impl CteWriteProto {
    pub(in crate::datafusion::parallel) fn encode_plan(write: &CteWriteExec) -> Self {
        Self {
            cte: write.cte().index() as u64,
        }
    }

    /// The u64 carries a same-platform `usize` written by `encode_plan`.
    pub(in crate::datafusion::parallel) fn decode_plan(
        self,
        input: &Arc<dyn ExecutionPlan>,
        store: Arc<CteStore>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(CteWriteExec::new(
            CteId::from_index(self.cte as usize),
            Arc::clone(input),
            store,
        ))
    }
}

impl CteScanProto {
    pub(in crate::datafusion::parallel) fn encode_plan(
        scan: &CteScanExec,
    ) -> Result<Self> {
        let schema =
            protobuf::Schema::try_from(scan.schema().as_ref()).map_err(|error| {
                proto_error(format!("failed to encode CTE scan schema: {error}"))
            })?;
        Ok(Self {
            cte: scan.cte().index() as u64,
            schema: Some(schema),
            runs: scan
                .runs()?
                .iter()
                .map(|run| CteRunProto {
                    task: run.task,
                    partition: run.partition,
                    bytes: run.bytes,
                })
                .collect(),
        })
    }

    /// The u64 carries a same-platform `usize` written by `encode_plan`.
    pub(in crate::datafusion::parallel) fn decode_plan(
        self,
        store: Arc<CteStore>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = self
            .schema
            .as_ref()
            .ok_or_else(|| proto_error("CTE scan is missing its schema"))
            .and_then(|schema| {
                Schema::try_from(schema).map(Arc::new).map_err(|error| {
                    proto_error(format!("invalid CTE scan schema: {error}"))
                })
            })?;
        let runs = self
            .runs
            .into_iter()
            .map(|run| CteSegment {
                task: run.task,
                partition: run.partition,
                bytes: run.bytes,
            })
            .collect();
        Ok(Arc::new(CteScanExec::dispatched(
            CteId::from_index(self.cte as usize),
            schema,
            runs,
            store,
        )))
    }
}

impl CteScanInstanceProto {
    pub(in crate::datafusion::parallel) fn encode_plan(
        scan: &CteScanInstanceExec,
    ) -> Self {
        Self {
            instance: scan.instance().index() as u64,
        }
    }

    /// The u64 carries a same-platform `usize` written by `encode_plan`.
    pub(in crate::datafusion::parallel) fn decode_plan(
        self,
        input: &Arc<dyn ExecutionPlan>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(CteScanInstanceExec::new(
            RelationInstanceId::from_index(self.instance as usize),
            Arc::clone(input),
        ))
    }
}
