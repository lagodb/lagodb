//! CTEs of a parallel run, each computed once for all its readers.
//!
//! The serial engine runs a CTE's body once in DataFusion's
//! `MaterializedCteExec`, which buffers it in the leader's memory for every
//! scan. Parallel tasks run in other processes, so a parallel plan computes
//! each definition in a pre-stage of its own instead: a distributed plan
//! whose tasks write the body's rows to the run's [`SharedFiles`]
//! ([`CteWriteExec`]), one bucketed run per non-empty partition, and report
//! each run to the leader. The leader commits the runs as the CTE's manifest
//! ([`CteStore`]) before the next pre-stage starts, in definition order, so
//! a body reads only committed CTEs, and the main plan last. A scan
//! ([`CteScanExec`]) is a distributed leaf whose tasks read their share of
//! the manifest, which is encoded into each task's plan when the leader
//! dispatches it. PostgreSQL deletes the files when the last participant
//! detaches from the run's DSM segment, on success, error or cancellation.

mod codec;
mod scan_exec;
mod write_exec;

use std::cmp::Reverse;
use std::ffi::CString;
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::{UInt32Type, UInt64Type};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{LogicalPlan, UserDefinedLogicalNode};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use lagodb_core::query_contract::CteId;

pub(super) use codec::{CteScanInstanceProto, CteScanProto, CteWriteProto};
pub(in crate::datafusion) use scan_exec::CteScanExec;
pub(in crate::datafusion) use write_exec::CteWriteExec;

use crate::datafusion::compiler::{CteSegmentScan, CteWrite};
use crate::datafusion::spill::SharedFiles;

/// One finished run of a CTE: the rows one partition of one task wrote.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::datafusion) struct CteSegment {
    pub(super) task: u32,
    pub(super) partition: u32,
    /// The run's length, footer included.
    pub(super) bytes: u64,
}

impl CteSegment {
    /// The run's file in the run's shared file set. Each task of a pre-stage
    /// writes each partition once, so the name is unique within the run.
    fn file_name(self, cte: CteId) -> CString {
        CString::new(format!(
            "cte{}.{}.{}",
            cte.index(),
            self.task,
            self.partition
        ))
        .expect("a formatted CTE file name has no NUL byte")
    }
}

/// The leader's record of one parallel run's CTEs: the run's shared file
/// set, known once the run launched, and each CTE's manifest once its
/// pre-stage finished. A worker's store holds its attached file set alone,
/// its scans carrying their manifests in their plans.
#[derive(Default)]
pub(in crate::datafusion) struct CteStore {
    files: OnceLock<SharedFiles>,
    manifests: Mutex<Vec<Option<Arc<[CteSegment]>>>>,
}

impl fmt::Debug for CteStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CteStore")
            .field("files", &self.files.get().is_some())
            .finish_non_exhaustive()
    }
}

impl CteStore {
    /// A worker's store over the file set it attached.
    pub(in crate::datafusion) fn attached(files: SharedFiles) -> Arc<Self> {
        let store = Self::default();
        store
            .files
            .set(files)
            .unwrap_or_else(|_| unreachable!("a new store has no file set"));
        Arc::new(store)
    }

    /// Publish the run's file set, once the leader launched the run.
    pub(in crate::datafusion) fn attach(&self, files: SharedFiles) -> Result<()> {
        self.files.set(files).map_err(|_| {
            DataFusionError::Internal(
                "a CTE store serves one parallel run".to_owned(),
            )
        })
    }

    fn files(&self) -> Result<SharedFiles> {
        self.files.get().copied().ok_or_else(|| {
            DataFusionError::Internal(
                "a CTE file was used before its run attached a file set".to_owned(),
            )
        })
    }

    /// Commit the runs `summaries` report as `cte`'s manifest. Each summary
    /// batch is [`CteWriteExec`]'s: one row per non-empty run.
    pub(in crate::datafusion) fn commit(
        &self,
        cte: CteId,
        summaries: &[RecordBatch],
    ) -> Result<()> {
        let mut segments = Vec::new();
        for batch in summaries {
            let [task, partition, bytes] = batch.columns() else {
                return Err(DataFusionError::Internal(
                    "a CTE write summary has three columns".to_owned(),
                ));
            };
            let task = task.as_primitive_opt::<UInt32Type>();
            let partition = partition.as_primitive_opt::<UInt32Type>();
            let bytes = bytes.as_primitive_opt::<UInt64Type>();
            let (Some(task), Some(partition), Some(bytes)) = (task, partition, bytes)
            else {
                return Err(DataFusionError::Internal(
                    "a CTE write summary has unexpected column types".to_owned(),
                ));
            };
            for row in 0..batch.num_rows() {
                segments.push(CteSegment {
                    task: task.value(row),
                    partition: partition.value(row),
                    bytes: bytes.value(row),
                });
            }
        }
        // The reports arrive as the tasks finish. Ordered largest first, with
        // the run's file breaking ties, the manifest is the same on every
        // run, and the scans' round-robin shares differ by at most one run.
        segments.sort_unstable_by_key(|segment| {
            (Reverse(segment.bytes), segment.task, segment.partition)
        });
        let mut manifests = self.manifests.lock().expect("CTE manifests lock");
        if manifests.len() <= cte.index() {
            manifests.resize(cte.index() + 1, None);
        }
        if manifests[cte.index()].is_some() {
            return Err(DataFusionError::Internal(format!(
                "CTE {} was committed twice",
                cte.index()
            )));
        }
        manifests[cte.index()] = Some(segments.into());
        Ok(())
    }

    /// `cte`'s committed manifest. A plan reading it is dispatched only after
    /// its pre-stage committed it.
    fn manifest(&self, cte: CteId) -> Result<Arc<[CteSegment]>> {
        self.manifests
            .lock()
            .expect("CTE manifests lock")
            .get(cte.index())
            .cloned()
            .flatten()
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "CTE {} was read before its pre-stage committed it",
                    cte.index()
                ))
            })
    }
}

/// Plans the parallel compiler's CTE nodes.
pub(in crate::datafusion) struct CteStagePlanner;

#[async_trait]
impl ExtensionPlanner for CteStagePlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(write) = node.as_any().downcast_ref::<CteWrite>() {
            let [body] = physical_inputs else {
                return Err(DataFusionError::Internal(
                    "CteWrite has one input".to_owned(),
                ));
            };
            return Ok(Some(Arc::new(CteWriteExec::new(
                write.cte(),
                Arc::clone(body),
                Arc::clone(write.store()),
            ))));
        }
        if let Some(scan) = node.as_any().downcast_ref::<CteSegmentScan>() {
            return Ok(Some(Arc::new(CteScanExec::leader(
                scan.cte(),
                Arc::clone(node.schema().inner()),
                Arc::clone(scan.store()),
            ))));
        }
        Ok(None)
    }
}
