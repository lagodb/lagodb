//! Shared distributed-plan and PG-worker execution substrate.

mod bootstrap;
mod catalog;
mod codec;
mod cte;
mod host;
mod lifecycle;
mod metrics;
mod partitioned_topk;
mod probe_bound;
mod provider;
mod run;
mod scalar;
mod scan_exec;
mod scan_metrics;
mod session;
mod source_context;
mod source_inventory;
mod stages;
mod transport;
mod worker;

pub(super) use catalog::ParallelSourceCatalog;
pub(in crate::datafusion) use cte::{CteStagePlanner, CteStore, CteWriteExec};
pub use host::{
    InterruptHoldState, ParallelExecutionHost, ParallelInterrupt, ParallelWorkerHost,
    ParallelWorkers,
};
pub(super) use provider::{ParallelTableProvider, ParallelTableScanBinding};
pub use run::ParallelQueryOptions;
pub(super) use run::{ParallelRun, PreparedParallelPlan};
pub(in crate::datafusion) use scalar::{ScalarSlot, ScalarSlotUdf};
pub(in crate::datafusion) use scan_exec::ParallelTableScanExec;
pub(in crate::datafusion) use session::ParallelSession;
pub(in crate::datafusion) use transport::ParallelRuntime;
pub use worker::run_parallel_worker;
