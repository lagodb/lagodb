//! DataFusion execution components owned by the central query engine.

use std::sync::Arc;

use datafusion::logical_expr::AggregateUDF;

mod admission;
mod ascii_case;
mod average_combine;
mod compiler;
mod decimal_arithmetic;
mod decimal_average;
mod decimal_bound;
mod decimal_sum;
mod error;
mod execution;
mod integer_abs;
mod join_planning;
mod memory;
mod metrics;
mod parallel;
mod pg_arithmetic;
mod pg_integer;
mod pg_ranking;
mod physical_plan;
mod postgres_eval;
mod postgres_string_agg;
mod real_sum;
mod scan_binding;
mod scan_callbacks;
mod session_rules;
mod spill;
mod table_scan;

pub(in crate::datafusion) fn udaf_by_name(name: &str) -> Option<Arc<AggregateUDF>> {
    match name {
        average_combine::NAME => Some(average_combine::udaf()),
        decimal_average::NAME => Some(decimal_average::udaf()),
        decimal_sum::NAME => Some(decimal_sum::udaf()),
        postgres_string_agg::NAME => Some(postgres_string_agg::udaf()),
        _ => None,
    }
}

pub use admission::{DataFusionAdmissionDecline, DataFusionPlanAdmission};
pub use error::QueryExecutionError;
pub use execution::{
    ExecutionMetricsMode, PendingQueryExecution, QueryExecution,
    QueryExecutionRequest,
};
pub use memory::QueryExecutionLimits;
pub use metrics::{
    ExecutionMetricsSnapshot, QueryExecutionMode, ScanExecutionMetricsSnapshot,
};
pub use parallel::{
    InterruptHoldState, ParallelExecutionHost, ParallelInterrupt,
    ParallelQueryOptions, ParallelWorkerHost, ParallelWorkers, run_parallel_worker,
};
pub use scan_callbacks::{TableScanCallbacks, WorkerTableScanCallbacks};
