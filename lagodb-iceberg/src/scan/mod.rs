//! Shared Iceberg scan planning and execution data plane.

mod analyze;
pub(crate) mod batch;
mod cost;
mod cursor;
mod definition;
mod error;
pub(crate) mod parallel;
mod prepared;
mod task_metrics;

pub(crate) use analyze::AnalyzeBatches;
pub(crate) use cost::{ReaderScanCost, ScanVolume};
pub(crate) use cursor::{PositionedSlotCursor, SlotCursor};
pub(crate) use definition::{IcebergReadSnapshot, ScanDefinition};
pub(crate) use error::ScanError;
pub(crate) use prepared::{
    AnalyzeScanInput, PositionedBatches, PreparedScan, ReaderPredicate,
    ScanPredicates, StablePruningPredicate,
};
pub(crate) use task_metrics::IcebergTaskMetrics;
