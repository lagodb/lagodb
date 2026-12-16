//! Iceberg foreign-table scan planning and execution.

mod filter;
mod plan_private;
mod planner;
mod planning_source;
mod state;
mod target_context;

pub(crate) use planning_source::ForeignPlanningSource;
pub(crate) use target_context::ForeignTargetScanContext;
