//! Sole PostgreSQL host for provider-neutral query offload.

use std::ffi::c_void;

mod error;
mod execution;
mod explain;
mod gucs;
mod methods;
mod parallel;
mod planning;
mod table_scan_registry;

use lagodb_core::diag::PgReportError;
use pgrx::pg_sys;

pub(crate) use table_scan_registry::PreparedTableScanRegistration;

/// Define the query-offload GUCs on every load of the runtime library.
pub(crate) fn define_gucs() {
    gucs::define();
}

/// Register the CustomScan method tables during a normal shared preload.
pub(crate) fn init() {
    methods::register();
}

/// Finish the query-offload CustomScans of a planned statement, after
/// `standard_planner` returns it to the planner hook.
pub(crate) unsafe fn finish_planned_statement(planned: *mut pg_sys::PlannedStmt) {
    unsafe { planning::WindowSlotLabels::install(planned) }
}

pub(crate) unsafe fn create_upper_paths(
    root: *mut pg_sys::PlannerInfo,
    stage: pg_sys::UpperRelationKind::Type,
    input_rel: *mut pg_sys::RelOptInfo,
    output_rel: *mut pg_sys::RelOptInfo,
    extra: *mut c_void,
) -> Result<(), PgReportError> {
    unsafe { planning::create_upper_paths(root, stage, input_rel, output_rel, extra) }
        .map_err(error::QueryHostError::into_report)
}

pub(crate) unsafe fn finish_join_search(
    root: *mut pg_sys::PlannerInfo,
    join_rel: *mut pg_sys::RelOptInfo,
) -> Result<(), PgReportError> {
    unsafe { planning::finish_join_search(root, join_rel) }
        .map_err(error::QueryHostError::into_report)
}

pub(crate) unsafe fn set_join_pathlist(
    root: *mut pg_sys::PlannerInfo,
    join_rel: *mut pg_sys::RelOptInfo,
    outer_rel: *mut pg_sys::RelOptInfo,
    inner_rel: *mut pg_sys::RelOptInfo,
    join_type: pg_sys::JoinType::Type,
    extra: *mut pg_sys::JoinPathExtraData,
) -> Result<(), PgReportError> {
    unsafe {
        planning::set_join_pathlist(
            root, join_rel, outer_rel, inner_rel, join_type, extra,
        )
    }
    .map_err(error::QueryHostError::into_report)
}

pub(crate) unsafe fn set_rel_pathlist(
    root: *mut pg_sys::PlannerInfo,
    relation: *mut pg_sys::RelOptInfo,
    rti: pg_sys::Index,
    rte: *mut pg_sys::RangeTblEntry,
) -> Result<(), PgReportError> {
    unsafe { planning::set_rel_pathlist(root, relation, rti, rte) }
        .map_err(error::QueryHostError::into_report)
}
