//! Planner routing for provider ModifyTable and query offload.
//!
//! The planner hook prepares provider Modify inputs in one query-tree walk.
//! Modify post callbacks fix the resulting plan afterward. Query offload
//! contributes its CustomPaths through `join_search_hook`,
//! `set_join_pathlist_hook`, `create_upper_paths_hook` and PostgreSQL
//! CustomScan method tables; it only finishes its CustomScans in the planned
//! statement, last.

use std::ffi::c_char;

use lagodb_core::diag::{PgReportError, ReportableError};
use lagodb_core::runtime_api::CallbackErrorReport;
use pgrx::{pg_guard, pg_sys};

use crate::query_host;

use super::query_tree_preparation::QueryTreePreparation;
use super::{PREV_PLANNER, registry};

#[pg_guard]
pub(super) unsafe extern "C-unwind" fn planner(
    parse: *mut pg_sys::Query,
    query_string: *const c_char,
    cursor_options: i32,
    bound_params: pg_sys::ParamListInfo,
) -> *mut pg_sys::PlannedStmt {
    // SAFETY: PostgreSQL supplies all planner-hook arguments and keeps them
    // live until this guarded callback returns.
    unsafe { route(parse, query_string, cursor_options, bound_params) }
        .report_unwrap()
}

unsafe fn route(
    parse: *mut pg_sys::Query,
    query_string: *const c_char,
    cursor_options: i32,
    bound_params: pg_sys::ParamListInfo,
) -> Result<*mut pg_sys::PlannedStmt, PgReportError> {
    let snapshot = registry::modify_snapshot();
    // SAFETY: PostgreSQL supplies rewrite-complete input with relation locks.
    // One walk prepares Modify inputs in each Query.
    unsafe { QueryTreePreparation::new(snapshot).prepare_tree(parse) }?;

    let planned = if let Some(Some(previous)) = PREV_PLANNER.get() {
        // SAFETY: this is the PostgreSQL-provided predecessor planner and the
        // original hook arguments remain live.
        unsafe { previous(parse, query_string, cursor_options, bound_params) }
    } else {
        // SAFETY: these are the unmodified arguments supplied by PostgreSQL's
        // planner hook contract.
        unsafe {
            pg_sys::standard_planner(
                parse,
                query_string,
                cursor_options,
                bound_params,
            )
        }
    };
    snapshot.try_for_each(|descriptor| {
        let mut error = CallbackErrorReport::default();
        // SAFETY: registration validated this exact-build callback and the
        // returned `PlannedStmt` remains live in its planner context.
        let status = unsafe {
            (descriptor.planner_post)(descriptor.context, planned, &mut error)
        };
        // SAFETY: a failed callback populated `error` with text owned by the
        // active PostgreSQL context for this synchronous call.
        unsafe { error.into_result(status, "modify planner post callback") }
    })?;
    // SAFETY: `planned` is this planner call's live result, not yet returned.
    unsafe { query_host::finish_planned_statement(planned) };
    Ok(planned)
}
