//! Previous-first relation, join and upper pathlist routing.

use std::ffi::{c_int, c_void};

use lagodb_core::diag::{PgReportError, ReportableError};
use lagodb_core::expr::planning::PlanRelationResolver;
use lagodb_core::runtime_api::CallbackErrorReport;
use pgrx::{pg_guard, pg_sys};

use crate::query_host;

use super::{
    PREV_CREATE_UPPER_PATHS, PREV_JOIN_SEARCH, PREV_SET_JOIN_PATHLIST,
    PREV_SET_REL_PATHLIST, registry,
};

#[pg_guard]
pub(super) unsafe extern "C-unwind" fn set_rel_pathlist(
    root: *mut pg_sys::PlannerInfo,
    rel: *mut pg_sys::RelOptInfo,
    rti: pg_sys::Index,
    rte: *mut pg_sys::RangeTblEntry,
) {
    if let Some(Some(previous)) = PREV_SET_REL_PATHLIST.get() {
        // SAFETY: this is the PostgreSQL-provided predecessor hook and the
        // current hook arguments remain live for the duration of the call.
        unsafe { previous(root, rel, rti, rte) };
    }
    // PG sizes and costs using its planner-local RTE view. Provider admission
    // and query offload must retain the Query's actual catalog identity.
    let query_rte = unsafe { PlanRelationResolver::new(root).query_rte(rti) };
    let result = registry::relation_scan_snapshot().try_for_each(|descriptor| {
        let mut error = CallbackErrorReport::default();
        // SAFETY: registration validated this exact-build callback, and
        // all PostgreSQL pointers are forwarded only synchronously.
        let status = unsafe {
            (descriptor.plan_relation)(
                descriptor.context,
                root,
                rel,
                rti,
                query_rte,
                &mut error,
            )
        };
        // SAFETY: a failed callback populated `error` with text owned by the
        // active PostgreSQL context for this synchronous call.
        unsafe { error.into_result(status, "relation planning callback") }
    });
    result
        .and_then(|()| unsafe {
            query_host::set_rel_pathlist(root, rel, rti, query_rte)
        })
        .report_unwrap();
}

#[pg_guard]
pub(super) unsafe extern "C-unwind" fn set_join_pathlist(
    root: *mut pg_sys::PlannerInfo,
    join_rel: *mut pg_sys::RelOptInfo,
    outer_rel: *mut pg_sys::RelOptInfo,
    inner_rel: *mut pg_sys::RelOptInfo,
    join_type: pg_sys::JoinType::Type,
    extra: *mut pg_sys::JoinPathExtraData,
) {
    if let Some(Some(previous)) = PREV_SET_JOIN_PATHLIST.get() {
        unsafe { previous(root, join_rel, outer_rel, inner_rel, join_type, extra) };
    }
    unsafe {
        query_host::set_join_pathlist(
            root, join_rel, outer_rel, inner_rel, join_type, extra,
        )
    }
    .report_unwrap();
}

/// Runs PostgreSQL's own join search, then offers query offload the finished
/// join relation.
#[pg_guard]
pub(super) unsafe extern "C-unwind" fn join_search(
    root: *mut pg_sys::PlannerInfo,
    levels_needed: c_int,
    initial_rels: *mut pg_sys::List,
) -> *mut pg_sys::RelOptInfo {
    // SAFETY: the arguments are PostgreSQL's own for this join problem, and
    // the choice without a predecessor is `make_rel_from_joinlist`'s.
    let join_rel = unsafe {
        if let Some(Some(previous)) = PREV_JOIN_SEARCH.get() {
            previous(root, levels_needed, initial_rels)
        } else if pg_sys::enable_geqo && levels_needed >= pg_sys::geqo_threshold {
            pg_sys::geqo(root, levels_needed, initial_rels)
        } else {
            pg_sys::standard_join_search(root, levels_needed, initial_rels)
        }
    };
    unsafe { query_host::finish_join_search(root, join_rel) }.report_unwrap();
    join_rel
}

#[pg_guard]
pub(super) unsafe extern "C-unwind" fn create_upper_paths(
    root: *mut pg_sys::PlannerInfo,
    stage: pg_sys::UpperRelationKind::Type,
    input_rel: *mut pg_sys::RelOptInfo,
    output_rel: *mut pg_sys::RelOptInfo,
    extra: *mut c_void,
) {
    if let Some(Some(previous)) = PREV_CREATE_UPPER_PATHS.get() {
        // SAFETY: this is the PostgreSQL-provided predecessor hook and the
        // current hook arguments remain live for the duration of the call.
        unsafe { previous(root, stage, input_rel, output_rel, extra) };
    }
    unsafe { route_upper_paths(root, stage, input_rel, output_rel, extra) }
        .report_unwrap();
}

unsafe fn route_upper_paths(
    root: *mut pg_sys::PlannerInfo,
    stage: pg_sys::UpperRelationKind::Type,
    input_rel: *mut pg_sys::RelOptInfo,
    output_rel: *mut pg_sys::RelOptInfo,
    extra: *mut c_void,
) -> Result<(), PgReportError> {
    registry::modify_snapshot().try_for_each(|descriptor| {
        let mut error = CallbackErrorReport::default();
        // SAFETY: registration validated this exact-build callback, and
        // all PostgreSQL pointers are forwarded only synchronously.
        let status = unsafe {
            (descriptor.create_upper_paths)(
                descriptor.context,
                root,
                stage,
                input_rel,
                output_rel,
                extra,
                &mut error,
            )
        };
        // SAFETY: a failed callback populated `error` with text owned by the
        // active PostgreSQL context for this synchronous call.
        unsafe { error.into_result(status, "modify upper-path callback") }
    })?;
    unsafe {
        query_host::create_upper_paths(root, stage, input_rel, output_rel, extra)
    }
}
