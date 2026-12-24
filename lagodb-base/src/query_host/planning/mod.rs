//! Query-offload recognition and CustomPath materialization.

use std::ffi::c_void;

mod aggregate_stage;
mod candidate;
mod custom_path;
mod derived_relation_candidate;
mod expression;
mod join_candidate;
mod level_output;
mod materialize;
mod parallel_safety;
mod path_installation;
mod path_private;
mod planned_query;
mod planner_info;
mod provider_scan_planner;
mod query_ordering;
mod query_shape;
mod relation_plan;
mod relation_tree;
mod subplan_candidate;
mod table_scan_filter;
mod upper_candidate;
mod upper_catalog;
mod upper_plan;
mod window_input;
mod window_slot_labels;
mod window_stage;

use pgrx::pg_sys;

use super::error::QueryHostError;

pub(super) use materialize::plan_custom_path;
pub(super) use window_slot_labels::WindowSlotLabels;

pub(super) unsafe fn set_rel_pathlist(
    root: *mut pg_sys::PlannerInfo,
    relation: *mut pg_sys::RelOptInfo,
    rti: pg_sys::Index,
    rte: *mut pg_sys::RangeTblEntry,
) -> Result<(), QueryHostError> {
    if let Some(candidate) = unsafe {
        subplan_candidate::SubPlanCandidate::inspect(root, relation, rti, rte)
    } {
        return unsafe { candidate.plan() };
    }
    if let Some(candidate) = unsafe {
        derived_relation_candidate::DerivedRelationCandidate::inspect(
            root, relation, rte,
        )
    } {
        return unsafe { candidate.plan() };
    }
    Ok(())
}

/// Add the query-offload path of the join relation PostgreSQL's join search
/// returned, when it is the level's final one.
pub(super) unsafe fn finish_join_search(
    root: *mut pg_sys::PlannerInfo,
    join_rel: *mut pg_sys::RelOptInfo,
) -> Result<(), QueryHostError> {
    let Some(candidate) = (unsafe {
        join_candidate::JoinCandidate::for_final_relation(root, join_rel)
    }) else {
        return Ok(());
    };
    unsafe { candidate.plan() }?;
    // The search recorded the relation's cheapest paths, which add_path()
    // frees when the new path displaces them.
    unsafe { pg_sys::set_cheapest(join_rel) };
    Ok(())
}

pub(super) unsafe fn set_join_pathlist(
    root: *mut pg_sys::PlannerInfo,
    join_rel: *mut pg_sys::RelOptInfo,
    outer_rel: *mut pg_sys::RelOptInfo,
    inner_rel: *mut pg_sys::RelOptInfo,
    join_type: pg_sys::JoinType::Type,
    extra: *mut pg_sys::JoinPathExtraData,
) -> Result<(), QueryHostError> {
    let Some(candidate) = (unsafe {
        join_candidate::JoinCandidate::for_lateral_pair(
            root, join_rel, outer_rel, inner_rel, join_type, extra,
        )
    }) else {
        return Ok(());
    };
    unsafe { candidate.plan() }
}

pub(super) unsafe fn create_upper_paths(
    root: *mut pg_sys::PlannerInfo,
    stage: pg_sys::UpperRelationKind::Type,
    _input_rel: *mut pg_sys::RelOptInfo,
    output_rel: *mut pg_sys::RelOptInfo,
    extra: *mut c_void,
) -> Result<(), QueryHostError> {
    if unsafe { upper_candidate::UpperCandidate::install(root, stage, output_rel) }? {
        return Ok(());
    }
    let _ =
        unsafe { upper_plan::UpperPlanCandidate::install(stage, output_rel, extra) }?;
    Ok(())
}
