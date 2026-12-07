//! Construction of PostgreSQL CustomPath and CustomScan nodes.

#[cfg(feature = "pg18")]
use std::ffi::c_int;
use std::ffi::c_void;
use std::mem::size_of;
use std::ptr;

use lagodb_core::expr::pg::expr_list;
use lagodb_query::plan::PlanCost;
use pgrx::{pg_guard, pg_sys};

use super::super::error::QueryHostError;
use super::super::methods;
use super::path_private::QueryPathPrivate;
use super::planner_info::PlannerInfoExt;

/// PostgreSQL path-ranking fields that changed together in PG18.
#[derive(Clone, Copy)]
pub(super) struct PathRankingCost {
    plan: PlanCost,
    #[cfg(feature = "pg18")]
    disabled_nodes: c_int,
}

impl PathRankingCost {
    pub(super) fn new(plan: PlanCost) -> Self {
        Self {
            plan,
            #[cfg(feature = "pg18")]
            disabled_nodes: 0,
        }
    }

    #[cfg(any(feature = "pg15", feature = "pg16", feature = "pg17"))]
    fn replacing(plan: PlanCost, _old_path: &pg_sys::Path) -> Self {
        Self { plan }
    }

    #[cfg(feature = "pg18")]
    fn replacing(plan: PlanCost, old_path: &pg_sys::Path) -> Self {
        Self {
            plan,
            disabled_nodes: old_path.disabled_nodes,
        }
    }

    fn apply(self, path: &mut pg_sys::Path) {
        path.startup_cost = self.plan.startup();
        path.total_cost = self.plan.total();
        #[cfg(feature = "pg18")]
        {
            path.disabled_nodes = self.disabled_nodes;
        }
    }
}

pub(super) unsafe fn add_path(
    output_rel: *mut pg_sys::RelOptInfo,
    path_target: *mut pg_sys::PathTarget,
    path_private: *mut pg_sys::List,
    ranking_cost: PathRankingCost,
    rows: f64,
    parameter_info: *mut pg_sys::ParamPathInfo,
    pathkeys: *mut pg_sys::List,
) {
    let custom_path = unsafe {
        pg_sys::palloc0(size_of::<pg_sys::CustomPath>()).cast::<pg_sys::CustomPath>()
    };
    unsafe {
        let path = &mut (*custom_path).path;
        path.type_ = pg_sys::NodeTag::T_CustomPath;
        path.pathtype = pg_sys::NodeTag::T_CustomScan;
        path.parent = output_rel;
        path.pathtarget = path_target;
        path.param_info = parameter_info;
        path.parallel_aware = false;
        // This is part of the expression-safety contract: parallel-unsafe PG
        // fallback expressions execute only in the leader's serial plan.
        path.parallel_safe = false;
        path.parallel_workers = 0;
        path.rows = rows;
        ranking_cost.apply(path);
        path.pathkeys = pathkeys;

        // The encoded query fixes both its tuple layout and the corresponding
        // PostgreSQL scan expressions.  PostgreSQL must therefore place a
        // ProjectionPath above this path when it needs a different target,
        // rather than mutating the CustomPath target in place.
        (*custom_path).flags = 0;
        (*custom_path).custom_paths = ptr::null_mut();
        #[cfg(any(feature = "pg17", feature = "pg18"))]
        {
            (*custom_path).custom_restrictinfo = ptr::null_mut();
        }
        (*custom_path).custom_private = path_private;
        (*custom_path).methods = methods::tables().path();
        pg_sys::add_path(output_rel, path);
    }
}

/// Replace one PostgreSQL wrapper path whose semantics have been absorbed by
/// the query IR. Other competing paths remain untouched and `add_path` still
/// performs PostgreSQL's normal dominance tournament.
pub(super) unsafe fn replace_path(
    output_rel: *mut pg_sys::RelOptInfo,
    old_index: i32,
    path_private: *mut pg_sys::List,
    cost: PlanCost,
) {
    let old_path = unsafe { pg_sys::list_nth((*output_rel).pathlist, old_index) };
    let old_path_fields = unsafe { &*old_path.cast::<pg_sys::Path>() };
    let path_target = old_path_fields.pathtarget;
    let rows = old_path_fields.rows;
    let parameter_info = old_path_fields.param_info;
    let pathkeys = old_path_fields.pathkeys;
    let ranking_cost = PathRankingCost::replacing(cost, old_path_fields);
    unsafe {
        (*output_rel).pathlist =
            pg_sys::list_delete_nth_cell((*output_rel).pathlist, old_index);
        pg_sys::pfree(old_path);
        add_path(
            output_rel,
            path_target,
            path_private,
            ranking_cost,
            rows,
            parameter_info,
            pathkeys,
        );
    }
}

#[pg_guard]
pub(in crate::query_host) unsafe extern "C-unwind" fn plan_custom_path(
    root: *mut pg_sys::PlannerInfo,
    rel: *mut pg_sys::RelOptInfo,
    best_path: *mut pg_sys::CustomPath,
    target_list: *mut pg_sys::List,
    _clauses: *mut pg_sys::List,
    _custom_plans: *mut pg_sys::List,
) -> *mut pg_sys::Plan {
    match unsafe { materialize_plan(root, rel, best_path, target_list) } {
        Ok(plan) => plan,
        Err(error) => error.into_report().report(),
    }
}

unsafe fn materialize_plan(
    root: *mut pg_sys::PlannerInfo,
    rel: *mut pg_sys::RelOptInfo,
    best_path: *mut pg_sys::CustomPath,
    target_list: *mut pg_sys::List,
) -> Result<*mut pg_sys::Plan, QueryHostError> {
    let path = unsafe { QueryPathPrivate::decode(&*(*best_path).custom_private) }?;
    // The scan tuple carries the tuple-layout slots; PostgreSQL projects the
    // target list over them (`set_customscan_references`).
    let scan_target_list =
        unsafe { build_scan_target_list(path.scan_target_exprs())? };
    // custom_exprs holds exactly the runtime-value bindings in layout order.
    let custom_exprs = expr_list(path.runtime_exprs().iter().map(|&expression| {
        unsafe { pg_sys::copyObjectImpl(expression.cast::<c_void>()) }
            .cast::<pg_sys::Expr>()
    }));
    // The engine payload is already the complete executor plan data. PostgreSQL
    // setrefs adjusts custom_exprs and custom_scan_tlist, never custom_private.
    let custom_private = path.selected_plan_data();
    let custom_scan = unsafe {
        pg_sys::palloc0(size_of::<pg_sys::CustomScan>()).cast::<pg_sys::CustomScan>()
    };
    unsafe {
        let plan = &mut (*custom_scan).scan.plan;
        plan.type_ = pg_sys::NodeTag::T_CustomScan;
        plan.async_capable = false;
        plan.targetlist = target_list;
        plan.qual = ptr::null_mut();
        plan.lefttree = ptr::null_mut();
        plan.righttree = ptr::null_mut();
        plan.initPlan = ptr::null_mut();
        plan.extParam = ptr::null_mut();
        plan.allParam = ptr::null_mut();

        (*custom_scan).scan.scanrelid = 0;
        (*custom_scan).flags = (*best_path).flags;
        (*custom_scan).custom_plans = ptr::null_mut();
        (*custom_scan).custom_exprs = custom_exprs;
        (*custom_scan).custom_private = custom_private;
        (*custom_scan).custom_scan_tlist = scan_target_list;
        // PostgreSQL owns `custom_relids`: create_customscan_plan assigns it
        // from `best_path->path.parent->relids` after this callback returns.
        (*custom_scan).methods = methods::tables().scan();
    }
    unsafe { CoveredSubqueries::of(root, rel).mark_omitted() };
    let init_plans = path.init_plans();
    unsafe { AbsorbedInitPlans::drop_plans(root, init_plans.absorbed) };
    unsafe { adopt_init_plans(root, init_plans.adopted) };
    Ok(custom_scan.cast())
}

/// The InitPlans PostgreSQL computes for the levels the CustomScan omits
/// (`RelationTreePlanner::postgres_init_plans`) join the InitPlans of its
/// level, which `create_plan` attaches to the level's topmost plan node
/// once this callback returns (`SS_attach_initplans`): at or above the
/// CustomScan, which reads their Params as runtime values. Each one's plan
/// stays a subplan of the statement (`glob->subplans`), finalized and
/// initialized as any other; the omitted level never attaches it.
unsafe fn adopt_init_plans(
    root: *mut pg_sys::PlannerInfo,
    subplans: &[*mut pg_sys::SubPlan],
) {
    for &subplan in subplans {
        unsafe {
            (*root).init_plans = pg_sys::lappend((*root).init_plans, subplan.cast());
        }
    }
}

/// The InitPlans a CustomScan computes for every reader
/// (`RelationTreePlanner::absorbed_init_plans`): the CTEs whose every
/// reference it absorbed and the scalar InitPlans it joins under a HAVING,
/// so that no PostgreSQL plan reads their plans any more.
///
/// `set_plan_references` drops an AlternativeSubPlan's unused plan by
/// emptying its `glob->subplans` entry; the subroot's range table is still
/// flattened (`add_rtes_to_flat_rtable`), so its relations keep their
/// permission checks, executor locks and plan invalidation, and the executor
/// initializes nothing for it. An absorbed InitPlan is dropped the same way,
/// before its query level attaches its InitPlans (`SS_attach_initplans` at
/// the end of `create_plan`), with the InitPlan removed and its query's
/// subqueries in FROM marked omitted as a covered subquery's are.
struct AbsorbedInitPlans;

impl AbsorbedInitPlans {
    unsafe fn drop_plans(root: *mut pg_sys::PlannerInfo, plan_ids: &[i32]) {
        let global = unsafe { &*(*root).glob };
        for &plan_id in plan_ids {
            let cell = unsafe { pg_sys::list_nth_cell(global.subplans, plan_id - 1) };
            // Another CustomScan of the statement already dropped it.
            if unsafe { (*cell).ptr_value }.is_null() {
                continue;
            }
            unsafe { (*cell).ptr_value = ptr::null_mut() };
            // A CTE or a HAVING's scalar InitPlan belongs to this level or one
            // below (`absorbs_every_cte`); a level below is covered and never
            // attaches its InitPlans.
            unsafe { Self::remove_init_plan(root, plan_id) };
            let subroot = unsafe { pg_sys::list_nth(global.subroots, plan_id - 1) }
                .cast::<pg_sys::PlannerInfo>();
            unsafe { CoveredSubqueries::of_query(subroot).mark_omitted() };
        }
    }

    unsafe fn remove_init_plan(level: *mut pg_sys::PlannerInfo, plan_id: i32) {
        let init_plans = unsafe { (*level).init_plans };
        for index in 0..unsafe { pg_sys::list_length(init_plans) } {
            let subplan = unsafe { pg_sys::list_nth(init_plans, index) }
                .cast::<pg_sys::SubPlan>();
            if unsafe { (*subplan).plan_id } == plan_id {
                unsafe {
                    (*level).init_plans =
                        pg_sys::list_delete_ptr(init_plans, subplan.cast());
                }
                return;
            }
        }
    }
}

/// The subquery relations in FROM a CustomScan covers.
///
/// The CustomScan has no child plans, so its relation tree computes every
/// subquery relation it covers and no SubqueryScan represents one.
/// `set_plan_references` pulls a subquery's range table into the flat range
/// table through its SubqueryScan, or else when the subquery's final relation
/// is dummy, which tells it the subquery was omitted from the plan tree
/// (`add_rtes_to_flat_rtable`, setrefs.c). Marking each covered subquery
/// omitted keeps its relations' permission checks, executor locks and plan
/// invalidation; nested subqueries follow through setrefs' recursion.
struct CoveredSubqueries {
    root: *mut pg_sys::PlannerInfo,
    relids: pg_sys::Relids,
}

impl CoveredSubqueries {
    /// A base or join relation covers its relids; an upper relation, whose
    /// relation tree is the query's final join, covers that join's.
    unsafe fn of(
        root: *mut pg_sys::PlannerInfo,
        rel: *mut pg_sys::RelOptInfo,
    ) -> Self {
        let relids = match unsafe { (*rel).reloptkind } {
            pg_sys::RelOptKind::RELOPT_BASEREL
            | pg_sys::RelOptKind::RELOPT_JOINREL => unsafe { (*rel).relids },
            _ => unsafe { (*root).final_join_relids() },
        };
        Self { root, relids }
    }

    /// Every subquery relation of `root`'s query, whose plan is dropped.
    unsafe fn of_query(root: *mut pg_sys::PlannerInfo) -> Self {
        let size = unsafe { (*root).simple_rel_array_size };
        let relids = if size > 1 {
            unsafe { pg_sys::bms_add_range(ptr::null_mut(), 1, size - 1) }
        } else {
            ptr::null_mut()
        };
        Self { root, relids }
    }

    /// Runs once the CustomScan is complete, at the selected path's
    /// PlanCustomPath, after which only `set_plan_references` reads it.
    ///
    /// A UNION ALL appendrel parent has no subroot; `set_plan_references`
    /// skips it and reads each member RTE on its own, so each member
    /// subquery is marked instead. A pulled-up member is a relation of this
    /// range table already.
    unsafe fn mark_omitted(&self) {
        let planner = unsafe { &*self.root };
        let mut member = -1;
        loop {
            member = unsafe { pg_sys::bms_next_member(self.relids, member) };
            if member < 0 {
                return;
            }
            let relation = unsafe { *planner.simple_rel_array.add(member as usize) };
            // An outer join's relid has no RelOptInfo.
            if relation.is_null()
                || unsafe { (*relation).rtekind } != pg_sys::RTEKind::RTE_SUBQUERY
            {
                continue;
            }
            if unsafe { (*relation).subroot }.is_null() {
                unsafe { self.mark_append_members_omitted(member as pg_sys::Index) };
            } else {
                unsafe { Self::mark_subquery_omitted(relation) };
            }
        }
    }

    unsafe fn mark_append_members_omitted(&self, parent: pg_sys::Index) {
        let members =
            unsafe { (*self.root).append_members(parent) }.unwrap_or_default();
        for member in members {
            // A member never planned has no subroot; `set_plan_references`
            // flattens its RTEs itself.
            if unsafe { (*member.relation).rtekind } == pg_sys::RTEKind::RTE_SUBQUERY
                && !unsafe { (*member.relation).subroot }.is_null()
            {
                unsafe { Self::mark_subquery_omitted(member.relation) };
            }
        }
    }

    unsafe fn mark_subquery_omitted(relation: *mut pg_sys::RelOptInfo) {
        unsafe {
            pg_sys::mark_dummy_rel(pg_sys::fetch_upper_rel(
                (*relation).subroot,
                pg_sys::UpperRelationKind::UPPERREL_FINAL,
                ptr::null_mut(),
            ));
        }
    }
}

unsafe fn build_scan_target_list(
    scan_target_exprs: &[*mut pg_sys::Expr],
) -> Result<*mut pg_sys::List, QueryHostError> {
    let mut scan_target_list = ptr::null_mut();
    for (index, &expression) in scan_target_exprs.iter().enumerate() {
        let resno = pg_sys::AttrNumber::try_from(index + 1).map_err(|_| {
            QueryHostError::invalid_plan(
                "scan target list exceeds the attribute range",
            )
        })?;
        unsafe {
            let expression = pg_sys::copyObjectImpl(expression.cast::<c_void>())
                .cast::<pg_sys::Expr>();
            let target =
                pg_sys::makeTargetEntry(expression, resno, ptr::null_mut(), false);
            scan_target_list =
                pg_sys::lappend(scan_target_list, target.cast::<c_void>());
        }
    }
    Ok(scan_target_list)
}
