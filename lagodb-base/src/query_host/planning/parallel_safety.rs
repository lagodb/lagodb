//! Whether the engine may run an offloaded query in parallel workers.
//!
//! PostgreSQL's `is_parallel_safe` (clauses.c) judges a tree for its own
//! parallel plans, which run below a Gather in the leader's plan. It holds
//! every WindowFunc parallel-restricted because a WindowAgg in a worker
//! would number rows in that worker's arbitrary order. The engine instead
//! computes every WindowFunc of the offloaded query over complete partitions
//! in its own plan, whichever workers scan the input, so a WindowFunc is no
//! hazard to it. Everything else PostgreSQL would evaluate in the engine's
//! workers keeps PostgreSQL's judgement: the walk is
//! `max_parallel_hazard_walker` at the restricted threshold, which still
//! visits a WindowFunc's arguments.
//!
//! A SubLink is likewise the engine's to compute. The walk meets one only
//! in a query level PostgreSQL has not preprocessed in place, a subquery in
//! FROM or a CTE body, and the engine reads such a level only when it
//! computes all of its SubLinks: as joins PostgreSQL pulled up, or as the
//! scalar InitPlans it joins, or as InitPlans PostgreSQL computes for a
//! level the CustomScan omits (`RelationTreePlanner::postgres_init_plans`).
//! Its subquery is walked instead. A CTE or scalar InitPlan whose query the
//! engine computes is walked as the query PostgreSQL planned for it, whether
//! or not PostgreSQL's plan of it stays.
//!
//! A statement PostgreSQL plans without parallel mode is serial for the
//! engine too: `standard_planner` clears `parallelModeOK` for a cursor not
//! declared parallel-safe, a data-modifying statement, a parallel worker's
//! own query, or `max_parallel_workers_per_gather = 0` (planner.c).
//!
//! An InitPlan PostgreSQL computes is no hazard of its own: the leader reads
//! every runtime value, and so runs the InitPlans behind them, while it
//! prepares the engine's plan, before it enters parallel mode to launch the
//! workers, and again on a rescan only after the previous run's workers
//! have finished and parallel mode has ended. A worker receives the values.

use std::ffi::{c_char, c_int, c_void};
use std::ptr;

use pgrx::pg_sys;

pub(super) struct ParallelSafety {
    /// The PARAM_EXEC Params computed before the query runs: those set by
    /// an InitPlan of the query or of an enclosing level, and the output
    /// Params of a SubPlan while its test expression is walked.
    safe_param_ids: Vec<c_int>,
}

impl ParallelSafety {
    /// Whether `root`'s Query, with the subqueries it imports and the CTEs
    /// and InitPlans `computed_plans` names, has nothing restricted to the
    /// leader but the WindowFuncs and SubLinks the engine computes, in a
    /// statement PostgreSQL may run in parallel mode.
    ///
    /// # Safety
    ///
    /// `root` must be a live planner whose Query is planned, and each plan id
    /// one of its statement's subplans.
    pub(super) unsafe fn of_query(
        root: *mut pg_sys::PlannerInfo,
        computed_plans: &[i32],
    ) -> bool {
        let global = unsafe { &*(*root).glob };
        if !global.parallelModeOK {
            return false;
        }
        // PostgreSQL's own shortcut: nothing in the tree is restricted and
        // planning generated no PARAM_EXEC Param.
        if global.maxParallelHazard == pg_sys::PROPARALLEL_SAFE as c_char
            && global.paramExecTypes.is_null()
        {
            return true;
        }
        let root_safe = unsafe { Self::of_level(root) };
        root_safe
            && computed_plans.iter().all(|&plan_id| unsafe {
                Self::of_level(pg_sys::list_nth(global.subroots, plan_id - 1).cast())
            })
    }

    /// Whether `root`'s planned Query is safe, its InitPlans and those of
    /// the levels enclosing it computed before it runs.
    unsafe fn of_level(root: *mut pg_sys::PlannerInfo) -> bool {
        let mut safety = Self {
            safe_param_ids: Vec::new(),
        };
        let mut level = root;
        while !level.is_null() {
            let init_plans = unsafe { (*level).init_plans };
            for index in 0..unsafe { pg_sys::list_length(init_plans) } {
                let plan = unsafe { pg_sys::list_nth(init_plans, index) }
                    .cast::<pg_sys::SubPlan>();
                unsafe { safety.add_params((*plan).setParam) };
            }
            level = unsafe { (*level).parent_root };
        }
        !unsafe {
            Self::hazard_walker(
                (*root).parse.cast(),
                ptr::from_mut(&mut safety).cast(),
            )
        }
    }

    unsafe extern "C-unwind" fn hazard_walker(
        node: *mut pg_sys::Node,
        context: *mut c_void,
    ) -> bool {
        // PostgreSQL calls expression walkers with null for absent expressions.
        if node.is_null() {
            return false;
        }
        // SAFETY: PostgreSQL supplies live nodes and the borrowed state of
        // the synchronous walk `of_query` started.
        unsafe {
            if pg_sys::check_functions_in_node(
                node,
                Some(Self::function_hazard),
                context,
            ) {
                return true;
            }
            match (*node).type_ {
                pg_sys::NodeTag::T_CoerceToDomain
                | pg_sys::NodeTag::T_NextValueExpr => {
                    return true;
                }
                pg_sys::NodeTag::T_RestrictInfo => {
                    return Self::hazard_walker(
                        (*node.cast::<pg_sys::RestrictInfo>()).clause.cast(),
                        context,
                    );
                }
                pg_sys::NodeTag::T_SubPlan => {
                    return Self::subplan_hazard(node.cast(), context);
                }
                pg_sys::NodeTag::T_Param => {
                    let param = &*node.cast::<pg_sys::Param>();
                    let safety = &*context.cast::<Self>();
                    return param.paramkind != pg_sys::ParamKind::PARAM_EXTERN
                        && (param.paramkind != pg_sys::ParamKind::PARAM_EXEC
                            || !safety.safe_param_ids.contains(&param.paramid));
                }
                pg_sys::NodeTag::T_Query => {
                    let query = node.cast::<pg_sys::Query>();
                    // SELECT FOR UPDATE/SHARE is unsafe.
                    if !(*query).rowMarks.is_null() {
                        return true;
                    }
                    return pg_sys::query_tree_walker(
                        query,
                        Some(Self::hazard_walker),
                        context,
                        0,
                    );
                }
                // The engine computes the call or the SubLink; its arguments
                // or its subquery are walked.
                _ => {}
            }
            pg_sys::expression_tree_walker(node, Some(Self::hazard_walker), context)
        }
    }

    /// A SubPlan PostgreSQL evaluates is a hazard unless it is parallel
    /// safe; its output Params are safe within its test expression.
    unsafe fn subplan_hazard(
        subplan: *mut pg_sys::SubPlan,
        context: *mut c_void,
    ) -> bool {
        let subplan = unsafe { &*subplan };
        if !subplan.parallel_safe {
            return true;
        }
        let safety = unsafe { &mut *context.cast::<Self>() };
        let saved = safety.safe_param_ids.len();
        unsafe { safety.add_params(subplan.paramIds) };
        if unsafe { Self::hazard_walker(subplan.testexpr, context) } {
            return true;
        }
        let safety = unsafe { &mut *context.cast::<Self>() };
        safety.safe_param_ids.truncate(saved);
        unsafe { Self::hazard_walker(subplan.args.cast(), context) }
    }

    /// Admit the PARAM_EXEC ids of `params`, an integer List.
    unsafe fn add_params(&mut self, params: *mut pg_sys::List) {
        self.safe_param_ids.extend(
            (0..unsafe { pg_sys::list_length(params) })
                .map(|index| unsafe { pg_sys::list_nth_int(params, index) }),
        );
    }

    unsafe extern "C-unwind" fn function_hazard(
        function: pg_sys::Oid,
        _context: *mut c_void,
    ) -> bool {
        // SAFETY: PostgreSQL passes the OID of a function the node calls.
        unsafe {
            pg_sys::func_parallel(function) != pg_sys::PROPARALLEL_SAFE as c_char
        }
    }
}
