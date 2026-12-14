//! InitPlans of the query levels a relation tree imports.
//!
//! An uncorrelated scalar SubLink becomes an InitPlan of its query level
//! (`build_subplan`, subselect.c): PostgreSQL computes it once per scan of
//! the level and the level reads its PARAM_EXEC. The CustomScan reads such a
//! value as a runtime value, which PostgreSQL computes when the InitPlan is
//! attached at or above the CustomScan:
//!
//! - The fragment's own level keeps its InitPlans, attached to its topmost
//!   plan node (`SS_attach_initplans`).
//! - A level the CustomScan omits, a subquery in FROM it covers, the body
//!   of a CTE or InitPlan whose plan it drops or the subquery of a SubPlan
//!   it lifts, whose plan it consumes (`consumed_plans`), hands its
//!   InitPlans to the CustomScan's level, as `set_plan_references` hands a
//!   removed level's InitPlans to the plan replacing it
//!   (`clean_up_removed_plan_level`). Its CTEs the tree does not read move
//!   with them, so a CTE scan in a moved InitPlan still finds its CTE. The
//!   paths the CustomScan replaces carried their cost only for a subquery in
//!   FROM, whose paths include its level's InitPlans
//!   (`SS_charge_for_initplans`); a SubPlan, CTE or InitPlan of the
//!   fragment's level is charged to every path of the level alike, with the
//!   InitPlans below it.
//! - A level read without a correlation, a correlated SubPlan's subquery the
//!   tree decorrelates or a level below it, may read the Params the removed
//!   correlation leaves without a setter, an InitPlan of it as well
//!   (`RelationTreePlanner::reads_removed_correlation`). PostgreSQL could
//!   not compute such an InitPlan for the CustomScan, so the tree computes
//!   every InitPlan of the level, its lowering declining a read of those
//!   Params, or declines (`RelationTreePlanner::postgres_init_plans`). A CTE
//!   body is a level below the one owning its WITH clause, wherever the CTE
//!   is read (`cte`).
//!
//! The tree computes a scalar InitPlan only its level's HAVING reads as a
//! scalar subquery of the HAVING (`ScalarSubquery`): the engine runs it once,
//! before the rows the HAVING filters, and the HAVING reads its value as a
//! constant, as PostgreSQL reads the InitPlan's PARAM_EXEC. Its shape proves
//! it returns exactly one row: an aggregate without groups or HAVING, or a
//! plain read of one such relation. In a level read without a correlation it
//! computes every one it can. In any other level it does so only when the
//! InitPlan reads a CTE of the query: the tree absorbs every reference to
//! its CTEs, so it would otherwise decline.
//!
//! An InitPlan the tree computes is consumed with the CustomScan, as an
//! absorbed CTE is (`consumed_plans`).

use std::ffi::{CStr, c_int, c_void};

use pgrx::pg_sys;

use super::RelationTreePlanner;
use super::node::RelationNode;
use super::subquery::{DerivedEstimate, DerivedExit};
use crate::query_host::planning::expression::OutputValue;
use crate::query_host::planning::planned_query::PostgresInitPlans;
use crate::query_host::planning::query_shape::QueryShape;

/// An InitPlan's planned query, proved to return one row.
struct OneRowInitPlan {
    plan_id: i32,
    plan: *mut pg_sys::Plan,
    subroot: *mut pg_sys::PlannerInfo,
    /// Its one target.
    target: *mut pg_sys::Expr,
}

impl OneRowInitPlan {
    fn query(&self) -> *mut pg_sys::Query {
        unsafe { (*self.subroot).parse }
    }
}

/// A scalar InitPlan the tree computes for a HAVING.
pub(super) struct HavingInitPlan {
    /// PostgreSQL's plan id of the InitPlan.
    pub(super) plan_id: i32,
    /// The subquery's relation, of one row.
    pub(super) node: RelationNode,
    /// The PARAM_EXEC the HAVING reads its value as.
    pub(super) parameter: *mut pg_sys::Expr,
    pub(super) value: OutputValue,
}

impl RelationTreePlanner {
    /// Record every `PARAM_EXEC` id set by a provably uncorrelated non-CTE
    /// InitPlan visible to `level` and its enclosing query levels.
    ///
    /// PostgreSQL allows an indirectly correlated subquery (referencing an
    /// ancestor above its immediate parent) to become an `InitPlan`
    /// (`build_subplan`, subselect.c). While a subquery is planned, every
    /// outer-row reference from it or its descendants is recorded in the
    /// owning ancestor's `plan_params`, and recursive CTE worktables carry
    /// `wt_param_id >= 0` (`SS_identify_outer_params`, subselect.c). An
    /// InitPlan of `level` is therefore provably uncorrelated when `level` is
    /// not below a removed correlation, has no worktable parameter, and no
    /// strict ancestor above it has `plan_params` or a worktable parameter.
    pub(super) unsafe fn register_uncorrelated_init_plans(
        &mut self,
        mut level: *mut pg_sys::PlannerInfo,
    ) {
        while !level.is_null() {
            let init_plans = unsafe { (*level).init_plans };
            if !init_plans.is_null()
                && unsafe { self.is_uncorrelated_initplan_level(level) }
            {
                for index in 0..unsafe { pg_sys::list_length(init_plans) } {
                    let subplan = unsafe {
                        &*pg_sys::list_nth(init_plans, index)
                            .cast::<pg_sys::SubPlan>()
                    };
                    if !subplan.parParam.is_null()
                        || subplan.subLinkType == pg_sys::SubLinkType::CTE_SUBLINK
                    {
                        continue;
                    }
                    let set_params = subplan.setParam;
                    for param_index in 0..unsafe { pg_sys::list_length(set_params) } {
                        let param_id =
                            unsafe { pg_sys::list_nth_int(set_params, param_index) };
                        self.expressions
                            .add_uncorrelated_initplan_parameter(param_id);
                    }
                }
            }
            level = unsafe { (*level).parent_root };
        }
    }

    unsafe fn is_uncorrelated_initplan_level(
        &self,
        level: *mut pg_sys::PlannerInfo,
    ) -> bool {
        if self.reads_removed_correlation(level)
            || unsafe { (*level).wt_param_id } >= 0
        {
            return false;
        }
        let mut ancestor = unsafe { (*level).parent_root };
        while !ancestor.is_null() {
            let planner = unsafe { &*ancestor };
            if !planner.plan_params.is_null() || planner.wt_param_id >= 0 {
                return false;
            }
            ancestor = planner.parent_root;
        }
        true
    }

    /// The scalar InitPlans of `root`'s level its HAVING alone reads that
    /// the tree computes (see the module), each built as one row. `None`
    /// when one the tree computes cannot be built; one it leaves is
    /// PostgreSQL's (`postgres_init_plans`).
    pub(super) unsafe fn build_having_init_plans(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
    ) -> Option<Vec<HavingInitPlan>> {
        let parse = unsafe { &*(*root).parse };
        let read = unsafe { pg_sys::pull_paramids(parse.havingQual.cast()) };
        if read.is_null() {
            return Some(Vec::new());
        }
        // Values below the grouping read PostgreSQL's parameter.
        let below = unsafe { Self::parameters_below_having(parse) };
        // A level read without a correlation computes every one it can (see
        // the module); any other leaves the rest to PostgreSQL.
        let decorrelated = self.reads_removed_correlation(root);
        let mut plans = Vec::new();
        for subplan in unsafe { Self::list_expressions((*root).init_plans) } {
            let subplan = subplan.cast::<pg_sys::SubPlan>();
            let Some(parameter) = (unsafe { Self::scalar_parameter(subplan) }) else {
                continue;
            };
            if !unsafe { pg_sys::bms_is_member(parameter, read) }
                || unsafe { pg_sys::bms_is_member(parameter, below) }
            {
                continue;
            }
            let Some(one_row) = (unsafe { Self::one_row_init_plan(root, subplan) })
            else {
                continue;
            };
            if !decorrelated && !unsafe { Self::reads_outer_cte(one_row.query()) } {
                continue;
            }
            plans.push(unsafe {
                self.build_having_init_plan(one_row, subplan, parameter)
            }?);
            // The HAVING reads the value as the output its Param resolves
            // to; any other form of the Param, such as one under a
            // RelabelType, must not read PostgreSQL's dropped parameter.
            self.expressions.add_unset_parameter(parameter);
        }
        Some(plans)
    }

    /// The InitPlans PostgreSQL computes for the levels the CustomScan
    /// omits: every one whose plan it keeps, given the `consumed_plans` it
    /// drops (see the module). `None` when a level read without a
    /// correlation has an InitPlan the tree does not compute.
    pub(super) unsafe fn postgres_init_plans(
        &self,
        consumed_plans: &[i32],
    ) -> Option<PostgresInitPlans> {
        let mut subplans = Vec::new();
        let mut cost = 0.0;
        for scope in self.scopes.iter().skip(1) {
            if self.reads_removed_correlation(scope.root) {
                if !unsafe { self.computes_init_plans(scope.root) } {
                    return None;
                }
                continue;
            }
            let charged = unsafe { self.charged_to_replaced_paths(scope.root) };
            for subplan in unsafe { Self::list_expressions((*scope.root).init_plans) }
            {
                let subplan = subplan.cast::<pg_sys::SubPlan>();
                let subplan_ref = unsafe { &*subplan };
                if consumed_plans.contains(&subplan_ref.plan_id) {
                    continue;
                }
                if charged {
                    cost += subplan_ref.startup_cost + subplan_ref.per_call_cost;
                }
                subplans.push(subplan);
            }
        }
        Some(PostgresInitPlans {
            subplans: subplans.into_boxed_slice(),
            cost,
        })
    }

    /// Whether the tree computes every InitPlan of `root`'s level other than
    /// its CTEs, which the tree reads from its own definitions.
    unsafe fn computes_init_plans(&self, root: *mut pg_sys::PlannerInfo) -> bool {
        unsafe { Self::list_expressions((*root).init_plans) }
            .into_iter()
            .all(|subplan| {
                let subplan = unsafe { &*subplan.cast::<pg_sys::SubPlan>() };
                subplan.subLinkType == pg_sys::SubLinkType::CTE_SUBLINK
                    || self.init_plans.contains(&subplan.plan_id)
            })
    }

    /// Whether the paths the CustomScan replaces carried the InitPlans of
    /// `level`: it is, or is planned below, a subquery in FROM of the
    /// fragment's level, whose paths include everything below it. The plan
    /// of a SubPlan, CTE or InitPlan of the fragment's level
    /// (`glob->subroots`) is charged to every path of the level alike.
    unsafe fn charged_to_replaced_paths(
        &self,
        mut level: *mut pg_sys::PlannerInfo,
    ) -> bool {
        let fragment = self.scopes[0].root;
        let subroots = unsafe { (*(*fragment).glob).subroots };
        loop {
            let parent = unsafe { (*level).parent_root };
            if parent.is_null() {
                return false;
            }
            if parent == fragment {
                return !unsafe { pg_sys::list_member_ptr(subroots, level.cast()) };
            }
            level = parent;
        }
    }

    /// `subplan`'s planned query when the tree can compute it as one row,
    /// before the tree imports anything of it.
    unsafe fn one_row_init_plan(
        root: *mut pg_sys::PlannerInfo,
        subplan: *mut pg_sys::SubPlan,
    ) -> Option<OneRowInitPlan> {
        let plan_id = unsafe { (*subplan).plan_id };
        let global = unsafe { &*(*root).glob };
        if plan_id <= 0 || plan_id > unsafe { pg_sys::list_length(global.subplans) } {
            return None;
        }
        let plan = unsafe { pg_sys::list_nth(global.subplans, plan_id - 1) }
            .cast::<pg_sys::Plan>();
        let subroot = unsafe { pg_sys::list_nth(global.subroots, plan_id - 1) }
            .cast::<pg_sys::PlannerInfo>();
        if plan.is_null() || subroot.is_null() {
            return None;
        }
        let query = unsafe { (*subroot).parse };
        // PostgreSQL evaluates the InitPlan only when a HAVING reads it, and
        // where it keeps the plan, again: a volatile query would run when it
        // does not, or twice.
        if !unsafe { QueryShape::of_level(&*subroot) }.supports_derived_query()
            || unsafe { pg_sys::contain_volatile_functions(query.cast()) }
            || !unsafe {
                Self::returns_one_row(query, &Self::enclosing_queries(subroot))
            }
        {
            return None;
        }
        Some(OneRowInitPlan {
            plan_id,
            plan,
            subroot,
            target: unsafe { Self::scalar_target(subroot) }?,
        })
    }

    unsafe fn build_having_init_plan(
        &mut self,
        one_row: OneRowInitPlan,
        subplan: *mut pg_sys::SubPlan,
        parameter: c_int,
    ) -> Option<HavingInitPlan> {
        let OneRowInitPlan {
            plan_id,
            plan,
            subroot,
            target,
        } = one_row;
        let estimate = DerivedEstimate {
            rows: unsafe { (*plan).plan_rows },
            width: unsafe { (*plan).plan_width },
        };
        let (node, mut outputs) = unsafe {
            self.build_upper_relation(
                subroot,
                &[(1, target)],
                DerivedExit::WhenComputed,
                estimate,
                false,
            )
        }?;
        let (_, value) = outputs.pop()?;
        Some(HavingInitPlan {
            plan_id,
            node,
            parameter: unsafe { Self::make_parameter(subplan, parameter) },
            value,
        })
    }

    /// The parameter a scalar InitPlan sets: one EXPR_SUBLINK value, read by
    /// its level as `$n`.
    unsafe fn scalar_parameter(subplan: *mut pg_sys::SubPlan) -> Option<c_int> {
        let subplan = unsafe { &*subplan };
        if subplan.xpr.type_ != pg_sys::NodeTag::T_SubPlan
            || subplan.subLinkType != pg_sys::SubLinkType::EXPR_SUBLINK
            || !subplan.parParam.is_null()
            || !subplan.args.is_null()
            || unsafe { pg_sys::list_length(subplan.setParam) } != 1
        {
            return None;
        }
        Some(unsafe { pg_sys::list_nth_int(subplan.setParam, 0) })
    }

    /// The PARAM_EXEC ids read below the level's HAVING: in its relation
    /// tree, its targets and its Aggrefs' arguments.
    unsafe fn parameters_below_having(
        parse: &pg_sys::Query,
    ) -> *mut pg_sys::Bitmapset {
        let aggregates = unsafe {
            pg_sys::pull_var_clause(
                parse.havingQual,
                (pg_sys::PVC_INCLUDE_AGGREGATES | pg_sys::PVC_RECURSE_PLACEHOLDERS)
                    as c_int,
            )
        };
        let mut below = unsafe { pg_sys::pull_paramids(parse.jointree.cast()) };
        for expression in [parse.targetList.cast(), aggregates.cast()] {
            below = unsafe {
                pg_sys::bms_add_members(below, pg_sys::pull_paramids(expression))
            };
        }
        below
    }

    /// The Param a level reads `subplan`'s value as (`generate_new_exec_param`
    /// in `build_subplan`), matched by `equal`, which ignores its location.
    unsafe fn make_parameter(
        subplan: *mut pg_sys::SubPlan,
        parameter: c_int,
    ) -> *mut pg_sys::Expr {
        let subplan = unsafe { &*subplan };
        let node = unsafe {
            pg_sys::palloc0(size_of::<pg_sys::Param>()).cast::<pg_sys::Param>()
        };
        unsafe {
            (*node).xpr.type_ = pg_sys::NodeTag::T_Param;
            (*node).paramkind = pg_sys::ParamKind::PARAM_EXEC;
            (*node).paramid = parameter;
            (*node).paramtype = subplan.firstColType;
            (*node).paramtypmod = subplan.firstColTypmod;
            (*node).paramcollid = subplan.firstColCollation;
            (*node).location = -1;
        }
        node.cast()
    }

    /// The queries enclosing `root`'s, outermost first, against which its
    /// CTE references resolve (`ctelevelsup`).
    unsafe fn enclosing_queries(
        root: *mut pg_sys::PlannerInfo,
    ) -> Vec<*mut pg_sys::Query> {
        let mut queries = Vec::new();
        let mut level = unsafe { (*root).parent_root };
        while !level.is_null() {
            queries.push(unsafe { (*level).parse });
            level = unsafe { (*level).parent_root };
        }
        queries.reverse();
        queries
    }

    /// Whether `query` reads a CTE defined above it, as PostgreSQL's
    /// `contain_outer_selfref` finds an outer self-reference (subselect.c).
    pub(super) unsafe fn reads_outer_cte(query: *mut pg_sys::Query) -> bool {
        let mut depth: pg_sys::Index = 0;
        unsafe { Self::outer_cte_walker(query.cast(), (&raw mut depth).cast()) }
    }

    unsafe extern "C-unwind" fn outer_cte_walker(
        node: *mut pg_sys::Node,
        context: *mut c_void,
    ) -> bool {
        if node.is_null() {
            return false;
        }
        let depth = context.cast::<pg_sys::Index>();
        unsafe {
            match (*node).type_ {
                pg_sys::NodeTag::T_RangeTblEntry => {
                    let entry = &*node.cast::<pg_sys::RangeTblEntry>();
                    // Returning false lets range_table_walker continue.
                    entry.rtekind == pg_sys::RTEKind::RTE_CTE
                        && entry.ctelevelsup >= *depth
                }
                pg_sys::NodeTag::T_Query => {
                    *depth += 1;
                    let found = pg_sys::query_tree_walker(
                        node.cast(),
                        Some(Self::outer_cte_walker),
                        context,
                        pg_sys::QTW_EXAMINE_RTES_BEFORE as c_int,
                    );
                    *depth -= 1;
                    found
                }
                _ => pg_sys::expression_tree_walker(
                    node,
                    Some(Self::outer_cte_walker),
                    context,
                ),
            }
        }
    }

    /// Whether `query` returns exactly one row: an aggregate without groups,
    /// HAVING or LIMIT, or a read of one relation that does, with no
    /// condition. `enclosing` are the queries around it, outermost first.
    unsafe fn returns_one_row(
        query: *mut pg_sys::Query,
        enclosing: &[*mut pg_sys::Query],
    ) -> bool {
        let parse = unsafe { &*query };
        let shape = QueryShape::new(parse);
        if !shape.supports_derived_query()
            || !parse.setOperations.is_null()
            || parse.hasWindowFuncs
            || !parse.groupClause.is_null()
            || !parse.groupingSets.is_null()
            || !parse.havingQual.is_null()
        {
            return false;
        }
        if parse.hasAggs {
            return true;
        }
        let jointree = unsafe { &*parse.jointree };
        if !jointree.quals.is_null()
            || unsafe { pg_sys::list_length(jointree.fromlist) } != 1
        {
            return false;
        }
        let item =
            unsafe { pg_sys::list_nth(jointree.fromlist, 0) }.cast::<pg_sys::Node>();
        if unsafe { (*item).type_ } != pg_sys::NodeTag::T_RangeTblRef {
            return false;
        }
        let index = unsafe { (*item.cast::<pg_sys::RangeTblRef>()).rtindex };
        let entry = unsafe { pg_sys::list_nth(parse.rtable, index - 1) }
            .cast::<pg_sys::RangeTblEntry>();
        let entry = unsafe { &*entry };
        let mut levels = enclosing.to_vec();
        levels.push(query);
        match entry.rtekind {
            pg_sys::RTEKind::RTE_SUBQUERY => unsafe {
                Self::returns_one_row(entry.subquery, &levels)
            },
            pg_sys::RTEKind::RTE_CTE if !entry.self_reference => {
                let Some(owner) =
                    levels.len().checked_sub(1 + entry.ctelevelsup as usize)
                else {
                    return false;
                };
                let name = unsafe { CStr::from_ptr(entry.ctename) };
                let ctes = unsafe { (*levels[owner]).cteList };
                let definition = unsafe { Self::list_expressions(ctes) }
                    .into_iter()
                    .map(|cte| cte.cast::<pg_sys::CommonTableExpr>())
                    .find(|&cte| unsafe { CStr::from_ptr((*cte).ctename) } == name);
                definition.is_some_and(|cte| unsafe {
                    !(*cte).cterecursive
                        && Self::returns_one_row(
                            (*cte).ctequery.cast(),
                            &levels[..=owner],
                        )
                })
            }
            _ => false,
        }
    }
}
