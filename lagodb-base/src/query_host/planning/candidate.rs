//! Shared PostgreSQL relation and expression admission gates.

use std::ffi::CStr;
use std::ptr;

use pgrx::pg_sys;

use super::query_shape::QueryShape;

#[derive(Clone, Copy)]
pub(super) struct ScannableRelation {
    pub(super) input_rel: *mut pg_sys::RelOptInfo,
    pub(super) range_table_index: pg_sys::Index,
    pub(super) range_table_entry: *mut pg_sys::RangeTblEntry,
}

impl ScannableRelation {
    pub(super) unsafe fn inspect(
        input_rel: *mut pg_sys::RelOptInfo,
        range_table_index: pg_sys::Index,
        range_table_entry: *mut pg_sys::RangeTblEntry,
        local_relids: *mut pg_sys::Bitmapset,
        runtime_outer_relids: *mut pg_sys::Bitmapset,
    ) -> Option<Self> {
        if unsafe { (*input_rel).reloptkind } != pg_sys::RelOptKind::RELOPT_BASEREL {
            return None;
        }
        unsafe {
            Self::inspect_scan(
                input_rel,
                range_table_index,
                range_table_entry,
                local_relids,
                runtime_outer_relids,
            )
        }
    }

    /// The scan of a UNION ALL leaf PostgreSQL pulled up into a member of
    /// an appendrel (`pull_up_union_leaf_queries`, prepjointree.c).
    pub(super) unsafe fn inspect_append_member(
        input_rel: *mut pg_sys::RelOptInfo,
        range_table_index: pg_sys::Index,
        range_table_entry: *mut pg_sys::RangeTblEntry,
        local_relids: *mut pg_sys::Bitmapset,
    ) -> Option<Self> {
        if unsafe { (*input_rel).reloptkind }
            != pg_sys::RelOptKind::RELOPT_OTHER_MEMBER_REL
        {
            return None;
        }
        unsafe {
            Self::inspect_scan(
                input_rel,
                range_table_index,
                range_table_entry,
                local_relids,
                ptr::null_mut(),
            )
        }
    }

    unsafe fn inspect_scan(
        input_rel: *mut pg_sys::RelOptInfo,
        range_table_index: pg_sys::Index,
        range_table_entry: *mut pg_sys::RangeTblEntry,
        local_relids: *mut pg_sys::Bitmapset,
        runtime_outer_relids: *mut pg_sys::Bitmapset,
    ) -> Option<Self> {
        let relation = unsafe { &*input_rel };
        let range_table_entry_ref = unsafe { &*range_table_entry };
        if unsafe { pg_sys::is_dummy_rel(input_rel) }
            || range_table_entry_ref.rtekind != pg_sys::RTEKind::RTE_RELATION
            || !matches!(
                range_table_entry_ref.relkind as u8,
                pg_sys::RELKIND_RELATION | pg_sys::RELKIND_FOREIGN_TABLE
            )
            || range_table_entry_ref.inh
            || !unsafe {
                Self::lateral_dependencies_are_available(
                    relation.lateral_relids,
                    local_relids,
                    runtime_outer_relids,
                )
            }
            || !range_table_entry_ref.securityQuals.is_null()
            || !range_table_entry_ref.tablesample.is_null()
        {
            return None;
        }
        Some(Self {
            input_rel,
            range_table_index,
            range_table_entry,
        })
    }

    unsafe fn lateral_dependencies_are_available(
        dependencies: *mut pg_sys::Bitmapset,
        local_relids: *mut pg_sys::Bitmapset,
        runtime_outer_relids: *mut pg_sys::Bitmapset,
    ) -> bool {
        let mut member = -1;
        loop {
            member = unsafe { pg_sys::bms_next_member(dependencies, member) };
            if member < 0 {
                return true;
            }
            if !unsafe { pg_sys::bms_is_member(member, local_relids) }
                && !unsafe { pg_sys::bms_is_member(member, runtime_outer_relids) }
            {
                return false;
            }
        }
    }
}

/// The query level a subquery in FROM is.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum DerivedQueryKind {
    /// A query over its own relation tree, through its upper stages.
    Query,
    /// A set operation over its leaf queries.
    SetOperation,
}

/// A subquery in FROM that PostgreSQL plans separately, which a relation
/// tree imports as a derived relation over the subquery's own planner scope.
#[derive(Clone, Copy)]
pub(super) struct SubqueryRelation {
    pub(super) input_rel: *mut pg_sys::RelOptInfo,
    pub(super) range_table_index: pg_sys::Index,
    /// The PlannerInfo PostgreSQL planned the subquery with
    /// (`set_subquery_pathlist`); every non-dummy subquery relation has one.
    pub(super) subroot: *mut pg_sys::PlannerInfo,
    pub(super) kind: DerivedQueryKind,
}

impl SubqueryRelation {
    pub(super) unsafe fn inspect(
        input_rel: *mut pg_sys::RelOptInfo,
        range_table_index: pg_sys::Index,
        range_table_entry: *mut pg_sys::RangeTblEntry,
    ) -> Option<Self> {
        if unsafe { (*input_rel).reloptkind } != pg_sys::RelOptKind::RELOPT_BASEREL {
            return None;
        }
        unsafe {
            Self::inspect_subquery(input_rel, range_table_index, range_table_entry)
        }
    }

    /// A leaf subquery of a flattened UNION ALL appendrel
    /// (`pull_up_simple_union_all`).
    pub(super) unsafe fn inspect_append_member(
        input_rel: *mut pg_sys::RelOptInfo,
        range_table_index: pg_sys::Index,
        range_table_entry: *mut pg_sys::RangeTblEntry,
    ) -> Option<Self> {
        if unsafe { (*input_rel).reloptkind }
            != pg_sys::RelOptKind::RELOPT_OTHER_MEMBER_REL
        {
            return None;
        }
        unsafe {
            Self::inspect_subquery(input_rel, range_table_index, range_table_entry)
        }
    }

    unsafe fn inspect_subquery(
        input_rel: *mut pg_sys::RelOptInfo,
        range_table_index: pg_sys::Index,
        range_table_entry: *mut pg_sys::RangeTblEntry,
    ) -> Option<Self> {
        let relation = unsafe { &*input_rel };
        let range_table_entry = unsafe { &*range_table_entry };
        // PostgreSQL pushes every restriction it can into the subquery's
        // WHERE or HAVING (`set_subquery_pathlist`); one left on the relation
        // is one it judged unsafe to evaluate below the subquery's output,
        // and the relation tree applies it above the derived relation.
        // Every non-dummy RTE_SUBQUERY has a populated `subroot` before
        // `set_subquery_pathlist` returns (`allpaths.c`).
        if unsafe { pg_sys::is_dummy_rel(input_rel) }
            || range_table_entry.rtekind != pg_sys::RTEKind::RTE_SUBQUERY
            || range_table_entry.inh
            || !relation.lateral_relids.is_null()
        {
            return None;
        }
        let parse = unsafe { &*(*relation.subroot).parse };
        if !unsafe { QueryShape::of_level(&*relation.subroot) }
            .supports_derived_query()
        {
            return None;
        }
        let kind = if parse.setOperations.is_null() {
            DerivedQueryKind::Query
        } else {
            DerivedQueryKind::SetOperation
        };
        Some(Self {
            input_rel,
            range_table_index,
            subroot: relation.subroot,
            kind,
        })
    }
}

/// A UNION ALL subquery in FROM that PostgreSQL flattened into an appendrel
/// (`pull_up_simple_union_all`): the relation is the Append of its member
/// relations, each a pulled-up leaf scan, a pulled-up CTE reference or a
/// leaf subquery planned on its own, and has no subroot.
#[derive(Clone, Copy)]
pub(super) struct AppendRelation {
    pub(super) input_rel: *mut pg_sys::RelOptInfo,
    pub(super) range_table_index: pg_sys::Index,
}

impl AppendRelation {
    pub(super) unsafe fn inspect(
        input_rel: *mut pg_sys::RelOptInfo,
        range_table_index: pg_sys::Index,
        range_table_entry: *mut pg_sys::RangeTblEntry,
    ) -> Option<Self> {
        let relation = unsafe { &*input_rel };
        let range_table_entry = unsafe { &*range_table_entry };
        // The parent's restrictions stay on it but are applied by every
        // member, which carries them translated (`set_append_rel_size`,
        // `apply_child_basequals`); the Append above applies none.
        (relation.reloptkind == pg_sys::RelOptKind::RELOPT_BASEREL
            && !unsafe { pg_sys::is_dummy_rel(input_rel) }
            && range_table_entry.rtekind == pg_sys::RTEKind::RTE_SUBQUERY
            && range_table_entry.inh
            && relation.lateral_relids.is_null())
        .then_some(Self {
            input_rel,
            range_table_index,
        })
    }
}

/// A reference in FROM to a CTE PostgreSQL planned once, as an InitPlan of
/// the query level owning its WITH clause (`SS_process_ctes`), read over the
/// CTE's own planner scope. An inlined CTE is a subquery in FROM instead; a
/// recursive or data-modifying one is not read.
#[derive(Clone, Copy)]
pub(super) struct CteRelation {
    pub(super) input_rel: *mut pg_sys::RelOptInfo,
    pub(super) range_table_index: pg_sys::Index,
    pub(super) definition: *mut pg_sys::CommonTableExpr,
    /// The CTE's position in `glob->subplans` and `glob->subroots`, from one.
    pub(super) plan_id: i32,
    /// The PlannerInfo PostgreSQL planned the CTE's query with.
    pub(super) subroot: *mut pg_sys::PlannerInfo,
    /// The query level owning the WITH clause, whose InitPlans hold the
    /// CTE's plan.
    pub(super) owner: *mut pg_sys::PlannerInfo,
}

impl CteRelation {
    /// A reference in FROM of `root`'s query level, a base relation.
    pub(super) unsafe fn inspect(
        root: *mut pg_sys::PlannerInfo,
        input_rel: *mut pg_sys::RelOptInfo,
        range_table_index: pg_sys::Index,
        range_table_entry: *mut pg_sys::RangeTblEntry,
    ) -> Option<Self> {
        if unsafe { (*input_rel).reloptkind } != pg_sys::RelOptKind::RELOPT_BASEREL {
            return None;
        }
        unsafe {
            Self::inspect_reference(
                root,
                input_rel,
                range_table_index,
                range_table_entry,
            )
        }
    }

    /// A reference that is a member of a flattened UNION ALL appendrel: a
    /// leaf whose only FROM item is the CTE and that has no WHERE clause is
    /// pulled up (`is_safe_append_member`, prepjointree.c), leaving the
    /// reference itself as the member, sized and scanned as one in FROM
    /// (`set_rel_size`, allpaths.c).
    pub(super) unsafe fn inspect_append_member(
        root: *mut pg_sys::PlannerInfo,
        input_rel: *mut pg_sys::RelOptInfo,
        range_table_index: pg_sys::Index,
        range_table_entry: *mut pg_sys::RangeTblEntry,
    ) -> Option<Self> {
        if unsafe { (*input_rel).reloptkind }
            != pg_sys::RelOptKind::RELOPT_OTHER_MEMBER_REL
        {
            return None;
        }
        unsafe {
            Self::inspect_reference(
                root,
                input_rel,
                range_table_index,
                range_table_entry,
            )
        }
    }

    /// Resolves the reference as `create_ctescan_plan` (createplan.c) does.
    unsafe fn inspect_reference(
        root: *mut pg_sys::PlannerInfo,
        input_rel: *mut pg_sys::RelOptInfo,
        range_table_index: pg_sys::Index,
        range_table_entry: *mut pg_sys::RangeTblEntry,
    ) -> Option<Self> {
        let relation = unsafe { &*input_rel };
        let range_table_entry = unsafe { &*range_table_entry };
        if unsafe { pg_sys::is_dummy_rel(input_rel) }
            || range_table_entry.rtekind != pg_sys::RTEKind::RTE_CTE
            || range_table_entry.self_reference
            || !relation.lateral_relids.is_null()
        {
            return None;
        }
        // `set_cte_pathlist` (allpaths.c) already found the owning level,
        // the CTE and its plan for this relation, or raised an ERROR.
        let mut owner = root;
        for _ in 0..range_table_entry.ctelevelsup {
            owner = unsafe { (*owner).parent_root };
        }
        let name = unsafe { CStr::from_ptr(range_table_entry.ctename) };
        let ctes = unsafe { (*(*owner).parse).cteList };
        let position = (0..unsafe { pg_sys::list_length(ctes) })
            .find(|&index| {
                let cte = unsafe { pg_sys::list_nth(ctes, index) }
                    .cast::<pg_sys::CommonTableExpr>();
                unsafe { CStr::from_ptr((*cte).ctename) == name }
            })
            .expect("set_cte_pathlist found the CTE of a CTE relation");
        let definition = unsafe { pg_sys::list_nth(ctes, position) }
            .cast::<pg_sys::CommonTableExpr>();
        let plan_id =
            unsafe { pg_sys::list_nth_int((*owner).cte_plan_ids, position) };
        let subroots = unsafe { (*(*root).glob).subroots };
        let query = unsafe { (*definition).ctequery }.cast::<pg_sys::Query>();
        // The engine computes the CTE once, as PostgreSQL does (the tree
        // reads it only when it absorbs every reference), but whole, while
        // a CteScan computes it as its references read and may stop early,
        // so a volatile function would run a different number of times.
        if unsafe { (*definition).cterecursive }
            || unsafe { (*query).commandType } != pg_sys::CmdType::CMD_SELECT
            || unsafe { pg_sys::contain_volatile_functions(query.cast()) }
        {
            return None;
        }
        Some(Self {
            input_rel,
            range_table_index,
            definition,
            plan_id,
            subroot: unsafe { pg_sys::list_nth(subroots, plan_id - 1) }.cast(),
            owner,
        })
    }

    /// How many references PostgreSQL's query tree holds to the CTE.
    pub(super) fn reference_count(&self) -> i32 {
        // SAFETY: `inspect` read the definition from the live query tree,
        // which outlives planning.
        unsafe { (*self.definition).cterefcount }
    }
}

pub(super) struct SingleRelationCandidate;

impl SingleRelationCandidate {
    pub(super) unsafe fn restrictions_are_safe(
        input_rel: *mut pg_sys::RelOptInfo,
    ) -> bool {
        let restrictions = unsafe { (*input_rel).baserestrictinfo };
        let count = unsafe { pg_sys::list_length(restrictions) };
        for index in 0..count {
            let restriction = unsafe { pg_sys::list_nth(restrictions, index) }
                .cast::<pg_sys::RestrictInfo>();
            if unsafe { (*restriction).pseudoconstant }
                || !unsafe {
                    pg_sys::restriction_is_securely_promotable(restriction, input_rel)
                }
            {
                return false;
            }
        }
        true
    }

    pub(super) unsafe fn expression_is_safe(expression: *mut pg_sys::Node) -> bool {
        // PG fallback expressions retain their volatility classification in
        // DataFusion. Parallel admission is decided separately for the whole
        // selected query by PostgreSQL's parallel-hazard rules
        // (`ParallelSafety`), so an unsafe or restricted expression keeps
        // this offload path serial without making the query shape itself
        // unsupported.
        // A raw SubPlan is rejected because it requires PostgreSQL executor
        // state that the query engine does not own. RelationTreePlanner first
        // removes the supported EXISTS/IN shapes and represents them as joins;
        // every other expression entry point retains this rejection gate.
        expression.is_null() || !unsafe { pg_sys::contain_subplans(expression) }
    }

    pub(super) unsafe fn target_list_is_safe(target_list: *mut pg_sys::List) -> bool {
        let count = unsafe { pg_sys::list_length(target_list) };
        (0..count).all(|index| {
            let entry = unsafe { pg_sys::list_nth(target_list, index) }
                .cast::<pg_sys::TargetEntry>();
            unsafe { Self::expression_is_safe((*entry).expr.cast()) }
        })
    }

    pub(super) unsafe fn expression_list_is_safe(
        expressions: *mut pg_sys::List,
    ) -> bool {
        let count = unsafe { pg_sys::list_length(expressions) };
        (0..count).all(|index| {
            let expression = unsafe { pg_sys::list_nth(expressions, index) }
                .cast::<pg_sys::Node>();
            unsafe { Self::expression_is_safe(expression) }
        })
    }
}
