//! Shared PostgreSQL relation and expression admission gates.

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
        let relation = unsafe { &*input_rel };
        let range_table_entry_ref = unsafe { &*range_table_entry };
        if relation.reloptkind != pg_sys::RelOptKind::RELOPT_BASEREL
            || unsafe { pg_sys::is_dummy_rel(input_rel) }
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

/// A grouped subquery in FROM that a relation tree imports as an aggregate
/// over the subquery's own relation tree.
#[derive(Clone, Copy)]
pub(super) struct SubqueryRelation {
    pub(super) input_rel: *mut pg_sys::RelOptInfo,
    pub(super) range_table_index: pg_sys::Index,
    /// The PlannerInfo PostgreSQL planned the subquery with
    /// (`set_subquery_pathlist`); every non-dummy subquery relation has one.
    pub(super) subroot: *mut pg_sys::PlannerInfo,
}

impl SubqueryRelation {
    pub(super) unsafe fn inspect(
        input_rel: *mut pg_sys::RelOptInfo,
        range_table_index: pg_sys::Index,
        range_table_entry: *mut pg_sys::RangeTblEntry,
    ) -> Option<Self> {
        let relation = unsafe { &*input_rel };
        let range_table_entry = unsafe { &*range_table_entry };
        // PostgreSQL pushes every restriction it can into the subquery's
        // WHERE or HAVING (`set_subquery_pathlist`); one left on the relation
        // is one it judged unsafe to evaluate below the subquery's output.
        if relation.reloptkind != pg_sys::RelOptKind::RELOPT_BASEREL
            || unsafe { pg_sys::is_dummy_rel(input_rel) }
            || range_table_entry.rtekind != pg_sys::RTEKind::RTE_SUBQUERY
            || range_table_entry.inh
            || !relation.lateral_relids.is_null()
            || !relation.baserestrictinfo.is_null()
            || !QueryShape::new(unsafe { &*(*relation.subroot).parse })
                .supports_aggregate_relation()
        {
            return None;
        }
        Some(Self {
            input_rel,
            range_table_index,
            subroot: relation.subroot,
        })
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

    pub(super) unsafe fn expression_is_safe(
        _root: *mut pg_sys::PlannerInfo,
        expression: *mut pg_sys::Node,
    ) -> bool {
        // PG fallback expressions retain their volatility classification in
        // DataFusion. Parallel admission is decided separately for the whole
        // selected query with PostgreSQL's `is_parallel_safe`, so an unsafe or
        // restricted expression keeps this offload path serial without making
        // the query shape itself unsupported.
        // A raw SubPlan is rejected because it requires PostgreSQL executor
        // state that the query engine does not own. RelationTreePlanner first
        // removes the supported EXISTS/IN shapes and represents them as joins;
        // every other expression entry point retains this rejection gate.
        expression.is_null() || !unsafe { pg_sys::contain_subplans(expression) }
    }

    pub(super) unsafe fn target_list_is_safe(
        root: *mut pg_sys::PlannerInfo,
        target_list: *mut pg_sys::List,
    ) -> bool {
        let count = unsafe { pg_sys::list_length(target_list) };
        (0..count).all(|index| {
            let entry = unsafe { pg_sys::list_nth(target_list, index) }
                .cast::<pg_sys::TargetEntry>();
            unsafe { Self::expression_is_safe(root, (*entry).expr.cast()) }
        })
    }

    pub(super) unsafe fn expression_list_is_safe(
        root: *mut pg_sys::PlannerInfo,
        expressions: *mut pg_sys::List,
    ) -> bool {
        let count = unsafe { pg_sys::list_length(expressions) };
        (0..count).all(|index| {
            let expression = unsafe { pg_sys::list_nth(expressions, index) }
                .cast::<pg_sys::Node>();
            unsafe { Self::expression_is_safe(root, expression) }
        })
    }
}
