//! Planner state whose `PlannerInfo` field differs across PostgreSQL versions.

#[cfg(feature = "pg18")]
use std::ptr;

use pgrx::pg_sys;

/// A member relation of an appendrel.
#[derive(Clone, Copy)]
pub(super) struct AppendMember {
    pub(super) relid: pg_sys::Index,
    /// Its columns, by the parent's attno (`translated_vars`).
    pub(super) info: *mut pg_sys::AppendRelInfo,
    pub(super) relation: *mut pg_sys::RelOptInfo,
}

pub(super) trait PlannerInfoExt {
    /// Relids of the query's final join. PostgreSQL 16 added outer-join relids
    /// to join relids and names this set `all_query_rels`; before that it is
    /// `all_baserels`, which `make_one_rel` sets before any path hook runs.
    fn final_join_relids(&self) -> pg_sys::Relids;

    /// The preprocessed GROUP BY clauses. Before PostgreSQL 16 the planner
    /// stores them back into `parse->groupClause`.
    ///
    /// # Safety
    ///
    /// `parse` must point to the live Query being planned.
    unsafe fn processed_group_clause(&self) -> *mut pg_sys::List;

    /// The members of appendrel `parent`, each with the RelOptInfo
    /// `expand_appendrel_subquery` built for it, or None if one has none.
    ///
    /// # Safety
    ///
    /// The PlannerInfo must be live, past `add_other_rels_to_query`.
    unsafe fn append_members(
        &self,
        parent: pg_sys::Index,
    ) -> Option<Vec<AppendMember>>;

    /// A grouping expression of the query as its input below the grouping
    /// step reads it. From PostgreSQL 18 an expression above a grouping-set
    /// step is nulled by the query's GROUP RTE (`flatten_group_exprs`), and
    /// the planner removes that mark from the step's input target
    /// (`make_group_input_target`); before, no mark exists.
    ///
    /// # Safety
    ///
    /// `expression` must be a live expression of this planner's query.
    unsafe fn grouping_input(
        &self,
        expression: *mut pg_sys::Expr,
    ) -> *mut pg_sys::Expr;
}

impl PlannerInfoExt for pg_sys::PlannerInfo {
    #[inline]
    fn final_join_relids(&self) -> pg_sys::Relids {
        #[cfg(feature = "pg15")]
        let relids = self.all_baserels;
        #[cfg(any(feature = "pg16", feature = "pg17", feature = "pg18"))]
        let relids = self.all_query_rels;
        relids
    }

    #[inline]
    unsafe fn processed_group_clause(&self) -> *mut pg_sys::List {
        #[cfg(feature = "pg15")]
        let clauses = unsafe { (*self.parse).groupClause };
        #[cfg(any(feature = "pg16", feature = "pg17", feature = "pg18"))]
        let clauses = self.processed_groupClause;
        clauses
    }

    #[cfg(any(feature = "pg15", feature = "pg16", feature = "pg17"))]
    #[inline]
    unsafe fn grouping_input(
        &self,
        expression: *mut pg_sys::Expr,
    ) -> *mut pg_sys::Expr {
        expression
    }

    #[cfg(feature = "pg18")]
    unsafe fn grouping_input(
        &self,
        expression: *mut pg_sys::Expr,
    ) -> *mut pg_sys::Expr {
        let parse = unsafe { &*self.parse };
        if !parse.hasGroupRTE || parse.groupingSets.is_null() {
            return expression;
        }
        unsafe {
            pg_sys::remove_nulling_relids(
                expression.cast(),
                pg_sys::bms_make_singleton(self.group_rtindex),
                ptr::null_mut(),
            )
        }
        .cast()
    }

    unsafe fn append_members(
        &self,
        parent: pg_sys::Index,
    ) -> Option<Vec<AppendMember>> {
        let list = self.append_rel_list;
        let mut members = Vec::new();
        for index in 0..unsafe { pg_sys::list_length(list) } {
            let info = unsafe { pg_sys::list_nth(list, index) }
                .cast::<pg_sys::AppendRelInfo>();
            if unsafe { (*info).parent_relid } != parent {
                continue;
            }
            let relid = unsafe { (*info).child_relid };
            if relid as i32 >= self.simple_rel_array_size {
                return None;
            }
            let relation = unsafe { *self.simple_rel_array.add(relid as usize) };
            if relation.is_null() {
                return None;
            }
            members.push(AppendMember {
                relid,
                info,
                relation,
            });
        }
        Some(members)
    }
}
