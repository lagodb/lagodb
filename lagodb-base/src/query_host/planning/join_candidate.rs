//! PostgreSQL join candidate recognition and path installation.

use std::ptr;

use lagodb_query::plan::JoinType;
use pgrx::pg_sys;

use super::candidate::SingleRelationCandidate;
use super::path_installation::QueryPathInstallation;
use super::planner_info::PlannerInfoExt;
use super::query_ordering::QueryOrdering;
use super::query_shape::QueryShape;
use super::relation_plan::RelationPlanBuilder;
use super::relation_tree::RelationTreePlanner;
use crate::query_host::error::QueryHostError;
use crate::query_host::gucs::QueryOffloadMode;

pub(super) struct JoinCandidate {
    root: *mut pg_sys::PlannerInfo,
    join_rel: *mut pg_sys::RelOptInfo,
    outer_rel: *mut pg_sys::RelOptInfo,
    inner_rel: *mut pg_sys::RelOptInfo,
    join_type: JoinType,
    restrict_list: *mut pg_sys::List,
    parameter_info: *mut pg_sys::ParamPathInfo,
    rows: f64,
}

impl JoinCandidate {
    pub(super) unsafe fn inspect(
        root: *mut pg_sys::PlannerInfo,
        join_rel: *mut pg_sys::RelOptInfo,
        outer_rel: *mut pg_sys::RelOptInfo,
        inner_rel: *mut pg_sys::RelOptInfo,
        join_type: pg_sys::JoinType::Type,
        extra: *mut pg_sys::JoinPathExtraData,
    ) -> Option<Self> {
        if QueryOffloadMode::current() == QueryOffloadMode::Off {
            return None;
        }
        // A nested scope the outer relation tree may import keeps its
        // standard paths: the outer tree rebuilds it from its JoinPaths
        // (`SelectedJoinPath`), and a Force-cost CustomPath here would make
        // add_path() discard the last reconstructible one. That is every
        // uncorrelated scope, and every correlated scope of the shape the
        // outer tree lifts as a SubPlan (`supports_lifted_subquery`). A
        // correlated scope of any other shape, such as one under LIMIT or
        // OFFSET, owns this serial Join CustomPath and rebinds PARAM_EXEC
        // values on each relevant PostgreSQL rescan. The shape does not tell a
        // LATERAL subquery from a SubLink's, and the outer tree imports no
        // LATERAL subquery, so one PostgreSQL did not pull up for another
        // reason (a volatile target, say) also stays PostgreSQL's.
        //
        // TODO(residual-decorrelation): a scope that owns this CustomPath
        // runs once per outer row PostgreSQL's Nested Loop or SubPlan drives,
        // and each changed value prepares the engine plan again
        // (TODO(parameterized-rescan) in `prepared_execution.rs`). DataFusion
        // has no such loop: its optimizer turns correlated subqueries and
        // LATERAL joins into joins (`decorrelate_predicate_subquery`,
        // `scalar_subquery_to_join`, `decorrelate_lateral_join`), which run
        // once. Lift these shapes into the outer tree the same way:
        // - `OFFSET 0`, which only fences PostgreSQL's pull-up, as no offset;
        // - a LATERAL subquery without LIMIT, as a join;
        // - a correlated `LIMIT k`, as a row number over the correlation
        //   keys, in the scope's ORDER BY, at most `k`;
        // - a correlation PostgreSQL derived into a nested grouped subquery
        //   (`g.key = $n`), as the join condition it came from.
        // Keep the per-row path for a shape none of these covers; auto mode
        // prices it per loop already.
        //
        // A level's plan_params is empty before one of its subqueries is
        // planned, collects the references to that level from the subquery
        // and its descendants while it is planned (assign_param_for_var), and
        // is taken and cleared when planning returns (make_subplan,
        // set_subquery_pathlist). A non-empty parent list therefore means
        // this scope or a scope nested in it reads PARAM_EXEC values the
        // parent sets for this scope.
        let parent = unsafe { (*root).parent_root };
        if !parent.is_null()
            && (unsafe { (*parent).plan_params }.is_null()
                || unsafe { QueryShape::of_level(&*root) }.supports_lifted_subquery())
        {
            return None;
        }
        let join_type = match join_type {
            pg_sys::JoinType::JOIN_INNER => JoinType::Inner,
            pg_sys::JoinType::JOIN_LEFT => JoinType::Left,
            pg_sys::JoinType::JOIN_RIGHT => JoinType::Right,
            pg_sys::JoinType::JOIN_FULL => JoinType::Full,
            pg_sys::JoinType::JOIN_SEMI => JoinType::LeftSemi,
            pg_sys::JoinType::JOIN_ANTI => JoinType::LeftAnti,
            // PostgreSQL also presents right-oriented physical alternatives;
            // their canonical left-oriented candidate is planned separately.
            _ => return None,
        };
        let planner = unsafe { &*root };
        let relation = unsafe { &*join_rel };
        if !unsafe { Self::covers_complete_query(planner, relation) }
            || !unsafe {
                Self::target_references_only_relation(
                    root,
                    relation.reltarget,
                    relation.relids,
                )
            }
        {
            return None;
        }
        let (parameter_info, rows) = if relation.lateral_relids.is_null() {
            (ptr::null_mut(), relation.rows)
        } else {
            let parameter_info = unsafe {
                Self::minimum_parameterization(join_rel, relation.lateral_relids)
            }?;
            (parameter_info, unsafe { (*parameter_info).ppi_rows })
        };
        if !unsafe { QueryShape::of_level(planner) }.supports_relation_root()
            // Publish one path for the complete relation subtree. Installing
            // Force-cost paths on intermediate JOINRELs can make add_path()
            // discard the standard child JoinPaths needed for recursive
            // reconstruction at the final level. The sole exception is a
            // complete parameterized LATERAL subtree: its own relids plus its
            // mandatory outer relids must cover the query exactly.
            || !unsafe {
                SingleRelationCandidate::expression_list_is_safe((*(*join_rel).reltarget).exprs,
                )
            }
        {
            return None;
        }
        // RelationTreePlanner classifies every join restriction: it lifts a
        // correlated scalar subquery and rejects pseudoconstant and other
        // SubPlan clauses.
        let restrict_list = unsafe { (*extra).restrictlist };
        Some(Self {
            root,
            join_rel,
            outer_rel,
            inner_rel,
            join_type,
            restrict_list,
            parameter_info,
            rows,
        })
    }

    pub(super) unsafe fn plan(self) -> Result<(), QueryHostError> {
        let Some(relation_tree) = (unsafe {
            RelationTreePlanner::build_join(
                self.root,
                self.join_rel,
                self.outer_rel,
                self.inner_rel,
                self.join_type,
                self.restrict_list,
                self.rows,
            )
        }) else {
            return Ok(());
        };
        let ordering =
            unsafe { QueryOrdering::for_final_relation(self.root, self.join_rel) };
        let builder =
            RelationPlanBuilder::new(self.root, self.join_rel, relation_tree)
                .with_ordering(ordering);
        let Some(planned) = (unsafe { builder.build() }) else {
            return Ok(());
        };
        QueryPathInstallation::new(self.join_rel, planned, self.rows)
            .with_parameter_info(self.parameter_info)
            .install()
    }

    unsafe fn covers_complete_query(
        planner: &pg_sys::PlannerInfo,
        relation: &pg_sys::RelOptInfo,
    ) -> bool {
        let final_relids = planner.final_join_relids();
        if !unsafe { pg_sys::bms_is_subset(relation.relids, final_relids) }
            || !unsafe {
                pg_sys::bms_is_subset(relation.lateral_relids, final_relids)
            }
        {
            return false;
        }
        let mut member = -1;
        loop {
            member = unsafe { pg_sys::bms_next_member(final_relids, member) };
            if member < 0 {
                return true;
            }
            if !unsafe { pg_sys::bms_is_member(member, relation.relids) }
                && !unsafe { pg_sys::bms_is_member(member, relation.lateral_relids) }
            {
                return false;
            }
        }
    }

    unsafe fn target_references_only_relation(
        root: *mut pg_sys::PlannerInfo,
        target: *mut pg_sys::PathTarget,
        relids: *mut pg_sys::Bitmapset,
    ) -> bool {
        let expressions = unsafe { (*target).exprs };
        let count = unsafe { pg_sys::list_length(expressions) };
        for index in 0..count {
            let expression = unsafe { pg_sys::list_nth(expressions, index) };
            let referenced = unsafe { pg_sys::pull_varnos(root, expression.cast()) };
            let valid = unsafe { pg_sys::bms_is_subset(referenced, relids) };
            unsafe { pg_sys::bms_free(referenced) };
            if !valid {
                // create_customscan_plan intentionally does not replace outer
                // Vars in custom_scan_tlist, so such a projection cannot use
                // the parameterized CustomScan contract.
                return false;
            }
        }
        true
    }

    unsafe fn minimum_parameterization(
        relation: *mut pg_sys::RelOptInfo,
        required_outer: *mut pg_sys::Bitmapset,
    ) -> Option<*mut pg_sys::ParamPathInfo> {
        let paths = unsafe { (*relation).pathlist };
        let count = unsafe { pg_sys::list_length(paths) };
        let mut selected: *mut pg_sys::Path = ptr::null_mut();
        for index in 0..count {
            let path =
                unsafe { pg_sys::list_nth(paths, index) }.cast::<pg_sys::Path>();
            let parameter_info = unsafe { (*path).param_info };
            if parameter_info.is_null()
                || !unsafe {
                    pg_sys::bms_equal((*parameter_info).ppi_req_outer, required_outer)
                }
            {
                continue;
            }
            if selected.is_null()
                || unsafe {
                    pg_sys::compare_path_costs(
                        path,
                        selected,
                        pg_sys::CostSelector::TOTAL_COST,
                    ) < 0
                }
            {
                selected = path;
            }
        }
        (!selected.is_null()).then(|| unsafe { (*selected).param_info })
    }
}
