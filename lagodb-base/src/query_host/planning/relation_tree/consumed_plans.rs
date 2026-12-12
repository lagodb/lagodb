//! PostgreSQL plans a relation tree consumes.
//!
//! The tree consumes a plan of `glob->subplans` when it computes the plan's
//! query for every reader, so that PostgreSQL's plan has no reader left:
//!
//! - a CTE whose every reference it absorbs (`cte`);
//! - a scalar InitPlan it joins under a HAVING (`init_plan`);
//! - every SubPlan of a restriction it lifts (`subplan`), an
//!   AlternativeSubPlan's alternatives included. PostgreSQL turns each
//!   SubLink into one plan (`make_subplan`, subselect.c); the planner copies
//!   of its SubPlan are relation-level, an appendrel member's translated
//!   restriction or a clause an equivalence class derives, so they lie in
//!   the relations the CustomScan replaces, where the tree lifts each copy
//!   or does not offload. PostgreSQL neither copies a HAVING clause with a
//!   SubPlan into WHERE (`subquery_planner`) nor sorts by a SubPlan another
//!   target list entry already names (`prepare_sort_from_pathkeys`).
//!
//! PostgreSQL finalizes and initializes every plan the statement keeps,
//! read or not (`standard_planner`, `InitPlan` in execMain.c), and a kept
//! plan scanning a dropped CTE would read that CTE's plan in both
//! (`finalize_plan`, `ExecInitCteScan`). So a consumed SubPlan goes with the
//! CTEs and InitPlans the tree consumes, and the CustomScan's
//! `PlanCustomPath` drops all of them, as `set_plan_references` drops the
//! AlternativeSubPlans no expression selected. A planner that fails to build
//! its tree is discarded, so nothing is consumed for it.

use std::ffi::c_void;
use std::mem;

use pgrx::pg_sys;

use super::RelationTreePlanner;

/// The plan ids of the PostgreSQL plans a relation tree consumes, each once.
#[derive(Default)]
pub(super) struct ConsumedPlans {
    plan_ids: Vec<i32>,
}

impl ConsumedPlans {
    fn insert(&mut self, plan_id: i32) {
        if !self.plan_ids.contains(&plan_id) {
            self.plan_ids.push(plan_id);
        }
    }

    /// Consume every SubPlan of `restriction`, which the tree replaced.
    pub(super) unsafe fn insert_subplans_of(
        &mut self,
        restriction: *mut pg_sys::RestrictInfo,
    ) {
        unsafe {
            Self::subplan_walker(
                (*restriction).clause.cast(),
                (&raw mut *self).cast(),
            );
        }
    }

    unsafe extern "C-unwind" fn subplan_walker(
        node: *mut pg_sys::Node,
        context: *mut c_void,
    ) -> bool {
        if node.is_null() {
            return false;
        }
        // An AlternativeSubPlan is walked as its alternatives.
        if unsafe { (*node).type_ } == pg_sys::NodeTag::T_SubPlan {
            let consumed = unsafe { &mut *context.cast::<Self>() };
            consumed.insert(unsafe { (*node.cast::<pg_sys::SubPlan>()).plan_id });
        }
        unsafe {
            pg_sys::expression_tree_walker(node, Some(Self::subplan_walker), context)
        }
    }
}

impl RelationTreePlanner {
    /// The plan ids of every plan the completed tree consumes: the SubPlans
    /// of the restrictions it lifted, its CTEs, each absorbed
    /// ([`Self::absorbs_every_cte`]), and the scalar InitPlans it joins.
    pub(super) fn take_consumed_plans(&mut self) -> Box<[i32]> {
        let mut consumed = mem::take(&mut self.consumed);
        for plan_id in self.ctes.plan_ids().chain(self.init_plans.iter().copied()) {
            consumed.insert(plan_id);
        }
        consumed.plan_ids.into_boxed_slice()
    }
}
