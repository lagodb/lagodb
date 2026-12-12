//! The CustomScans of a finished `PlannedStmt`.

use std::ptr;

use pgrx::pg_sys;

/// A planner result after `set_plan_references`: its main plan and every
/// subplan (`glob->subplans`) a CTE, InitPlan or SubPlan reads, borrowed for
/// as long as its plan nodes are live.
pub struct PlannedStatement<'a>(&'a mut pg_sys::PlannedStmt);

impl<'a> PlannedStatement<'a> {
    /// # Safety
    ///
    /// `planned` must be a planner result whose plan nodes stay live, and
    /// modifiable by the caller alone, for `'a`: the planner hook's result
    /// before it is returned, executed or saved in a plan cache.
    pub unsafe fn new(planned: &'a mut pg_sys::PlannedStmt) -> Self {
        Self(planned)
    }

    /// Visit every CustomScan of the statement, each before its children.
    pub fn for_each_custom_scan(
        &mut self,
        mut visit: impl FnMut(*mut pg_sys::CustomScan),
    ) {
        // SAFETY: `new` requires the plan nodes to stay live for `'a`.
        unsafe { Self::visit_plan(self.0.planTree, &mut visit) };
        // A subplan entry is NULL when the planner dropped it: an unused
        // AlternativeSubPlan (`set_plan_references`) or an InitPlan a
        // CustomScan absorbed.
        let subplans = self.0.subplans;
        for index in 0..unsafe { pg_sys::list_length(subplans) } {
            let subplan = unsafe { pg_sys::list_nth(subplans, index) };
            unsafe { Self::visit_plan(subplan.cast(), &mut visit) };
        }
    }

    /// A plan node keeps its children in `lefttree`/`righttree` and in the
    /// child lists `ExecInitNode` initializes: Append, MergeAppend, BitmapAnd
    /// and BitmapOr plans, a SubqueryScan's subplan and a CustomScan's
    /// custom_plans. `planstate_tree_walker` visits the same children of the
    /// executor's PlanState tree, which does not exist yet at planning.
    unsafe fn visit_plan<F: FnMut(*mut pg_sys::CustomScan)>(
        plan: *mut pg_sys::Plan,
        visit: &mut F,
    ) {
        if plan.is_null() {
            return;
        }
        // As `planstate_tree_walker`, guard against overly complex plans.
        unsafe { pg_sys::check_stack_depth() };
        let children = match unsafe { (*plan).type_ } {
            pg_sys::NodeTag::T_CustomScan => {
                let scan = plan.cast::<pg_sys::CustomScan>();
                visit(scan);
                unsafe { (*scan).custom_plans }
            }
            pg_sys::NodeTag::T_Append => unsafe {
                (*plan.cast::<pg_sys::Append>()).appendplans
            },
            pg_sys::NodeTag::T_MergeAppend => unsafe {
                (*plan.cast::<pg_sys::MergeAppend>()).mergeplans
            },
            pg_sys::NodeTag::T_BitmapAnd => unsafe {
                (*plan.cast::<pg_sys::BitmapAnd>()).bitmapplans
            },
            pg_sys::NodeTag::T_BitmapOr => unsafe {
                (*plan.cast::<pg_sys::BitmapOr>()).bitmapplans
            },
            pg_sys::NodeTag::T_SubqueryScan => {
                let scan = plan.cast::<pg_sys::SubqueryScan>();
                unsafe { Self::visit_plan((*scan).subplan, visit) };
                ptr::null_mut()
            }
            _ => ptr::null_mut(),
        };
        for index in 0..unsafe { pg_sys::list_length(children) } {
            let child = unsafe { pg_sys::list_nth(children, index) };
            unsafe { Self::visit_plan(child.cast(), visit) };
        }
        unsafe {
            Self::visit_plan((*plan).lefttree, visit);
            Self::visit_plan((*plan).righttree, visit);
        }
    }
}
