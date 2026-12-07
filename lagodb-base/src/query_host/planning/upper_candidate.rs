//! The top-level query's upper stages through one upper hook's stage.
//!
//! At its grouping, window and DISTINCT hooks PostgreSQL has planned the
//! query's final scan/join relation and the upper relations below the
//! hook's. The candidate rebuilds them from the final scan/join relation
//! with the query level's one stage assembler (`RelationTreePlanner::
//! build_upper_query`), through the hook's stage, as postgres_fdw offers a
//! path at each upper relation it can compute. A later stage, ORDER BY and
//! LIMIT stay PostgreSQL's above the CustomScan, or an upper-plan candidate's.
//!
//! The CustomScan emits each slot the hook's path target reads exactly once,
//! in `custom_scan_tlist`; PostgreSQL then projects the target over those
//! slots (`set_customscan_references`). Above DISTINCT every target is a
//! slot, since the engine compares the targets it computes.

use pgrx::pg_sys;

use super::candidate::SingleRelationCandidate;
use super::path_installation::QueryPathInstallation;
use super::planned_query::PlannedQuery;
use super::query_shape::QueryShape;
use super::relation_plan::RelationPlanBuilder;
use super::relation_tree::{PlannedUpperQuery, RelationTreePlanner, UpperStage};
use crate::query_host::error::QueryHostError;
use crate::query_host::gucs::QueryOffloadMode;

pub(super) struct UpperCandidate;

impl UpperCandidate {
    pub(super) unsafe fn install(
        root: *mut pg_sys::PlannerInfo,
        stage: pg_sys::UpperRelationKind::Type,
        output_rel: *mut pg_sys::RelOptInfo,
    ) -> Result<bool, QueryHostError> {
        let Some(last) = UpperStage::for_upper_rel(stage) else {
            return Ok(false);
        };
        if QueryOffloadMode::current() == QueryOffloadMode::Off {
            return Ok(false);
        }
        let parse = unsafe { &*(*root).parse };
        let path_target = unsafe { Self::path_target(root, stage, output_rel) };
        if path_target.is_null()
            || unsafe { (*output_rel).pathlist }.is_null()
            || !unsafe { QueryShape::of_level(&*root) }.supports_upper_stage(last)
            || !unsafe {
                SingleRelationCandidate::target_list_is_safe(parse.targetList)
            }
            || !unsafe {
                SingleRelationCandidate::expression_list_is_safe((*path_target).exprs)
            }
            || !unsafe {
                SingleRelationCandidate::expression_is_safe(parse.havingQual)
            }
        {
            return Ok(false);
        }
        let Some(upper) = (unsafe {
            RelationTreePlanner::build_upper_query(root, last, path_target)
        }) else {
            return Ok(false);
        };
        let Some(planned) = Self::planned_query(root, path_target, last, upper)
        else {
            return Ok(false);
        };
        // PostgreSQL has costed its own paths of the relation before the
        // hook and remains the authority for its cardinality.
        let path = unsafe { pg_sys::list_nth((*output_rel).pathlist, 0) }
            .cast::<pg_sys::Path>();
        let output_rows = unsafe { (*path).rows };
        QueryPathInstallation::new(output_rel, path_target, planned, output_rows)
            .install()?;
        Ok(true)
    }

    /// The target of the hook's paths. PostgreSQL leaves the window and
    /// DISTINCT relations' reltarget empty and exports the stage target to
    /// extensions as `upper_targets`; the grouped relation's is its
    /// reltarget.
    unsafe fn path_target(
        root: *mut pg_sys::PlannerInfo,
        stage: pg_sys::UpperRelationKind::Type,
        output_rel: *mut pg_sys::RelOptInfo,
    ) -> *mut pg_sys::PathTarget {
        if stage == pg_sys::UpperRelationKind::UPPERREL_GROUP_AGG {
            unsafe { (*output_rel).reltarget }
        } else {
            unsafe { (*root).upper_targets[stage as usize] }
        }
    }

    fn planned_query(
        root: *mut pg_sys::PlannerInfo,
        path_target: *mut pg_sys::PathTarget,
        last: UpperStage,
        upper: PlannedUpperQuery,
    ) -> Option<PlannedQuery> {
        let (input, expressions) = upper.tree.into_parts();
        // PostgreSQL projects the target over the slots; its PathTarget cost
        // charges that work (`set_pathtarget_cost_width`, Aggrefs and
        // WindowFuncs free like Vars). Above DISTINCT the slots are the
        // targets.
        let postgres_projection_cost = if last == UpperStage::Distinct {
            PlannedQuery::NO_POSTGRES_PROJECTION
        } else {
            unsafe { (*path_target).cost }
        };
        RelationPlanBuilder::assemble(
            root,
            input,
            expressions,
            upper.slots,
            unsafe { (*path_target).width },
            postgres_projection_cost,
        )
    }
}
