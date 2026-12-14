//! Shared projection and query-plan construction for relation trees.

use std::ffi::c_void;
use std::ptr;

use lagodb_core::expr::RuntimeValueLayout;
use lagodb_core::query_contract::OutputId;
use lagodb_query::plan::{
    ProjectExpr, ProjectNode, QueryFragment, QueryNode, QueryPlanData,
    QueryTupleLayout, QueryTupleSlot,
};
use pgrx::{pg_guard, pg_sys};

use super::expression::{
    ExpressionScope, QueryExpressionPlanner, ScopedRuntimeBinding,
};
use super::planned_query::PlannedQuery;
use super::relation_tree::{
    MaterializedRelation, PlannedRelationInput, PlannedRelationTree, UpperSlot,
};

/// Finalizes any provider-neutral relation tree into the CustomScan's direct
/// column projection. Ordinary joins, SubPlan-derived joins and the upper
/// stages deliberately share this layer so their output and runtime-value
/// contracts cannot drift.
pub(super) struct RelationPlanBuilder {
    root: *mut pg_sys::PlannerInfo,
    path_target: *mut pg_sys::PathTarget,
    relation_tree: PlannedRelationTree,
}

impl RelationPlanBuilder {
    pub(super) const fn new(
        root: *mut pg_sys::PlannerInfo,
        path_target: *mut pg_sys::PathTarget,
        relation_tree: PlannedRelationTree,
    ) -> Self {
        Self {
            root,
            path_target,
            relation_tree,
        }
    }

    /// The plan emitting every target of the path target as a nullable
    /// slot, which PostgreSQL reads without projecting.
    pub(super) unsafe fn build(self) -> Option<PlannedQuery> {
        let Self {
            root,
            path_target,
            relation_tree,
        } = self;
        let (input, mut expressions) = relation_tree.into_parts();
        let target = unsafe { &*path_target };
        let target_count = unsafe { pg_sys::list_length(target.exprs) };
        let mut slots = Vec::with_capacity(target_count as usize);
        for index in 0..target_count {
            let expression = unsafe { pg_sys::list_nth(target.exprs, index) }
                .cast::<pg_sys::Expr>();
            let value = unsafe {
                expressions
                    .lower_column_value(expression, ExpressionScope::scalar(root))
            }
            .ok()?;
            slots.push(UpperSlot {
                expression,
                value,
                nullable: true,
            });
        }
        Self::assemble(
            root,
            input,
            expressions,
            slots,
            target.width,
            PlannedQuery::NO_POSTGRES_PROJECTION,
        )
    }

    /// The plan projecting `slots` over `input`, one output per slot in
    /// order, `width` wide; PostgreSQL's projection over the slots costs
    /// `postgres_projection_cost`.
    pub(super) fn assemble(
        root: *mut pg_sys::PlannerInfo,
        input: PlannedRelationInput,
        mut expressions: QueryExpressionPlanner,
        slots: Vec<UpperSlot>,
        width: i32,
        postgres_projection_cost: pg_sys::QualCost,
    ) -> Option<PlannedQuery> {
        let scan_count = input.scan_count();
        let mut project = Vec::with_capacity(slots.len());
        let mut tuple_slots = Vec::with_capacity(slots.len());
        let mut scan_target_exprs = Vec::with_capacity(slots.len());
        for (index, slot) in slots.into_iter().enumerate() {
            let result_type = QueryExpressionPlanner::expr_type(slot.expression);
            let output = OutputId::from_index(index);
            project.push(ProjectExpr::new(
                slot.value,
                result_type,
                output,
                slot.nullable,
            ));
            tuple_slots.push(QueryTupleSlot::new(
                output,
                result_type.type_oid,
                result_type.typmod,
                result_type.collation,
                slot.nullable,
            ));
            scan_target_exprs.push(slot.expression);
        }
        let MaterializedRelation {
            node,
            scans,
            consumed_plans,
            postgres_init_plans,
            computed_plans,
        } = input.materialize(&expressions)?;
        let fragment = QueryFragment::new(QueryNode::Project(
            ProjectNode::compose_forwarding(node, project.into_boxed_slice(), width),
        ));
        let runtime_layout =
            RuntimeValueLayout::new(expressions.take_runtime_layout());
        let runtime_exprs = expressions.take_runtime_exprs();
        if unsafe {
            Self::runtime_expr_collides_with_scan_tlist(
                &runtime_exprs,
                &scan_target_exprs,
            )
        } {
            return None;
        }
        let query = QueryPlanData::new(
            fragment,
            QueryTupleLayout::from_slots(tuple_slots.into_boxed_slice()),
            runtime_layout,
            scan_count,
        )
        .ok()?;
        Some(PlannedQuery {
            root,
            query,
            runtime_exprs,
            scan_target_exprs,
            scans,
            consumed_plans,
            postgres_init_plans,
            computed_plans,
            postgres_projection_cost,
        })
    }

    /// PostgreSQL's `set_customscan_references` runs `fix_upper_expr` over
    /// `CustomScan.custom_exprs` with `build_tlist_index(custom_scan_tlist)`
    /// (`setrefs.c`). When `custom_scan_tlist` contains any non-Var, non-PHV
    /// expression (`has_non_vars`), `search_indexed_tlist_for_non_var`
    /// rewrites any equal non-Const subnode of `custom_exprs` into
    /// `Var(INDEX_VAR, attno)`, which would read an unpopulated
    /// `ecxt_scantuple` during `bind_initial` (the same `setrefs.c` pitfall
    /// `postgres_fdw` documents for `fdw_exprs` / `fdw_scan_tlist`).
    unsafe fn runtime_expr_collides_with_scan_tlist(
        runtime_exprs: &[ScopedRuntimeBinding],
        scan_target_exprs: &[*mut pg_sys::Expr],
    ) -> bool {
        if runtime_exprs.is_empty()
            || !scan_target_exprs.iter().any(|&target| {
                !matches!(
                    unsafe { (*target).type_ },
                    pg_sys::NodeTag::T_Var | pg_sys::NodeTag::T_PlaceHolderVar
                )
            })
        {
            return false;
        }
        let mut context = ScanTargetCollision {
            targets: scan_target_exprs,
        };
        runtime_exprs.iter().any(|binding| unsafe {
            scan_target_collision_walker(
                binding.expr().cast(),
                ptr::from_mut(&mut context).cast(),
            )
        })
    }
}

struct ScanTargetCollision<'a> {
    targets: &'a [*mut pg_sys::Expr],
}

#[pg_guard]
unsafe extern "C-unwind" fn scan_target_collision_walker(
    node: *mut pg_sys::Node,
    context: *mut c_void,
) -> bool {
    if node.is_null() || unsafe { (*node).type_ } == pg_sys::NodeTag::T_Const {
        return false;
    }
    let targets = unsafe { (*context.cast::<ScanTargetCollision<'_>>()).targets };
    if targets
        .iter()
        .any(|&target| unsafe { pg_sys::equal(node.cast(), target.cast()) })
    {
        return true;
    }
    unsafe {
        pg_sys::expression_tree_walker(
            node,
            Some(scan_target_collision_walker),
            context,
        )
    }
}
