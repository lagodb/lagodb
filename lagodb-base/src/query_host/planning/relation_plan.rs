//! Shared projection and query-plan construction for relation trees.

use std::ffi::c_void;
use std::ptr;

use lagodb_core::expr::{RuntimeValueLayout, RuntimeValueSpec};
use lagodb_core::query_contract::OutputId;
use lagodb_query::plan::{
    ProjectExpr, ProjectNode, QueryFragment, QueryNode, QueryPlanData,
    QueryTupleLayout, QueryTupleSlot, SortExpr, SortNode,
};
use pgrx::{pg_guard, pg_sys};

use super::expression::{
    ExpressionScope, QueryExpressionPlanner, ScopedRuntimeBinding,
};
use super::level_output::{LevelOutputs, OrderedOutput, SlotOutput};
use super::planned_query::{PlannedOutput, PlannedQuery};
use super::query_ordering::QueryOrdering;
use super::relation_tree::{
    MaterializedRelation, PlannedRelationInput, PlannedRelationTree,
    RelationTreePlanner, UpperSlot,
};

/// Finalizes any provider-neutral relation tree into the CustomScan's direct
/// column projection. Ordinary joins, SubPlan-derived joins and the upper
/// stages deliberately share this layer so their output and runtime-value
/// contracts cannot drift.
pub(super) struct RelationPlanBuilder {
    root: *mut pg_sys::PlannerInfo,
    relation: *mut pg_sys::RelOptInfo,
    relation_tree: PlannedRelationTree,
    ordering: Option<QueryOrdering>,
}

impl RelationPlanBuilder {
    /// The plan of `relation_tree`, which computes `relation`, for a path
    /// of `relation` declaring its reltarget.
    pub(super) const fn new(
        root: *mut pg_sys::PlannerInfo,
        relation: *mut pg_sys::RelOptInfo,
        relation_tree: PlannedRelationTree,
    ) -> Self {
        Self {
            root,
            relation,
            relation_tree,
            ordering: None,
        }
    }

    /// Also plan the query for `ordering`, the ORDER BY of the level whose
    /// final relation the relation is.
    #[must_use]
    pub(super) fn with_ordering(mut self, ordering: Option<QueryOrdering>) -> Self {
        self.ordering = ordering;
        self
    }

    /// The outputs of the relation's paths (`LevelOutputs`): PostgreSQL's
    /// projection reads every target of the path target as a nullable slot
    /// and projects its scan/join target over them; on the final relation
    /// the engine's projection emits the final target's entries. Every
    /// output declares the path target: PostgreSQL charges the projection
    /// above each by the same difference of targets
    /// (`create_projection_path`), as `apply_scanjoin_target_to_paths`
    /// relies on to keep the relation's path order. That charge covers the
    /// entries the engine's projection computes, so the estimate of its
    /// unordered output leaves them out ([`SlotOutput::charged_by_postgres`]).
    pub(super) unsafe fn build(self) -> Option<PlannedQuery> {
        let Self {
            root,
            relation,
            relation_tree,
            ordering,
        } = self;
        let (input, mut expressions) = relation_tree.into_parts();
        let path_target = unsafe { (*relation).reltarget };
        let target = unsafe { &*path_target };
        let scope = ExpressionScope::scalar(root);
        let target_count = unsafe { pg_sys::list_length(target.exprs) };
        let mut slots = Vec::with_capacity(target_count as usize);
        for index in 0..target_count {
            let expression = unsafe { pg_sys::list_nth(target.exprs, index) }
                .cast::<pg_sys::Expr>();
            let value =
                unsafe { expressions.lower_column_value(expression, scope) }.ok()?;
            slots.push(UpperSlot {
                expression,
                value,
                nullable: true,
            });
        }
        let sound = unsafe {
            RelationTreePlanner::postgres_projection_is_sound(
                root,
                (*relation).relids,
                &expressions,
            )
        };
        let postgres_values = expressions.runtime_value_count();
        let engine = ordering
            .as_ref()
            .and_then(|_| unsafe {
                LevelOutputs::engine_slots(
                    root,
                    &mut expressions,
                    scope,
                    &slots,
                    |_| true,
                )
            })
            .map(|engine| unsafe {
                SlotOutput::of_slots(
                    root,
                    engine,
                    path_target,
                    PlannedQuery::NO_POSTGRES_PROJECTION,
                    expressions.runtime_value_count(),
                )
                .charged_by_postgres()
            });
        let postgres = sound.then(|| unsafe {
            SlotOutput::of_target(
                slots,
                path_target,
                PlannedQuery::NO_POSTGRES_PROJECTION,
                postgres_values,
            )
        });
        let outputs = unsafe {
            LevelOutputs::select(ordering, &expressions, scope, postgres, engine)
        };
        Self::assemble(root, input, expressions, outputs)
    }

    /// The query over `input` with `outputs`, planned when installation
    /// asks for them ([`OutputCandidates`]). `None` without any output.
    pub(super) fn assemble(
        root: *mut pg_sys::PlannerInfo,
        input: PlannedRelationInput,
        mut expressions: QueryExpressionPlanner,
        outputs: LevelOutputs,
    ) -> Option<PlannedQuery> {
        if outputs.base.is_empty() && outputs.ordered.is_empty() {
            return None;
        }
        let scan_count = input.scan_count();
        let MaterializedRelation {
            node,
            scans,
            consumed_plans,
            postgres_init_plans,
            computed_plans,
        } = input.materialize(&expressions)?;
        let runtime_specs = expressions.take_runtime_layout();
        let runtime_exprs = expressions.take_runtime_exprs();
        Some(PlannedQuery {
            root,
            runtime_exprs,
            outputs: OutputCandidates {
                node: Some(node),
                runtime_specs,
                scan_count,
                base: outputs.base,
                ordered: outputs.ordered,
            },
            scans,
            consumed_plans,
            postgres_init_plans,
            computed_plans,
        })
    }

    /// The plan projecting `output`'s slots over `node`, one output per slot
    /// in order, reading the runtime values of `runtime_specs` it reads,
    /// bound by `runtime_exprs`; with `sort`, sorted by its keys for its
    /// pathkeys.
    unsafe fn output(
        node: QueryNode,
        output: SlotOutput,
        runtime_specs: &[RuntimeValueSpec],
        runtime_exprs: &[ScopedRuntimeBinding],
        scan_count: usize,
        sort: Option<(Box<[SortExpr]>, *mut pg_sys::List)>,
    ) -> Option<PlannedOutput> {
        let SlotOutput {
            slots,
            path_target,
            width,
            postgres_projection_cost,
            runtime_values,
            projection_charged_by_postgres,
        } = output;
        let runtime_specs = &runtime_specs[..runtime_values];
        let runtime_exprs = &runtime_exprs[..runtime_values];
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
        if unsafe { ScanTargetCollision::collides(runtime_exprs, &scan_target_exprs) }
        {
            return None;
        }
        let project = QueryNode::Project(ProjectNode::compose_forwarding(
            node,
            project.into_boxed_slice(),
            width,
        ));
        // PostgreSQL charges its projection per row returned, above the
        // path, where the engine computes an unordered output's expressions
        // too; a sorted output computes them before its Sort returns a row,
        // so its estimate keeps them. The sorted output's total then charges
        // them twice, a bias against it of up to their whole cost: without a
        // LIMIT, or with one near the input's rows, PostgreSQL's share is
        // not scaled down.
        let projection_charged_by_postgres =
            projection_charged_by_postgres && sort.is_none();
        let (root_node, pathkeys) = match sort {
            Some((keys, pathkeys)) => (
                QueryNode::Sort(SortNode::new(project, keys).ok()?),
                pathkeys,
            ),
            None => (project, ptr::null_mut()),
        };
        let query = QueryPlanData::new(
            QueryFragment::new(root_node),
            QueryTupleLayout::from_slots(tuple_slots.into_boxed_slice()),
            RuntimeValueLayout::new(runtime_specs.into()),
            scan_count,
        )
        .ok()?;
        Some(PlannedOutput {
            path_target,
            query,
            runtime_values: runtime_exprs.len(),
            scan_target_exprs,
            postgres_projection_cost,
            projection_charged_by_postgres,
            pathkeys,
        })
    }
}

/// The outputs of a planned query's paths over its materialized relation,
/// each planned when installation tries it. A path's outputs are tried in
/// order, and the first one that plans and is admitted is installed, so an
/// output that fails leaves the next one, and the other path, as they
/// were; the path's later outputs are then dropped. The relation is cloned
/// for every output but the last one left.
pub(super) struct OutputCandidates {
    node: Option<QueryNode>,
    runtime_specs: Box<[RuntimeValueSpec]>,
    scan_count: usize,
    base: Vec<SlotOutput>,
    ordered: Vec<OrderedOutput>,
}

impl OutputCandidates {
    /// Whether no output is left.
    pub(super) fn is_empty(&self) -> bool {
        self.base.is_empty() && self.ordered.is_empty()
    }

    /// Drops every output that evaluates an expression with PostgreSQL's
    /// fallback evaluation, which Auto mode does not offer: the count
    /// [`QueryFragment::postgres_fallback_count`] takes of an output's
    /// query, over the relation and the output's slots, which a Sort or a
    /// forwarding projection's composition leaves unchanged.
    pub(super) fn drop_postgres_fallback(&mut self) {
        if self
            .node
            .as_ref()
            .is_some_and(|node| node.postgres_fallback_count() != 0)
        {
            self.base.clear();
            self.ordered.clear();
            return;
        }
        let falls_back = |output: &SlotOutput| {
            output
                .slots
                .iter()
                .any(|slot| slot.value.has_postgres_fallback())
        };
        self.base.retain(|output| !falls_back(output));
        self.ordered.retain(|ordered| !falls_back(&ordered.output));
    }

    /// The first output of the ordered path that plans, reading
    /// `runtime_exprs`, and that `admit` accepts.
    pub(super) unsafe fn first_ordered(
        &mut self,
        runtime_exprs: &[ScopedRuntimeBinding],
        mut admit: impl FnMut(&PlannedOutput) -> bool,
    ) -> Option<PlannedOutput> {
        while !self.ordered.is_empty() {
            let ordered = self.ordered.remove(0);
            let node = self.take_node()?;
            let output = unsafe {
                RelationPlanBuilder::output(
                    node,
                    ordered.output,
                    &self.runtime_specs,
                    runtime_exprs,
                    self.scan_count,
                    Some((ordered.keys, ordered.pathkeys)),
                )
            };
            if let Some(output) = output.filter(|output| admit(output)) {
                self.ordered.clear();
                return Some(output);
            }
        }
        None
    }

    /// The first output of the unordered path that plans, reading
    /// `runtime_exprs`, and that `admit` accepts.
    pub(super) unsafe fn first_base(
        &mut self,
        runtime_exprs: &[ScopedRuntimeBinding],
        mut admit: impl FnMut(&PlannedOutput) -> bool,
    ) -> Option<PlannedOutput> {
        while !self.base.is_empty() {
            let base = self.base.remove(0);
            let node = self.take_node()?;
            let output = unsafe {
                RelationPlanBuilder::output(
                    node,
                    base,
                    &self.runtime_specs,
                    runtime_exprs,
                    self.scan_count,
                    None,
                )
            };
            if let Some(output) = output.filter(|output| admit(output)) {
                self.base.clear();
                return Some(output);
            }
        }
        None
    }

    /// The relation for the output just taken: the relation itself when no
    /// output is left, else a clone.
    fn take_node(&mut self) -> Option<QueryNode> {
        if self.is_empty() {
            self.node.take()
        } else {
            self.node.clone()
        }
    }
}

/// PostgreSQL's `set_customscan_references` runs `fix_upper_expr` over
/// `CustomScan.custom_exprs` with `build_tlist_index(custom_scan_tlist)`
/// (`setrefs.c`). When `custom_scan_tlist` contains any non-Var, non-PHV
/// expression (`has_non_vars`), `search_indexed_tlist_for_non_var`
/// rewrites any equal non-Const subnode of `custom_exprs` into
/// `Var(INDEX_VAR, attno)`, which would read an unpopulated
/// `ecxt_scantuple` during `bind_initial` (the same `setrefs.c` pitfall
/// `postgres_fdw` documents for `fdw_exprs` / `fdw_scan_tlist`).
struct ScanTargetCollision<'a> {
    targets: &'a [*mut pg_sys::Expr],
}

impl<'a> ScanTargetCollision<'a> {
    unsafe fn collides(
        runtime_exprs: &[ScopedRuntimeBinding],
        targets: &'a [*mut pg_sys::Expr],
    ) -> bool {
        if runtime_exprs.is_empty()
            || !targets.iter().any(|&target| {
                !matches!(
                    unsafe { (*target).type_ },
                    pg_sys::NodeTag::T_Var | pg_sys::NodeTag::T_PlaceHolderVar
                )
            })
        {
            return false;
        }
        let mut context = Self { targets };
        runtime_exprs.iter().any(|binding| unsafe {
            scan_target_collision_walker(
                binding.expr().cast(),
                ptr::from_mut(&mut context).cast(),
            )
        })
    }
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
