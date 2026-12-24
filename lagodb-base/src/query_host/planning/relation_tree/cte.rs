//! References to CTEs PostgreSQL planned once, read from one definition.
//!
//! PostgreSQL plans a CTE it does not inline once, as an InitPlan of the
//! query level owning the WITH clause (`SS_process_ctes`), and each
//! reference scans the rows it stored (`CteScan`). The tree builds the CTE's
//! query once, from the planner scope PostgreSQL planned it in, as a
//! definition of the fragment; each reference reads that definition under
//! outputs of its own and applies its restrictions above, as a subquery in
//! FROM does.
//!
//! PostgreSQL computes a CTE it plans once, and every reference reads the
//! same rows. A query without volatile functions may still return other rows
//! when computed again (`array_agg` without ORDER BY, `row_number()` among
//! peers), so the tree reads a CTE only when it absorbs every reference and
//! PostgreSQL's plan of it is dropped. A reference counts in every scope the
//! tree imports: the fragment's own, a subquery in FROM it covers, a CTE
//! body it defines and the subquery of a SubPlan it lifts, whose plan it
//! consumes with the CTE's (`consumed_plans`). A reference in a SubPlan
//! PostgreSQL still evaluates is not in the tree, so a tree reading the CTE
//! as well does not offload. PostgreSQL keeps the plan in the InitPlans of
//! the level owning the WITH clause, so a tree that does not cover that
//! level, such as a correlated subquery's rescanned for each outer row,
//! does not read the CTE either. Every CTE absorbed is dropped where the
//! CustomScan is created (`materialize::DroppedPlans`).

use std::ffi::c_void;
use std::{iter, ptr};

use lagodb_core::query_contract::{CteId, OutputId, RelationInstanceId};
use pgrx::pg_sys;

use super::node::{PlannedCte, RelationNode};
use super::set_operation::DerivedRows;
use super::shared_cte::{ReferenceFilters, ReferenceJoins};
use super::subquery::DerivedEstimate;
use super::{RelationBinding, RelationTreePlanner, ScanOrigin};
use crate::query_host::planning::candidate::CteRelation;
use crate::query_host::planning::expression::{OutputValue, QueryExpressionPlanner};

/// The CTE definitions of one tree, in an order where each body reads only
/// the definitions before it.
#[derive(Default)]
pub(super) struct CteCatalog {
    definitions: Vec<PlannedCte>,
    /// The CTE each definition was built for, by position.
    relations: Vec<CteRelation>,
    next_instance: usize,
}

impl CteCatalog {
    /// Filter the body of each shared CTE by the conditions its references'
    /// filters and joins imply (`shared_cte.rs`). Runs once every reference is
    /// in `root`'s tree. A scan a condition adds is registered in `scans` and
    /// `expressions`.
    pub(super) unsafe fn restrict_shared(
        &mut self,
        root: &RelationNode,
        scans: &mut Vec<ScanOrigin>,
        expressions: &mut QueryExpressionPlanner,
    ) {
        // A CTE's body reads only CTEs before it: restricting the later ones
        // first adds their conditions to the filters of the references they
        // read.
        for index in (0..self.definitions.len()).rev() {
            // `MATERIALIZED` keeps PostgreSQL's evaluation boundary.
            // SAFETY: the definition is a node of the query PostgreSQL is
            // planning, alive for the whole planning call.
            if unsafe { (*self.relations[index].definition).ctematerialized }
                == pg_sys::CTEMaterialize::CTEMaterializeAlways
            {
                continue;
            }
            let columns = self.definitions[index]
                .columns
                .iter()
                .map(|column| column.value().clone())
                .collect::<Vec<_>>();
            let id = CteId::from_index(index);
            let mut filters = ReferenceFilters::new(id, columns.clone());
            let mut joins = ReferenceJoins::new(id);
            let mut complete = filters.collect(root);
            joins.collect(root);
            for other in &self.definitions {
                complete &= filters.collect(&other.body);
                joins.collect(&other.body);
            }
            let body = &mut self.definitions[index].body;
            if complete {
                filters.restrict(body);
            }
            unsafe { joins.restrict(body, &columns, scans, expressions) };
        }
    }

    fn find(&self, plan_id: i32) -> Option<CteId> {
        self.relations
            .iter()
            .position(|relation| relation.plan_id == plan_id)
            .map(CteId::from_index)
    }

    pub(super) fn into_definitions(self) -> Vec<PlannedCte> {
        self.definitions
    }

    /// PostgreSQL's plan id of each CTE the tree defines.
    pub(super) fn plan_ids(&self) -> impl Iterator<Item = i32> + '_ {
        self.relations.iter().map(|relation| relation.plan_id)
    }
}

impl RelationTreePlanner {
    /// The reference `cte` of `root`'s scope: a scan of the CTE's
    /// definition with an output per column, the ones read above bound to
    /// the relation's attnos.
    pub(super) unsafe fn build_cte_reference(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        cte: CteRelation,
    ) -> Option<RelationNode> {
        let id = match self.ctes.find(cte.plan_id) {
            Some(id) => id,
            None => unsafe { self.build_cte_definition(cte) }?,
        };
        let definition = self.ctes.definitions.get(id.index())?;
        let estimated_width = definition.estimated_width;
        let column_count = definition.columns.len();
        let mut outputs = Vec::with_capacity(column_count);
        for index in 0..column_count {
            let output = self.allocate_output();
            outputs.push(
                self.ctes.definitions[id.index()].columns[index].rebound(output),
            );
        }
        let output_ids = outputs
            .iter()
            .map(OutputValue::output)
            .collect::<Box<[OutputId]>>();
        let instance = RelationInstanceId::from_index(self.ctes.next_instance);
        self.ctes.next_instance += 1;
        // PostgreSQL's estimate of the reference before its restrictions
        // (`set_cte_size_estimates`).
        let estimate = unsafe { DerivedEstimate::of_subquery(cte.input_rel) };
        let rows = DerivedRows {
            node: RelationNode::CteScan {
                cte: id,
                instance,
                outputs: output_ids,
                estimated_rows: estimate.rows,
                estimated_width,
            },
            columns: outputs,
            estimate,
        };
        unsafe {
            self.import_derived_rows(root, cte.range_table_index, cte.input_rel, rows)
        }
    }

    /// Build the definition of `cte` from its planned query: every column
    /// of its target list, in order, with PostgreSQL's estimate of its plan.
    /// A CTE its body reads is defined first.
    unsafe fn build_cte_definition(&mut self, cte: CteRelation) -> Option<CteId> {
        let plan = unsafe {
            pg_sys::list_nth((*(*cte.subroot).glob).subplans, cte.plan_id - 1)
        }
        .cast::<pg_sys::Plan>();
        if plan.is_null() {
            return None;
        }
        let estimate = DerivedEstimate {
            rows: unsafe { (*plan).plan_rows },
            width: unsafe { (*plan).plan_width },
        };
        let targets =
            unsafe { Self::output_targets((*(*cte.subroot).parse).targetList) }
                .collect::<Vec<_>>();
        // Wherever its first reference is, the body runs once, inside the
        // CustomScan.
        let rows = unsafe { self.build_query_rows(cte.subroot, &targets, estimate) }?;
        let id = CteId::from_index(self.ctes.definitions.len());
        self.ctes.definitions.push(PlannedCte {
            body: rows.node,
            columns: rows.columns.into_boxed_slice(),
            estimated_rows: estimate.rows,
            estimated_width: estimate.width,
        });
        self.ctes.relations.push(cte);
        Some(id)
    }

    /// Whether the tree covers the level owning each CTE it defines and
    /// absorbs every reference: every scope it imports runs only inside the
    /// CustomScan, while a CTE read in a scope PostgreSQL runs as well would
    /// be computed there again.
    pub(super) fn absorbs_every_cte(&self) -> bool {
        if self.ctes.relations.is_empty() {
            return true;
        }
        if unsafe { self.duplicates_cte_references() } {
            return false;
        }
        self.ctes.relations.iter().all(|cte| {
            if !self.scopes.iter().any(|scope| scope.root == cte.owner) {
                return false;
            }
            let absorbed = self
                .scopes
                .iter()
                .flat_map(|scope| scope.relations_by_rti.iter())
                .filter(|binding| {
                    matches!(binding, Some(RelationBinding::Cte(reference))
                        if reference.plan_id == cte.plan_id)
                })
                .count();
            i32::try_from(absorbed).ok() == Some(cte.reference_count())
        })
    }

    /// Whether PostgreSQL inlined a CTE of the statement more than once
    /// while its query reads a CTE outside it. Each copy then reads that
    /// CTE (`inline_cte_walker`, subselect.c), whose `cterefcount` still
    /// counts the one reference written, so no count of the references the
    /// tree reads shows that every reference is absorbed. Only a CTE
    /// written `NOT MATERIALIZED` is inlined more than once.
    unsafe fn duplicates_cte_references(&self) -> bool {
        let fragment = self.scopes[0].root;
        let mut top = fragment;
        while !unsafe { (*top).parent_root }.is_null() {
            top = unsafe { (*top).parent_root };
        }
        let subroots = unsafe { (*(*fragment).glob).subroots };
        let planned = (0..unsafe { pg_sys::list_length(subroots) })
            .map(|index| {
                unsafe { pg_sys::list_nth(subroots, index) }
                    .cast::<pg_sys::PlannerInfo>()
            })
            .filter(|subroot| !subroot.is_null())
            .map(|subroot| unsafe { (*subroot).parse });
        iter::once(unsafe { (*top).parse })
            .chain(planned)
            .any(|query| unsafe {
                Self::duplicated_cte_walker(query.cast(), ptr::null_mut())
            })
    }

    unsafe extern "C-unwind" fn duplicated_cte_walker(
        node: *mut pg_sys::Node,
        context: *mut c_void,
    ) -> bool {
        if node.is_null() {
            return false;
        }
        unsafe {
            match (*node).type_ {
                pg_sys::NodeTag::T_Query => pg_sys::query_tree_walker(
                    node.cast(),
                    Some(Self::duplicated_cte_walker),
                    context,
                    0,
                ),
                pg_sys::NodeTag::T_CommonTableExpr => {
                    let cte = &*node.cast::<pg_sys::CommonTableExpr>();
                    (cte.ctematerialized
                        == pg_sys::CTEMaterialize::CTEMaterializeNever
                        && cte.cterefcount > 1
                        && Self::reads_outer_cte(cte.ctequery.cast()))
                        || pg_sys::expression_tree_walker(
                            node,
                            Some(Self::duplicated_cte_walker),
                            context,
                        )
                }
                _ => pg_sys::expression_tree_walker(
                    node,
                    Some(Self::duplicated_cte_walker),
                    context,
                ),
            }
        }
    }

    /// The PostgreSQL plan ids of every CTE and scalar InitPlan whose query
    /// the tree computes.
    pub(super) fn computed_plans(&self) -> Box<[i32]> {
        self.ctes
            .plan_ids()
            .chain(self.init_plans.iter().copied())
            .collect()
    }
}
