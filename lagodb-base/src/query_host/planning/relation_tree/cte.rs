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
//! PostgreSQL's plan of it is dropped: each reference's planner scope runs
//! only inside the CustomScan, as the fragment's own scope, the subqueries in
//! FROM it covers and the CTE bodies it defines do. A SubPlan the tree
//! imported may also be evaluated by PostgreSQL elsewhere, so a reference in
//! one is not absorbed, and a tree reading the CTE there does not offload.
//! PostgreSQL keeps the plan in the InitPlans of the level owning the WITH
//! clause, so a tree that does not cover that level, such as a correlated
//! subquery's rescanned for each outer row, does not read the CTE either.
//! A scalar InitPlan the tree joins (`init_plan`) reads under the role of the
//! level whose HAVING compares with it, and is dropped exactly when a
//! reference in that level would be absorbed. Every CTE and InitPlan
//! absorbed is dropped where the CustomScan is created
//! (`materialize::AbsorbedInitPlans`).

use std::ffi::c_void;
use std::{iter, mem, ptr};

use lagodb_core::query_contract::{CteId, OutputId, RelationInstanceId};
use pgrx::pg_sys;

use super::node::{PlannedCte, RelationNode};
use super::set_operation::DerivedRows;
use super::subquery::DerivedEstimate;
use super::{RelationBinding, RelationTreePlanner};
use crate::query_host::planning::candidate::CteRelation;
use crate::query_host::planning::expression::OutputValue;

/// Where PostgreSQL would run a planner scope the tree imported, which
/// decides whether the CTE references in it are absorbed.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ScopeRole {
    /// A scope only the CustomScan runs: the fragment's own, a subquery in
    /// FROM it covers, or the body of a CTE it defines.
    Fragment,
    /// An imported SubPlan, or a scope inside one.
    SubPlan,
}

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
    fn find(&self, plan_id: i32) -> Option<CteId> {
        self.relations
            .iter()
            .position(|relation| relation.plan_id == plan_id)
            .map(CteId::from_index)
    }

    pub(super) fn into_definitions(self) -> Vec<PlannedCte> {
        self.definitions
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
        let column_types = definition
            .columns
            .iter()
            .map(|column| (column.value_type(), column.execution_type()))
            .collect::<Vec<_>>();
        let outputs = column_types
            .into_iter()
            .map(|(value_type, execution_type)| {
                OutputValue::new(self.allocate_output(), value_type, execution_type)
            })
            .collect::<Vec<_>>();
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
        let role = self.enter_role(ScopeRole::Fragment);
        let rows = unsafe { self.build_query_rows(cte.subroot, &targets, estimate) };
        self.role = role;
        let rows = rows?;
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

    /// Make `role` the role of the scopes imported from now on, returning
    /// the role to restore.
    pub(super) fn enter_role(&mut self, role: ScopeRole) -> ScopeRole {
        mem::replace(&mut self.role, role)
    }

    /// Whether the tree covers the level owning each CTE it defines and
    /// absorbs every reference. A reference counts in a scope only the
    /// CustomScan runs, a CTE body included: a CTE read in a scope
    /// PostgreSQL may run as well is computed there again.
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
                .filter(|scope| scope.role == ScopeRole::Fragment)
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
    /// the tree computes, its plan dropped or not.
    pub(super) fn computed_plans(&self) -> Box<[i32]> {
        self.ctes
            .relations
            .iter()
            .map(|cte| cte.plan_id)
            .chain(self.init_plans.iter().map(|&(plan_id, _)| plan_id))
            .collect()
    }

    /// The PostgreSQL plan ids of the InitPlans the tree computes for every
    /// reader: its CTEs, each absorbed ([`Self::absorbs_every_cte`]), and the
    /// scalar InitPlans it joins in a scope only the CustomScan runs.
    pub(super) fn absorbed_init_plans(&self) -> Box<[i32]> {
        let init_plans = self
            .init_plans
            .iter()
            .filter(|&&(_, role)| role == ScopeRole::Fragment)
            .map(|&(plan_id, _)| plan_id);
        self.ctes
            .relations
            .iter()
            .map(|cte| cte.plan_id)
            .chain(init_plans)
            .collect()
    }
}
