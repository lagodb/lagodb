//! A subquery in FROM with upper stages imported as a derived relation.
//!
//! PostgreSQL never pulls up a subquery with aggregates, GROUP BY, HAVING,
//! window functions or DISTINCT (`is_simple_subquery`, prepjointree.c). It
//! plans the subquery separately as the relation's `subroot` and reads it
//! through a SubqueryScan. The relation tree instead reads the subroot's own
//! relation tree under the subquery's upper stages (`upper`), as one input
//! of the outer tree.
//!
//! An outer Var of the subquery reads one output. A target that is a
//! grouping expression, an Aggref, a WindowFunc or a DISTINCT target is an
//! output already; any other target is computed by a projection at the
//! relation's exit, so that
//! an outer join NULL-extends it with the subquery's row, as SubqueryScan's
//! projection below a PostgreSQL join does: `coalesce(max(v), 0)` evaluated
//! above the join instead would read 0 for an unmatched row.
//!
//! Admission is local to the subquery relation and its own planner scope:
//! no LATERAL reference, and a query whose rows are exactly its upper
//! stages'. A
//! restriction PostgreSQL left on the relation, such as one reading a window
//! output, filters the relation in the outer scope. Each imported subquery
//! therefore yields the relation PostgreSQL would scan, whatever it is
//! nested in, and a grouped subquery in the subquery's own FROM is imported
//! the same way. The contracts spanning scopes hold at any depth: OutputIds
//! and ScanIds are allocated tree-wide, plan estimates are keyed by
//! aggregate depth, and `set_plan_references` pulls up the range tables of
//! every subquery nested in an omitted one (`add_rtes_to_flat_rtable`
//! recursing, setrefs.c).

use std::ptr;

use pgrx::pg_sys;

use super::{RelationNode, RelationTreePlanner};
use crate::query_host::planning::candidate::{
    SingleRelationCandidate, SubqueryRelation,
};
use crate::query_host::planning::expression::{ExpressionScope, PredicateDomain};

/// When a derived relation has an exit projection.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum DerivedExit {
    /// Only for a column computed over the outputs: a subquery in FROM,
    /// whose outer columns may read the outputs directly.
    WhenComputed,
    /// Always, with one new output per column in column order: a set
    /// operation input, whose columns are its exit's outputs by position.
    Always,
}

/// The rows and width PostgreSQL estimates for a derived relation.
#[derive(Clone, Copy)]
pub(super) struct DerivedEstimate {
    pub(super) rows: f64,
    pub(super) width: i32,
}

impl DerivedEstimate {
    /// PostgreSQL's estimate of `relation`, whose size it has set.
    pub(super) unsafe fn of(relation: *mut pg_sys::RelOptInfo) -> Self {
        // SAFETY: build_simple_rel gives every base and member relation a
        // reltarget.
        Self {
            rows: unsafe { (*relation).rows },
            width: unsafe { (*(*relation).reltarget).width },
        }
    }

    /// PostgreSQL's estimate of the subquery `relation` reads, before the
    /// restrictions left on the relation (`set_subquery_size_estimates`).
    pub(super) unsafe fn of_subquery(relation: *mut pg_sys::RelOptInfo) -> Self {
        Self {
            rows: unsafe { (*relation).tuples },
            ..unsafe { Self::of(relation) }
        }
    }
}

impl RelationTreePlanner {
    /// The subquery `subquery` of `root`'s scope as a derived relation.
    pub(super) unsafe fn build_upper_subquery(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        subquery: SubqueryRelation,
        allow_mark: bool,
    ) -> Option<RelationNode> {
        let targets = unsafe { Self::read_targets(subquery) }?;
        let estimate = unsafe { DerivedEstimate::of_subquery(subquery.input_rel) };
        let (input, outputs) = unsafe {
            self.build_upper_relation(
                subquery.subroot,
                &targets,
                DerivedExit::WhenComputed,
                estimate,
                allow_mark,
            )
        }?;
        self.expressions.add_relation_outputs(
            root,
            subquery.range_table_index,
            outputs,
        )?;
        Some(RelationNode::Subquery {
            root,
            range_table_index: subquery.range_table_index,
            input: Box::new(input),
        })
    }

    /// `relation`, a subquery or CTE reference read as the derived relation
    /// `node`, under the restrictions PostgreSQL left on it: for a subquery
    /// those unsafe to push into it, such as a comparison of a window
    /// output; for a CTE reference all of them, as its CteScan applies them.
    /// They read its outer Vars, so its outputs must be registered.
    pub(super) unsafe fn restrict_relation(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        relation: *mut pg_sys::RelOptInfo,
        node: RelationNode,
    ) -> Option<RelationNode> {
        let restrictions = unsafe { (*relation).baserestrictinfo };
        if restrictions.is_null() {
            return Some(node);
        }
        if !unsafe { SingleRelationCandidate::restrictions_are_safe(relation) } {
            return None;
        }
        let count = unsafe { pg_sys::list_length(restrictions) };
        let mut predicates = Vec::with_capacity(count as usize);
        for index in 0..count {
            let restriction = unsafe { pg_sys::list_nth(restrictions, index) }
                .cast::<pg_sys::RestrictInfo>();
            predicates.push(
                unsafe {
                    self.expressions.lower(
                        (*restriction).clause.cast(),
                        ExpressionScope::predicate(root, PredicateDomain::Exact),
                    )
                }
                .ok()?,
            );
        }
        Some(RelationNode::Filter {
            input: Box::new(node),
            predicates,
            estimated_rows: unsafe { (*relation).rows },
        })
    }

    /// The target each subquery column the outer query reads stands for, by
    /// attno.
    unsafe fn read_targets(
        subquery: SubqueryRelation,
    ) -> Option<Vec<(pg_sys::AttrNumber, *mut pg_sys::Expr)>> {
        let target_list = unsafe { (*(*subquery.subroot).parse).targetList };
        unsafe { Self::restricted_read_columns(subquery.input_rel) }?
            .into_iter()
            .map(|attno| {
                let target = unsafe { pg_sys::get_tle_by_resno(target_list, attno) };
                (!target.is_null()).then(|| (attno, unsafe { (*target).expr }))
            })
            .collect()
    }

    /// The attnos of the columns of a derived relation [`Self::restrict_relation`]
    /// filters: those read above it, in its target's order, then those only
    /// its restrictions read, which PostgreSQL leaves out of the target. Its
    /// unused outputs are the rest (`remove_unused_subquery_outputs`,
    /// allpaths.c), as a restriction comparing a window output keeps reading
    /// it above the subquery.
    pub(super) unsafe fn restricted_read_columns(
        relation: *mut pg_sys::RelOptInfo,
    ) -> Option<Vec<pg_sys::AttrNumber>> {
        let mut columns = unsafe { Self::read_columns(relation) }?
            .into_iter()
            .map(|column| unsafe { (*column).varattno })
            .collect::<Vec<_>>();
        let relid = unsafe { (*relation).relid };
        let restrictions = unsafe { (*relation).baserestrictinfo };
        let mut restricted = ptr::null_mut();
        for index in 0..unsafe { pg_sys::list_length(restrictions) } {
            let restriction = unsafe { pg_sys::list_nth(restrictions, index) }
                .cast::<pg_sys::RestrictInfo>();
            unsafe {
                pg_sys::pull_varattnos(
                    (*restriction).clause.cast(),
                    relid,
                    &mut restricted,
                );
            }
        }
        for &attno in &columns {
            restricted = unsafe {
                pg_sys::bms_del_member(
                    restricted,
                    i32::from(attno) - pg_sys::FirstLowInvalidHeapAttributeNumber,
                )
            };
        }
        let mut member = -1;
        loop {
            member = unsafe { pg_sys::bms_next_member(restricted, member) };
            if member < 0 {
                break;
            }
            let attno = (member + pg_sys::FirstLowInvalidHeapAttributeNumber)
                as pg_sys::AttrNumber;
            // A whole-row restriction reads no single output.
            if attno <= 0 {
                return None;
            }
            columns.push(attno);
        }
        Some(columns)
    }

    /// The columns of a derived relation read above it. The relation's
    /// target holds exactly those, each a Var of the relation; a restriction
    /// left on the relation may read others
    /// ([`Self::restricted_read_columns`]).
    pub(super) unsafe fn read_columns(
        relation: *mut pg_sys::RelOptInfo,
    ) -> Option<Vec<*mut pg_sys::Var>> {
        let read = unsafe { (*(*relation).reltarget).exprs };
        let count = unsafe { pg_sys::list_length(read) };
        let mut columns = Vec::with_capacity(count as usize);
        for index in 0..count {
            let expression =
                unsafe { pg_sys::list_nth(read, index) }.cast::<pg_sys::Expr>();
            // A PlaceHolderVar or a whole-row Var reads no single output.
            if unsafe { (*expression).type_ } != pg_sys::NodeTag::T_Var {
                return None;
            }
            let column = expression.cast::<pg_sys::Var>();
            if unsafe { (*column).varattno } <= 0 {
                return None;
            }
            columns.push(column);
        }
        Some(columns)
    }
}
