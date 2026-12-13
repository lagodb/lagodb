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

use std::ffi::c_int;
use std::ptr;

use pgrx::pg_sys;

use super::{RelationNode, RelationTreePlanner};
use crate::query_host::planning::candidate::{DerivedQueryKind, SubqueryRelation};
use crate::query_host::planning::expression::QueryExpressionPlanner;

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
        let attnos = unsafe { Self::restricted_read_columns(subquery.input_rel) }?;
        unsafe {
            self.import_upper_subquery_columns(root, subquery, &attnos, allow_mark)
        }
    }

    /// Import `subquery` of `root`'s scope (query or set operation) exposing
    /// the columns listed in `attnos`, and bind those outputs to
    /// `subquery.range_table_index` in `root`.
    pub(super) unsafe fn import_subquery_columns(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        subquery: SubqueryRelation,
        attnos: &[pg_sys::AttrNumber],
        allow_mark: bool,
    ) -> Option<RelationNode> {
        match subquery.kind {
            DerivedQueryKind::Query => unsafe {
                self.import_upper_subquery_columns(root, subquery, attnos, allow_mark)
            },
            DerivedQueryKind::SetOperation => {
                let rows = unsafe {
                    self.build_set_operation_level(
                        subquery.subroot,
                        DerivedEstimate::of_subquery(subquery.input_rel),
                    )
                }?;
                self.import_derived_rows_attnos(
                    root,
                    subquery.range_table_index,
                    attnos,
                    rows,
                )
            }
        }
    }

    unsafe fn import_upper_subquery_columns(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        subquery: SubqueryRelation,
        attnos: &[pg_sys::AttrNumber],
        allow_mark: bool,
    ) -> Option<RelationNode> {
        let targets = unsafe { Self::subquery_targets(subquery, attnos) }?;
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

    /// The target each subquery column in `attnos` stands for, by attno.
    unsafe fn subquery_targets(
        subquery: SubqueryRelation,
        attnos: &[pg_sys::AttrNumber],
    ) -> Option<Vec<(pg_sys::AttrNumber, *mut pg_sys::Expr)>> {
        let target_list = unsafe { (*(*subquery.subroot).parse).targetList };
        attnos
            .iter()
            .map(|&attno| {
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
        let read = unsafe { Self::read_columns(relation) }?;
        unsafe { Self::restricted_columns_from(relation, read) }
    }

    /// The attnos of `relation` (`expected_varno`) referenced by `expressions`
    /// (for example an appendrel member's `translated_vars`) and by any
    /// restrictions left on `relation`. Rejects any Var belonging to another
    /// relation, whole-row Vars, or complex PlaceHolderVars.
    pub(super) unsafe fn restricted_columns_for_expressions(
        relation: *mut pg_sys::RelOptInfo,
        expressions: impl IntoIterator<Item = *mut pg_sys::Expr>,
        expected_varno: pg_sys::Index,
    ) -> Option<Vec<pg_sys::AttrNumber>> {
        let mut columns = Vec::new();
        let mut seen: *mut pg_sys::Bitmapset = ptr::null_mut();
        for expression in expressions {
            unsafe {
                Self::append_direct_columns_from_node(
                    expression.cast(),
                    Some(expected_varno),
                    &mut seen,
                    &mut columns,
                )
            }?;
        }
        unsafe { Self::restricted_columns_from(relation, columns) }
    }

    unsafe fn restricted_columns_from(
        relation: *mut pg_sys::RelOptInfo,
        read: Vec<*mut pg_sys::Var>,
    ) -> Option<Vec<pg_sys::AttrNumber>> {
        let mut columns = read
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

    /// The columns of a derived relation read above it, each once, in its
    /// target's order: the Vars of the relation's target. The target holds
    /// exactly those, except for the final scan/join relation of a level,
    /// whose target PostgreSQL replaces with the level's scan/join target
    /// (`apply_scanjoin_target_to_paths`, planner.c): there an expression
    /// the level computes over them, such as `t.n * 2`, stands in their
    /// place. A restriction left on the relation may read others
    /// ([`Self::restricted_read_columns`]).
    ///
    /// A scan/join-level no-op `PlaceHolderVar` wrapping a direct column `Var`
    /// (created by `pull_up_simple_subquery` when the enclosing query uses
    /// grouping sets) is unwrapped via [`QueryExpressionPlanner::direct_column_var`];
    /// any complex `PlaceHolderVar` or whole-row `Var` declines.
    pub(super) unsafe fn read_columns(
        relation: *mut pg_sys::RelOptInfo,
    ) -> Option<Vec<*mut pg_sys::Var>> {
        let mut columns = Vec::new();
        let mut seen: *mut pg_sys::Bitmapset = ptr::null_mut();
        unsafe {
            Self::append_direct_columns_from_node(
                (*(*relation).reltarget).exprs.cast(),
                None,
                &mut seen,
                &mut columns,
            )
        }?;
        Some(columns)
    }

    unsafe fn append_direct_columns_from_node(
        node: *mut pg_sys::Node,
        expected_varno: Option<pg_sys::Index>,
        seen: &mut *mut pg_sys::Bitmapset,
        columns: &mut Vec<*mut pg_sys::Var>,
    ) -> Option<()> {
        let read = unsafe {
            pg_sys::pull_var_clause(
                node,
                (pg_sys::PVC_INCLUDE_AGGREGATES
                    | pg_sys::PVC_INCLUDE_WINDOWFUNCS
                    | pg_sys::PVC_INCLUDE_PLACEHOLDERS) as c_int,
            )
        };
        let count = unsafe { pg_sys::list_length(read) };
        for index in 0..count {
            let leaf =
                unsafe { pg_sys::list_nth(read, index) }.cast::<pg_sys::Expr>();
            // A complex/nullable PlaceHolderVar or whole-row Var reads no
            // single output.
            let column = unsafe { QueryExpressionPlanner::direct_column_var(leaf) }?;
            if let Some(varno) = expected_varno
                && unsafe { (*column).varno } as pg_sys::Index != varno
            {
                return None;
            }
            let attno = unsafe { (*column).varattno };
            if unsafe { pg_sys::bms_is_member(i32::from(attno), *seen) } {
                continue;
            }
            *seen = unsafe { pg_sys::bms_add_member(*seen, i32::from(attno)) };
            columns.push(column);
        }
        Some(())
    }
}
