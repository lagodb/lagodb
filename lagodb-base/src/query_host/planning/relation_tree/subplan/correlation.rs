//! A correlated subquery's planner scope read without its correlation.
//!
//! PostgreSQL plans the subquery once, with each correlated outer value as a
//! PARAM_EXEC Param that the SubPlan sets per outer row (`build_subplan`,
//! subselect.c). The decorrelated scope reads the subquery's relations
//! without the equalities `inner_column = Param`; their inner columns are
//! joined to the outer arguments, as the grouping columns of a scalar
//! subquery's aggregate or the keys of a boolean one's mark join. The Params then have no
//! setter, so expression lowering declines every other reference to them,
//! wherever PostgreSQL placed it: in this scope or in a subquery nested in it
//! (`subquery_push_qual` pushes `s.c = $n` into a subquery in FROM).

use std::{mem, ptr};

use lagodb_core::expr::PgComparisonOp;
use lagodb_core::expr::pg::{PgExprRef, PgOpExpr};
use lagodb_query::plan::RelationValueRef;
use pgrx::pg_sys;

use super::super::cte::ScopeRole;
use super::super::{RelationNode, RelationTreePlanner};
use crate::query_host::planning::expression::QueryExpressionPlanner;

pub(in crate::query_host::planning::relation_tree) struct ScopeCorrelation {
    outer_root: *mut pg_sys::PlannerInfo,
    subplan: *mut pg_sys::SubPlan,
    correlations: Vec<ParamCorrelation>,
    decorrelated_relations: Vec<DecorrelatedRelation>,
}

/// Completed correlation extraction and decorrelated base-relation row counts
/// for one correlated subquery scope.
pub(super) struct CompletedCorrelationScope {
    correlations: Vec<Correlation>,
    decorrelated_relations: Box<[DecorrelatedRelation]>,
}

#[derive(Clone, Copy)]
struct DecorrelatedRelation {
    relation: *mut pg_sys::RelOptInfo,
    rows: f64,
}

struct DecorrelatedRowsGuard {
    saved: Box<[DecorrelatedRelation]>,
}

impl Drop for DecorrelatedRowsGuard {
    fn drop(&mut self) {
        for entry in self.saved.iter().rev() {
            unsafe {
                (*entry.relation).rows = entry.rows;
            }
        }
    }
}

/// One inner equality `inner = Param` taken out of a scan's restrictions,
/// and the outer value setting Param.
struct ParamCorrelation {
    inner: *mut pg_sys::Expr,
    comparison: PgComparisonOp,
    outer: RelationValueRef,
    parameter: i32,
}

/// A correlation of a completed scope: the inner column, the value the
/// decorrelated input emits for it, the comparison and the outer value.
pub(super) struct Correlation {
    pub(super) inner: *mut pg_sys::Expr,
    pub(super) inner_value: RelationValueRef,
    pub(super) comparison: PgComparisonOp,
    pub(super) outer: RelationValueRef,
}

impl ScopeCorrelation {
    pub(super) const fn new(
        outer_root: *mut pg_sys::PlannerInfo,
        subplan: *mut pg_sys::SubPlan,
    ) -> Self {
        Self {
            outer_root,
            subplan,
            correlations: Vec::new(),
            decorrelated_relations: Vec::new(),
        }
    }

    /// The PARAM_EXEC ids the SubPlan sets: PostgreSQL's own `parParam`.
    pub(in crate::query_host::planning::relation_tree) fn parameters(
        &self,
    ) -> *mut pg_sys::List {
        unsafe { (*self.subplan).parParam }
    }
}

impl CompletedCorrelationScope {
    pub(super) fn correlations(&self) -> &[Correlation] {
        &self.correlations
    }

    /// Evaluate `estimate` while each decorrelated base relation's
    /// `RelOptInfo.rows` reflects its uncorrelated row count rather than
    /// PostgreSQL's Param-filtered SubPlan estimate.
    ///
    /// # Safety
    ///
    /// Every recorded `RelOptInfo` must belong to a live `PlannerInfo` on the
    /// current backend planning thread.
    pub(super) unsafe fn with_decorrelated_rows<R>(
        &self,
        estimate: impl FnOnce() -> R,
    ) -> R {
        let mut saved = Vec::with_capacity(self.decorrelated_relations.len());
        for entry in &self.decorrelated_relations {
            let previous = unsafe { (*entry.relation).rows };
            unsafe {
                (*entry.relation).rows = entry.rows;
            }
            saved.push(DecorrelatedRelation {
                relation: entry.relation,
                rows: previous,
            });
        }
        let _guard = DecorrelatedRowsGuard {
            saved: saved.into_boxed_slice(),
        };
        estimate()
    }
}

impl RelationTreePlanner {
    /// The relation tree of `subplan`'s subquery, planned in `inner_root`,
    /// read without its correlation, and the correlations, each comparing an
    /// inner column with a value `left` emits.
    ///
    /// PostgreSQL re-executes the subquery per outer row, while the tree
    /// reads it once for all of them; like its sublink pull-up
    /// (`convert_EXISTS_sublink_to_join`), a volatile subquery declines. The
    /// walker descends the whole Query.
    pub(super) unsafe fn build_decorrelated_subquery(
        &mut self,
        outer_root: *mut pg_sys::PlannerInfo,
        left: &RelationNode,
        subplan: *mut pg_sys::SubPlan,
        inner_root: *mut pg_sys::PlannerInfo,
    ) -> Option<(RelationNode, CompletedCorrelationScope)> {
        if unsafe { (*subplan).parParam.is_null() }
            || unsafe {
                pg_sys::contain_volatile_functions((*inner_root).parse.cast())
            }
        {
            return None;
        }
        // PostgreSQL may also evaluate this SubPlan where the tree does not.
        let role = self.enter_role(ScopeRole::SubPlan);
        let input = unsafe {
            self.build_scope_subtree(
                inner_root,
                Some(ScopeCorrelation::new(outer_root, subplan)),
                false,
            )
        };
        self.role = role;
        let input = input?;
        let completed =
            unsafe { self.finish_correlations(inner_root, left, &input) }?;
        Some((input, completed))
    }

    /// Take the correlation equalities out of `restrictions` of a relation in
    /// `root`'s decorrelated scope, returning the other restrictions. A
    /// restriction reading a correlated Param in any other form declines.
    pub(in crate::query_host::planning::relation_tree) unsafe fn take_correlations(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        restrictions: *mut pg_sys::List,
    ) -> Option<*mut pg_sys::List> {
        let scope = self.scope(root)?.correlation.as_ref()?;
        let (outer_root, subplan) = (scope.outer_root, scope.subplan);
        let parameters = unsafe { (*subplan).parParam };
        let parameter_count = unsafe { pg_sys::list_length(parameters) };
        let mut correlations = Vec::new();
        let mut uncorrelated = ptr::null_mut();
        for index in 0..unsafe { pg_sys::list_length(restrictions) } {
            let restriction = unsafe { pg_sys::list_nth(restrictions, index) }
                .cast::<pg_sys::RestrictInfo>();
            let clause = unsafe { (*restriction).clause };
            if !unsafe { pg_sys::contain_exec_param(clause.cast(), parameters) } {
                uncorrelated =
                    unsafe { pg_sys::lappend(uncorrelated, restriction.cast()) };
                continue;
            }
            let (inner, parameter, comparison) =
                unsafe { Self::correlation_operands(clause) }?;
            let position = (0..parameter_count).find(|&position| unsafe {
                pg_sys::list_nth_int(parameters, position) == parameter
            })?;
            let argument = unsafe { pg_sys::list_nth((*subplan).args, position) }
                .cast::<pg_sys::Expr>();
            let outer =
                unsafe { self.expressions.inspect_join_value(outer_root, argument) }
                    .ok()?;
            correlations.push(ParamCorrelation {
                inner,
                comparison,
                outer,
                parameter,
            });
        }
        self.scope_mut(root)?
            .correlation
            .as_mut()?
            .correlations
            .extend(correlations);
        Some(uncorrelated)
    }

    /// Record the decorrelated row estimate of one base relation in `root`.
    pub(super) fn record_decorrelated_rows(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        relation: *mut pg_sys::RelOptInfo,
        rows: f64,
    ) -> Option<()> {
        self.scope_mut(root)?
            .correlation
            .as_mut()?
            .decorrelated_relations
            .push(DecorrelatedRelation { relation, rows });
        Some(())
    }

    /// The completed correlation state of `root`'s decorrelated scope, once
    /// its relation tree `input` is built: every correlated Param has an
    /// equality, whose outer value `left` emits and whose inner value
    /// `input` emits, so both consumers join on values their inputs have.
    ///
    /// The equalities come from every scan the scope builds, including the
    /// members of an appendrel, which PostgreSQL gives each a translated
    /// copy of the parent's restriction (`set_append_rel_size`); a member's
    /// columns are not the appendrel's outputs. The scope's joins are inner
    /// (`build_join_level`), so they emit every scan below them.
    unsafe fn finish_correlations(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        left: &RelationNode,
        input: &RelationNode,
    ) -> Option<CompletedCorrelationScope> {
        let correlation = self.scope_mut(root)?.correlation.as_mut()?;
        let parameters = correlation.parameters();
        let covered =
            (0..unsafe { pg_sys::list_length(parameters) }).all(|position| {
                let parameter = unsafe { pg_sys::list_nth_int(parameters, position) };
                correlation
                    .correlations
                    .iter()
                    .any(|correlation| correlation.parameter == parameter)
            });
        if !covered {
            return None;
        }
        let taken = mem::take(&mut correlation.correlations);
        let decorrelated_relations =
            mem::take(&mut correlation.decorrelated_relations).into_boxed_slice();
        let correlations = taken
            .into_iter()
            .map(|correlation| {
                let inner_value = unsafe {
                    self.expressions.inspect_join_value(root, correlation.inner)
                }
                .ok()?;
                (left.emits_value(correlation.outer)
                    && input.emits_value(inner_value))
                .then_some(Correlation {
                    inner: correlation.inner,
                    inner_value,
                    comparison: correlation.comparison,
                    outer: correlation.outer,
                })
            })
            .collect::<Option<Vec<_>>>()?;
        Some(CompletedCorrelationScope {
            correlations,
            decorrelated_relations,
        })
    }

    /// `inner_column = Param` in either argument order: the inner column
    /// expression, the PARAM_EXEC id and the comparison.
    unsafe fn correlation_operands(
        clause: *mut pg_sys::Expr,
    ) -> Option<(*mut pg_sys::Expr, i32, PgComparisonOp)> {
        let operator =
            PgOpExpr::try_from_expr(unsafe { PgExprRef::from_raw(clause) })?;
        let (first, second) = operator.binary_operands()?;
        let (first, second) = (first.as_ptr(), second.as_ptr());
        let parameter = |expression: *mut pg_sys::Expr| {
            let direct =
                unsafe { QueryExpressionPlanner::unwrap_relabel(expression) };
            (unsafe { (*direct).type_ } == pg_sys::NodeTag::T_Param)
                .then(|| direct.cast::<pg_sys::Param>())
                .filter(|&parameter| unsafe {
                    (*parameter).paramkind == pg_sys::ParamKind::PARAM_EXEC
                })
                .map(|parameter| unsafe { (*parameter).paramid })
        };
        let is_column = |expression: *mut pg_sys::Expr| unsafe {
            (*QueryExpressionPlanner::unwrap_relabel(expression)).type_
                == pg_sys::NodeTag::T_Var
        };
        let (inner, parameter) = match (parameter(first), parameter(second)) {
            (None, Some(parameter)) if is_column(first) => (first, parameter),
            (Some(parameter), None) if is_column(second) => (second, parameter),
            _ => return None,
        };
        Some((inner, parameter, operator.comparison_op()))
    }
}
