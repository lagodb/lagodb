//! Correlated scalar subqueries decorrelated into a LEFT join to an aggregate.
//!
//! PostgreSQL never pulls up an EXPR_SUBLINK. It plans the subquery once and
//! runs it per outer row, after setting PARAM_EXEC `parParam[i]` to the value
//! of `args[i]` (`build_subplan`, subselect.c). When each such Param occurs
//! only in inner equalities `inner_column = Param`, the subquery's value for
//! an outer row is its aggregate over the inner rows whose columns equal that
//! row's arguments. Grouping the aggregate by those inner columns and
//! LEFT-joining it on `argument = group` yields that value for every outer
//! row with a matching group. An outer row without one reads NULL, which is
//! the subquery's value over no rows only when the target is NULL on empty
//! input: an aggregate other than COUNT, alone or in strict decimal
//! arithmetic with constants. COUNT and every target that maps NULL to a
//! value decline.
//!
//! The subquery's relations are read without the correlation equalities
//! ([`ScopeCorrelation`]); a correlated Param anywhere else declines. Its
//! joins must be inner joins: an equality on a relation an outer join
//! NULL-extends does not commute with grouping above that join.
//!
//! Each outer row matches at most one group, so the joins give every outer
//! row the value its SubPlan would, wherever the SubPlan sits in the
//! restriction, and a restriction reading several is joined to each
//! subquery in turn, as DataFusion's `ScalarSubqueryToJoin` does. The value
//! is computed for every outer row, which is no difference where PostgreSQL
//! leaves the order of evaluation open, as in AND and OR; under a CASE or a
//! COALESCE, whose branches PostgreSQL evaluates only for the rows reaching
//! them, the restriction declines.

use std::ffi::{c_int, c_void};
use std::ptr;

use lagodb_core::expr::ExprType;
use lagodb_query::plan::{
    AggCall, ExecutionExpr, JoinKey, JoinType, OutputId, RelationValueRef,
};
use pgrx::pg_sys;

use super::super::{RelationNode, RelationTreePlanner};
use crate::query_host::planning::aggregate_stage::AggregateStageBuilder;
use crate::query_host::planning::expression::{
    ExpressionScope, OutputCatalog, PredicateDomain,
};
use crate::query_host::planning::query_shape::QueryShape;

/// A restriction reading correlated scalar subqueries.
pub(in crate::query_host::planning::relation_tree) struct LiftedScalarSubPlans {
    restriction: *mut pg_sys::RestrictInfo,
    subplans: Vec<ScalarSubPlan>,
}

impl LiftedScalarSubPlans {
    pub(in crate::query_host::planning::relation_tree) const fn restriction(
        &self,
    ) -> *mut pg_sys::RestrictInfo {
        self.restriction
    }
}

/// One EXPR_SUBLINK SubPlan of a restriction, with the planner its subquery
/// was planned in.
#[derive(Clone, Copy)]
struct ScalarSubPlan {
    subplan: *mut pg_sys::SubPlan,
    inner_root: *mut pg_sys::PlannerInfo,
}

/// The SubPlans of the lowered restriction, each read as its subquery's
/// value over the joined aggregate's outputs.
struct ScalarSubqueryCatalog {
    values: Vec<(*mut pg_sys::SubPlan, ExecutionExpr)>,
}

impl OutputCatalog for ScalarSubqueryCatalog {
    unsafe fn resolve_output(
        &self,
        expression: *mut pg_sys::Expr,
    ) -> Option<&ExecutionExpr> {
        // Lowering walks the restriction's own tree, so a SubPlan is one of
        // these exact nodes.
        self.values
            .iter()
            .find(|(subplan, _)| {
                ptr::eq(expression.cast::<pg_sys::SubPlan>(), *subplan)
            })
            .map(|(_, value)| value)
    }

    /// The value is compared in the exact domain, where a NUMERIC aggregate
    /// output compares only as a fixed decimal, whose `DecimalOutput` carries
    /// its type; an output of any other representation declines there.
    fn output_execution_type(&self, _output: OutputId) -> Option<ExprType> {
        None
    }
}

impl RelationTreePlanner {
    /// A restriction whose SubPlans are all EXPR_SUBLINK SubPlans, none under
    /// a CASE or COALESCE (see the module).
    pub(in crate::query_host::planning::relation_tree) unsafe fn extract_scalar_subplans(
        root: *mut pg_sys::PlannerInfo,
        restriction: *mut pg_sys::RestrictInfo,
    ) -> Option<LiftedScalarSubPlans> {
        let mut subplans = Vec::<*mut pg_sys::SubPlan>::new();
        if unsafe {
            Self::scalar_subplan_walker(
                (*restriction).clause.cast(),
                (&raw mut subplans).cast(),
            )
        } {
            return None;
        }
        let subplans = subplans
            .into_iter()
            .map(|subplan| {
                Some(ScalarSubPlan {
                    subplan,
                    inner_root: unsafe { Self::subplan_root(root, subplan) }?,
                })
            })
            .collect::<Option<Vec<_>>>()?;
        (!subplans.is_empty()).then_some(LiftedScalarSubPlans {
            restriction,
            subplans,
        })
    }

    /// Collect the SubPlans of an expression into the vector `context`
    /// points to; true, ending the walk, at one that cannot be lifted.
    unsafe extern "C-unwind" fn scalar_subplan_walker(
        node: *mut pg_sys::Node,
        context: *mut c_void,
    ) -> bool {
        if node.is_null() {
            return false;
        }
        match unsafe { (*node).type_ } {
            pg_sys::NodeTag::T_SubPlan => {
                let subplan = node.cast::<pg_sys::SubPlan>();
                if unsafe { (*subplan).subLinkType }
                    != pg_sys::SubLinkType::EXPR_SUBLINK
                    || !unsafe { (*subplan).testexpr.is_null() }
                {
                    return true;
                }
                let subplans =
                    unsafe { &mut *context.cast::<Vec<*mut pg_sys::SubPlan>>() };
                subplans.push(subplan);
                // Its arguments are the outer values of its correlation,
                // which the join reads as columns.
                false
            }
            // An AlternativeSubPlan is a boolean SubLink's.
            pg_sys::NodeTag::T_AlternativeSubPlan => true,
            pg_sys::NodeTag::T_CaseExpr | pg_sys::NodeTag::T_CoalesceExpr => unsafe {
                pg_sys::contain_subplans(node)
            },
            _ => unsafe {
                pg_sys::expression_tree_walker(
                    node,
                    Some(Self::scalar_subplan_walker),
                    context,
                )
            },
        }
    }

    /// Replace `left`'s restriction over the subqueries with a LEFT join to
    /// each subquery's grouped aggregate and a Filter over the joined
    /// values.
    pub(in crate::query_host::planning::relation_tree) unsafe fn wrap_scalar_subplans(
        &mut self,
        outer_root: *mut pg_sys::PlannerInfo,
        left: RelationNode,
        lifted: LiftedScalarSubPlans,
        estimated_rows: f64,
    ) -> Option<RelationNode> {
        let mut current = left;
        let mut values = Vec::with_capacity(lifted.subplans.len());
        for scalar in lifted.subplans {
            let (joined, value) =
                unsafe { self.join_scalar_subquery(outer_root, current, scalar) }?;
            current = joined;
            values.push((scalar.subplan, value));
        }
        let catalog = ScalarSubqueryCatalog { values };
        let predicate = unsafe {
            self.expressions.lower(
                (*lifted.restriction).clause.cast(),
                ExpressionScope::relation_predicate(
                    outer_root,
                    &catalog,
                    PredicateDomain::Exact,
                ),
            )
        }
        .ok()?;
        if !unsafe {
            self.keeps_equivalences(outer_root, (*lifted.restriction).clause.cast())
        } {
            return None;
        }
        Some(RelationNode::Filter {
            input: Box::new(current),
            predicates: vec![predicate],
            estimated_rows,
        })
    }

    /// `left` LEFT joined to the grouped aggregate of `scalar`'s subquery,
    /// and the subquery's value over the joined outputs.
    unsafe fn join_scalar_subquery(
        &mut self,
        outer_root: *mut pg_sys::PlannerInfo,
        left: RelationNode,
        scalar: ScalarSubPlan,
    ) -> Option<(RelationNode, ExecutionExpr)> {
        let ScalarSubPlan {
            subplan,
            inner_root,
        } = scalar;
        if !unsafe { QueryShape::of_level(&*inner_root) }
            .supports_scalar_aggregate_subquery()
        {
            return None;
        }
        let target = unsafe { Self::scalar_target(inner_root) }?;
        let (input, completed) = unsafe {
            self.build_decorrelated_subquery(outer_root, &left, subplan, inner_root)
        }?;
        let correlations = completed.correlations();

        let first_output = self.next_output;
        let mut stage = AggregateStageBuilder::new(
            inner_root,
            &mut self.expressions,
            first_output,
        );
        let mut keys = Vec::with_capacity(correlations.len());
        for correlation in correlations {
            let opno = correlation.comparison.opno;
            let output = match stage.group_output(correlation.inner) {
                Some(output) => output,
                None => {
                    let hashable = unsafe {
                        pg_sys::op_hashjoinable(
                            opno,
                            pg_sys::exprType(correlation.inner.cast()),
                        )
                    };
                    unsafe { stage.add_group(correlation.inner, opno, hashable) }?
                }
            };
            let group = stage.group(output)?;
            keys.push(
                JoinKey::try_new(
                    correlation.outer,
                    RelationValueRef::Output {
                        output,
                        value_type: group.result_type(),
                        execution_type: group.execution_type(),
                    },
                    correlation.comparison,
                )
                .ok()?,
            );
        }
        let references = unsafe {
            pg_sys::pull_var_clause(
                target.cast(),
                (pg_sys::PVC_INCLUDE_AGGREGATES
                    | pg_sys::PVC_INCLUDE_WINDOWFUNCS
                    | pg_sys::PVC_INCLUDE_PLACEHOLDERS) as c_int,
            )
        };
        for index in 0..unsafe { pg_sys::list_length(references) } {
            let reference =
                unsafe { pg_sys::list_nth(references, index) }.cast::<pg_sys::Expr>();
            if unsafe { (*reference).type_ } != pg_sys::NodeTag::T_Aggref {
                return None;
            }
            unsafe { stage.aggregate_output(reference) }?;
        }
        let value = unsafe { stage.lower_over_outputs(target.cast(), None) }?;
        if !Self::is_null_on_empty(&value, &stage) {
            return None;
        }
        let aggregate_rows = unsafe {
            completed.with_decorrelated_rows(|| {
                stage.estimate_groups(input.estimated_rows())
            })
        };
        self.next_output = first_output + stage.output_count();
        let parts = stage.into_parts()?;
        for key in &keys {
            self.expressions.record_join_key(*key).ok()?;
        }

        let aggregate = RelationNode::aggregate(input, parts, aggregate_rows);
        // Groups are distinct, so each outer row matches at most one. The
        // keys cover every group, which is what makes this LEFT join yield
        // the subquery's value per outer row.
        let outer_rows = left.estimated_rows();
        let joined = RelationNode::Join {
            join_type: JoinType::Left,
            left: Box::new(left),
            right: Box::new(aggregate),
            keys,
            on_filters: Vec::new(),
            null_aware: false,
            mark: None,
            prefers_right_build: false,
            estimated_key_rows: outer_rows,
            estimated_rows: outer_rows,
        };
        Some((joined, value))
    }

    /// The subquery's one output expression.
    pub(in crate::query_host::planning::relation_tree) unsafe fn scalar_target(
        inner_root: *mut pg_sys::PlannerInfo,
    ) -> Option<*mut pg_sys::Expr> {
        let mut targets =
            unsafe { Self::output_targets((*(*inner_root).parse).targetList) };
        let (_, target) = targets.next()?;
        targets.next().is_none().then_some(target)
    }

    /// Whether `value` is NULL whenever the aggregate reads no row: an
    /// aggregate output NULL on empty input, or strict decimal arithmetic of
    /// such an output with a constant. The target then reads a single
    /// aggregate.
    fn is_null_on_empty(
        value: &ExecutionExpr,
        stage: &AggregateStageBuilder<'_>,
    ) -> bool {
        match value {
            ExecutionExpr::Output(output)
            | ExecutionExpr::DecimalOutput { output, .. } => stage
                .aggregate(*output)
                .is_some_and(AggCall::is_null_on_empty),
            ExecutionExpr::DecimalArithmetic { left, right, .. } => {
                let constant = |operand: &ExecutionExpr| {
                    matches!(operand, ExecutionExpr::DecimalValue { .. })
                };
                (Self::is_null_on_empty(left, stage) && constant(right))
                    || (constant(left) && Self::is_null_on_empty(right, stage))
            }
            _ => false,
        }
    }
}
