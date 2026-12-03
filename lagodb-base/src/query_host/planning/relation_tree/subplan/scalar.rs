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

use std::ffi::c_int;
use std::ptr;

use lagodb_core::expr::ExprType;
use lagodb_query::plan::{
    AggCall, ExecutionExpr, JoinKey, JoinType, OutputId, RelationValueRef,
};
use pgrx::pg_sys;

use super::super::{RelationNode, RelationTreePlanner};
use super::correlation::ScopeCorrelation;
use crate::query_host::planning::aggregate_block::AggregateBlockBuilder;
use crate::query_host::planning::expression::{
    ExpressionScope, OutputCatalog, PredicateDomain,
};
use crate::query_host::planning::query_shape::QueryShape;

/// A restriction comparing a value with a correlated scalar subquery.
#[derive(Clone, Copy)]
pub(in crate::query_host::planning::relation_tree) struct LiftedScalarSubPlan {
    restriction: *mut pg_sys::RestrictInfo,
    subplan: *mut pg_sys::SubPlan,
    inner_root: *mut pg_sys::PlannerInfo,
}

impl LiftedScalarSubPlan {
    pub(in crate::query_host::planning::relation_tree) const fn restriction(
        self,
    ) -> *mut pg_sys::RestrictInfo {
        self.restriction
    }
}

/// The SubPlan of the lowered restriction, read as the subquery's value over
/// the joined aggregate's outputs.
struct ScalarSubqueryCatalog {
    subplan: *mut pg_sys::SubPlan,
    value: ExecutionExpr,
}

impl OutputCatalog for ScalarSubqueryCatalog {
    unsafe fn resolve_output(
        &self,
        expression: *mut pg_sys::Expr,
    ) -> Option<&ExecutionExpr> {
        // Lowering walks the restriction's own tree, so the SubPlan is this
        // exact node.
        ptr::eq(expression.cast::<pg_sys::SubPlan>(), self.subplan)
            .then_some(&self.value)
    }

    /// The value is compared in the exact domain, where a NUMERIC aggregate
    /// output compares only as a fixed decimal, whose `DecimalOutput` carries
    /// its type; an output of any other representation declines there.
    fn output_execution_type(&self, _output: OutputId) -> Option<ExprType> {
        None
    }
}

impl RelationTreePlanner {
    /// An operator clause one of whose two arguments is an EXPR_SUBLINK
    /// SubPlan, the other containing no SubPlan.
    pub(in crate::query_host::planning::relation_tree) unsafe fn extract_scalar_subplan(
        root: *mut pg_sys::PlannerInfo,
        restriction: *mut pg_sys::RestrictInfo,
    ) -> Option<LiftedScalarSubPlan> {
        let clause = unsafe { (*restriction).clause };
        if unsafe { (*clause).type_ } != pg_sys::NodeTag::T_OpExpr {
            return None;
        }
        let arguments = unsafe { (*clause.cast::<pg_sys::OpExpr>()).args };
        if unsafe { pg_sys::list_length(arguments) } != 2 {
            return None;
        }
        let [first, second] = [0, 1].map(|index| unsafe {
            pg_sys::list_nth(arguments, index).cast::<pg_sys::Node>()
        });
        let is_scalar_subplan = |node: *mut pg_sys::Node| unsafe {
            (*node).type_ == pg_sys::NodeTag::T_SubPlan
                && (*node.cast::<pg_sys::SubPlan>()).subLinkType
                    == pg_sys::SubLinkType::EXPR_SUBLINK
        };
        let (subplan, other) = if is_scalar_subplan(first) {
            (first, second)
        } else if is_scalar_subplan(second) {
            (second, first)
        } else {
            return None;
        };
        if unsafe { pg_sys::contain_subplans(other) } {
            return None;
        }
        let subplan = subplan.cast::<pg_sys::SubPlan>();
        let inner_root = unsafe { Self::subplan_root(root, subplan) }?;
        Some(LiftedScalarSubPlan {
            restriction,
            subplan,
            inner_root,
        })
    }

    /// Replace `left`'s restriction over the subquery with a LEFT join to the
    /// subquery's grouped aggregate and a Filter over the joined value.
    pub(in crate::query_host::planning::relation_tree) unsafe fn wrap_scalar_subplan(
        &mut self,
        outer_root: *mut pg_sys::PlannerInfo,
        left: RelationNode,
        lifted: LiftedScalarSubPlan,
        estimated_rows: f64,
    ) -> Option<RelationNode> {
        let LiftedScalarSubPlan {
            restriction,
            subplan,
            inner_root,
        } = lifted;
        let parameters = unsafe { (*subplan).parParam };
        // PostgreSQL re-executes the subquery per outer row, while the join
        // evaluates it once for every outer row of a group; like its sublink
        // pull-up (`convert_EXISTS_sublink_to_join`), decline volatile
        // subqueries. The walker descends the whole Query.
        if parameters.is_null()
            || !unsafe { (*subplan).testexpr.is_null() }
            || !QueryShape::new(unsafe { &*(*inner_root).parse })
                .supports_scalar_aggregate_subquery()
            || unsafe {
                pg_sys::contain_volatile_functions((*inner_root).parse.cast())
            }
        {
            return None;
        }
        let target = unsafe { Self::scalar_target(inner_root) }?;
        let input = unsafe {
            self.build_scope_subtree(
                inner_root,
                Some(ScopeCorrelation::new(outer_root, subplan)),
                false,
            )
        }?;
        let completed = self.finish_correlations(inner_root)?;
        let correlations = completed.correlations();
        if correlations
            .iter()
            .any(|correlation| !left.emits_value(correlation.outer))
        {
            return None;
        }

        let first_output = self.next_output;
        let mut block = AggregateBlockBuilder::new(
            inner_root,
            &mut self.expressions,
            first_output,
        );
        let mut keys = Vec::with_capacity(correlations.len());
        for correlation in correlations {
            let opno = correlation.comparison.opno;
            let output = match block.group_output(correlation.inner) {
                Some(output) => output,
                None => {
                    let hashable = unsafe {
                        pg_sys::op_hashjoinable(
                            opno,
                            pg_sys::exprType(correlation.inner.cast()),
                        )
                    };
                    unsafe { block.add_group(correlation.inner, opno, hashable) }?
                }
            };
            let value_type = block.group(output)?.result_type();
            keys.push(
                JoinKey::try_new(
                    correlation.outer,
                    RelationValueRef::Output { output, value_type },
                    correlation.comparison,
                )
                .ok()?,
            );
        }
        let references = unsafe {
            pg_sys::pull_var_clause(
                target.cast(),
                pg_sys::PVC_INCLUDE_AGGREGATES as c_int,
            )
        };
        for index in 0..unsafe { pg_sys::list_length(references) } {
            let reference =
                unsafe { pg_sys::list_nth(references, index) }.cast::<pg_sys::Expr>();
            if unsafe { (*reference).type_ } != pg_sys::NodeTag::T_Aggref {
                return None;
            }
            unsafe { block.aggregate_output(reference) }?;
        }
        let value = unsafe { block.lower_over_outputs(target.cast(), None) }?;
        if !Self::is_null_on_empty(&value, &block) {
            return None;
        }
        let aggregate_rows = unsafe {
            completed.with_decorrelated_rows(|| {
                block.estimate_groups(input.estimated_rows())
            })
        };
        let (groups, aggregates) = block.into_parts();
        self.next_output = first_output + groups.len() + aggregates.len();
        for key in &keys {
            self.expressions.record_join_key(*key).ok()?;
        }

        let aggregate =
            RelationNode::aggregate(input, groups, aggregates, aggregate_rows);
        let catalog = ScalarSubqueryCatalog { subplan, value };
        let predicate = unsafe {
            self.expressions.lower(
                (*restriction).clause.cast(),
                ExpressionScope::relation_predicate(
                    outer_root,
                    &catalog,
                    PredicateDomain::Exact,
                ),
            )
        }
        .ok()?;
        // Groups are distinct, so each outer row matches at most one. The
        // keys cover every group, which is what makes this LEFT join yield
        // the subquery's value per outer row.
        let outer_rows = left.estimated_rows();
        Some(RelationNode::Filter {
            input: Box::new(RelationNode::Join {
                join_type: JoinType::Left,
                left: Box::new(left),
                right: Box::new(aggregate),
                keys,
                on_filters: Vec::new(),
                null_aware: false,
                mark_filter: None,
                estimated_key_rows: outer_rows,
                estimated_rows: outer_rows,
            }),
            predicates: vec![predicate],
            estimated_rows,
        })
    }

    /// The subquery's one output expression.
    unsafe fn scalar_target(
        inner_root: *mut pg_sys::PlannerInfo,
    ) -> Option<*mut pg_sys::Expr> {
        let target_list = unsafe { (*(*inner_root).parse).targetList };
        let mut targets = (0..unsafe { pg_sys::list_length(target_list) })
            .map(|index| unsafe {
                pg_sys::list_nth(target_list, index).cast::<pg_sys::TargetEntry>()
            })
            .filter(|&target| unsafe { !(*target).resjunk });
        let target = targets.next()?;
        targets.next().is_none().then(|| unsafe { (*target).expr })
    }

    /// Whether `value` is NULL whenever the aggregate reads no row: an
    /// aggregate output NULL on empty input, or strict decimal arithmetic of
    /// such an output with a constant. The target then reads a single
    /// aggregate.
    fn is_null_on_empty(
        value: &ExecutionExpr,
        block: &AggregateBlockBuilder<'_>,
    ) -> bool {
        match value {
            ExecutionExpr::Output(output)
            | ExecutionExpr::DecimalOutput { output, .. } => block
                .aggregate(*output)
                .is_some_and(AggCall::is_null_on_empty),
            ExecutionExpr::DecimalArithmetic { left, right, .. } => {
                let constant = |operand: &ExecutionExpr| {
                    matches!(operand, ExecutionExpr::DecimalValue { .. })
                };
                (Self::is_null_on_empty(left, block) && constant(right))
                    || (constant(left) && Self::is_null_on_empty(right, block))
            }
            _ => false,
        }
    }
}
