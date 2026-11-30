//! Join-key recognition: PostgreSQL equality clauses between relation-tree
//! inputs, read as scan columns or imported subquery outputs.

use lagodb_core::expr::pg::{PgExprRef, PgOpExpr};
use lagodb_core::expr::{ColumnRef, ExprType};
use lagodb_query::plan::{JoinKey, RelationValueRef};
use pgrx::pg_sys;

use super::{ExpressionDecline, ExpressionPlanResult, QueryExpressionPlanner};

impl QueryExpressionPlanner {
    /// Inspect a direct join-key value without changing the eventual scan
    /// projection: a scan column through type-preserving RelabelType
    /// wrappers, or an imported subquery's column read as its output in the
    /// output's own type. PlaceHolderVar remains outside the query executor
    /// contract.
    pub(in crate::query_host::planning) unsafe fn inspect_join_value(
        &self,
        source_root: *mut pg_sys::PlannerInfo,
        expression: *mut pg_sys::Expr,
    ) -> ExpressionPlanResult<RelationValueRef> {
        let direct = unsafe { Self::unwrap_relabel(expression) };
        if unsafe { (*direct).type_ } != pg_sys::NodeTag::T_Var {
            return Err(ExpressionDecline::InvalidShape);
        }
        let var = unsafe { &*direct.cast::<pg_sys::Var>() };
        if var.varlevelsup != 0 || var.varattno <= 0 {
            return Err(ExpressionDecline::UnsupportedSource);
        }
        let Some(scan) = self.sources.resolve(source_root, var.varno) else {
            let output = self
                .sources
                .relation_output(source_root, var.varno, var.varattno)
                .ok_or(ExpressionDecline::UnsupportedSource)?;
            if output.value_type() != Self::expr_type(expression) {
                return Err(ExpressionDecline::UnsupportedSemantics);
            }
            return Ok(RelationValueRef::Output {
                output: output.output(),
                value_type: output.value_type(),
            });
        };
        let declared_type = ExprType {
            type_oid: var.vartype,
            typmod: var.vartypmod,
            collation: var.varcollid,
        };
        let column = ColumnRef {
            scan,
            attno: var.varattno,
            declared_type,
            value_type: Self::expr_type(expression),
        };
        if !column.has_binary_compatible_value() {
            return Err(ExpressionDecline::UnsupportedSemantics);
        }
        Ok(RelationValueRef::Column(column))
    }

    /// Translate one PostgreSQL equality expression into the shared join-key
    /// contract without registering either input column. Relation-tree key
    /// orientation is the single commit point, including EC substitutions.
    pub(in crate::query_host::planning) unsafe fn lower_join_key(
        &self,
        source_root: *mut pg_sys::PlannerInfo,
        expression: *mut pg_sys::Node,
    ) -> ExpressionPlanResult<JoinKey> {
        let operator = PgOpExpr::try_from_expr(unsafe {
            PgExprRef::from_raw(expression.cast())
        })
        .ok_or(ExpressionDecline::InvalidShape)?;
        let (left, right) = operator
            .binary_operands()
            .ok_or(ExpressionDecline::InvalidShape)?;
        let left = unsafe { self.inspect_join_value(source_root, left.as_ptr()) }?;
        let right = unsafe { self.inspect_join_value(source_root, right.as_ptr()) }?;
        let comparison = operator.comparison_op();
        if Self::same_relation(left, right)
            || !unsafe {
                pg_sys::op_hashjoinable(comparison.opno, left.value_type().type_oid)
            }
        {
            return Err(ExpressionDecline::UnsupportedSemantics);
        }
        JoinKey::try_new(left, right, comparison)
            .map_err(|_| ExpressionDecline::UnsupportedSemantics)
    }

    /// Translate the equality carried by an ANY/IN SubPlan. PostgreSQL's
    /// `build_subplan` has replaced the parser's PARAM_SUBLINK with the
    /// PARAM_EXEC recorded in `SubPlan::paramIds`, so the two column endpoints
    /// must be validated and resolved in different PlannerInfo namespaces.
    ///
    /// # Safety
    ///
    /// Both planner roots, `subplan`, and `inner_output` must remain live for
    /// the current PostgreSQL planning callback.
    pub(in crate::query_host::planning) unsafe fn lower_subplan_join_key(
        &self,
        outer_root: *mut pg_sys::PlannerInfo,
        inner_root: *mut pg_sys::PlannerInfo,
        subplan: *mut pg_sys::SubPlan,
        inner_output: *mut pg_sys::Expr,
    ) -> ExpressionPlanResult<JoinKey> {
        if unsafe { pg_sys::list_length((*subplan).paramIds) } != 1 {
            return Err(ExpressionDecline::InvalidShape);
        }
        let operator = unsafe { PgExprRef::from_raw_opt((*subplan).testexpr.cast()) }
            .and_then(PgOpExpr::try_from_expr)
            .ok_or(ExpressionDecline::InvalidShape)?;
        let (first, second) = operator
            .binary_operands()
            .ok_or(ExpressionDecline::InvalidShape)?;
        let (first, second) = (first.as_ptr(), second.as_ptr());
        let first_direct = unsafe { Self::unwrap_relabel(first) };
        let second_direct = unsafe { Self::unwrap_relabel(second) };
        let subplan_param_id =
            unsafe { pg_sys::list_nth_int((*subplan).paramIds, 0) };
        let outer_expression = match (unsafe { (*first_direct).type_ }, unsafe {
            (*second_direct).type_
        }) {
            (pg_sys::NodeTag::T_Var, pg_sys::NodeTag::T_Param) => {
                let parameter = second_direct.cast::<pg_sys::Param>();
                if unsafe { (*parameter).paramkind } != pg_sys::ParamKind::PARAM_EXEC
                    || unsafe { (*parameter).paramid } != subplan_param_id
                {
                    return Err(ExpressionDecline::UnsupportedRuntimeSource);
                }
                first
            }
            (pg_sys::NodeTag::T_Param, pg_sys::NodeTag::T_Var) => {
                let parameter = first_direct.cast::<pg_sys::Param>();
                if unsafe { (*parameter).paramkind } != pg_sys::ParamKind::PARAM_EXEC
                    || unsafe { (*parameter).paramid } != subplan_param_id
                {
                    return Err(ExpressionDecline::UnsupportedRuntimeSource);
                }
                second
            }
            _ => return Err(ExpressionDecline::InvalidShape),
        };
        let outer = unsafe { self.inspect_join_value(outer_root, outer_expression) }?;
        let inner = unsafe { self.inspect_join_value(inner_root, inner_output) }?;
        let comparison = operator.comparison_op();
        if !unsafe {
            pg_sys::op_hashjoinable(comparison.opno, outer.value_type().type_oid)
        } {
            return Err(ExpressionDecline::UnsupportedSemantics);
        }
        JoinKey::try_new(outer, inner, comparison)
            .map_err(|_| ExpressionDecline::UnsupportedSemantics)
    }

    /// Whether both join-key values read the same scan or the same output:
    /// such a clause compares one relation-tree input with itself.
    fn same_relation(left: RelationValueRef, right: RelationValueRef) -> bool {
        match (left, right) {
            (RelationValueRef::Column(left), RelationValueRef::Column(right)) => {
                left.scan == right.scan
            }
            (
                RelationValueRef::Output { output: left, .. },
                RelationValueRef::Output { output: right, .. },
            ) => left == right,
            _ => false,
        }
    }

    /// RestrictInfo-aware entry point used for predicates selected by the
    /// PostgreSQL join planner. The metadata check prevents an arbitrary
    /// equality expression from being reclassified as a planner join key.
    pub(in crate::query_host::planning) unsafe fn lower_restrictinfo_join_key(
        &self,
        source_root: *mut pg_sys::PlannerInfo,
        restriction: &pg_sys::RestrictInfo,
    ) -> ExpressionPlanResult<JoinKey> {
        if !restriction.can_join
            || restriction.hashjoinoperator == pg_sys::InvalidOid
            || unsafe { (*restriction.clause).type_ } != pg_sys::NodeTag::T_OpExpr
            || unsafe { (*restriction.clause.cast::<pg_sys::OpExpr>()).opno }
                != restriction.hashjoinoperator
        {
            return Err(ExpressionDecline::InvalidShape);
        }
        unsafe { self.lower_join_key(source_root, restriction.clause.cast()) }
    }

    /// Register both column endpoints selected for one relational Join key.
    /// An output endpoint reads a grouping output its aggregate registered.
    ///
    /// This is also the commit point for equivalence-class substitutions: if
    /// either endpoint conflicts with the scan projection contract, neither
    /// newly registered endpoint survives the failed planning attempt.
    pub(in crate::query_host::planning) fn record_join_key(
        &mut self,
        key: JoinKey,
    ) -> ExpressionPlanResult<()> {
        self.attempt(|planner| {
            [key.left(), key.right()]
                .into_iter()
                .filter_map(RelationValueRef::column)
                .try_for_each(|column| planner.record_column(column))
        })
    }
}
