//! Scalar expression typing over one node's input facts.
//!
//! Each expression's PostgreSQL type is re-derived from its structure and
//! the facts of the outputs and columns it reads, in the semantics of the
//! context evaluating it: an exact predicate, a HAVING, or a projection.

use lagodb_core::expr::{
    ExprType, PgBpcharSemantics, PgComparisonOp, PgIntegerWidening,
    PgTextComparisonSemantics,
};
use pgrx::pg_sys;

use super::{NodeFacts, PlanExpressionValidator};
use crate::plan::ir::{
    CaseWhen, ExecutionExpr, ExecutionScalarRepr, FixedDecimalType, NumericRepr,
    QueryPlanError, ScalarFunctionKind, ScalarSemantics,
};

impl PlanExpressionValidator<'_> {
    pub(super) fn validate_boolean(
        &self,
        expression: &ExecutionExpr,
        facts: &NodeFacts,
        domain: ScalarSemantics,
    ) -> Result<(), QueryPlanError> {
        if self.expression_type(expression, facts, domain)?.type_oid
            != pg_sys::BOOLOID
        {
            return Err(QueryPlanError::UnsupportedPredicate);
        }
        Ok(())
    }

    pub(super) fn expression_type(
        &self,
        expression: &ExecutionExpr,
        facts: &NodeFacts,
        domain: ScalarSemantics,
    ) -> Result<ExprType, QueryPlanError> {
        match expression {
            ExecutionExpr::Column(column) => facts
                .columns
                .iter()
                .find(|candidate| {
                    (**candidate).same_storage_column(*column)
                        && (*column).has_binary_compatible_value()
                })
                .map(|_| column.value_type)
                .ok_or(QueryPlanError::MissingProjectedColumn),
            ExecutionExpr::Value(value) => {
                let value_type = self
                    .runtime_values
                    .values()
                    .get(value.index())
                    .map(|spec| spec.value_type)
                    .ok_or(QueryPlanError::RuntimeValueOutOfBounds)?;
                ExecutionScalarRepr::for_runtime_value(value_type)
                    .ok_or(QueryPlanError::UnsupportedRuntimeValueType)?;
                Ok(value_type)
            }
            ExecutionExpr::DecimalValue {
                value,
                decimal_type,
            } => {
                let spec = self
                    .runtime_values
                    .values()
                    .get(value.index())
                    .ok_or(QueryPlanError::RuntimeValueOutOfBounds)?;
                if spec.value_type.type_oid != pg_sys::NUMERICOID
                    || spec.value_type.collation != pg_sys::InvalidOid
                    || !spec.source_kind.is_static()
                {
                    return Err(QueryPlanError::UnsupportedRuntimeValueType);
                }
                Ok(decimal_type.value_type())
            }
            ExecutionExpr::DecimalArithmetic {
                operator,
                left,
                right,
                result_type,
            } => self.validate_decimal_arithmetic(
                *operator,
                [left, right],
                *result_type,
                facts,
                domain,
            ),
            ExecutionExpr::IntegerToDecimal { value, result_type } => {
                self.validate_integer_to_decimal(value, *result_type, facts, domain)
            }
            ExecutionExpr::DecimalRound {
                value,
                rounding,
                result_type,
            } => self.validate_decimal_round(
                value,
                *rounding,
                *result_type,
                facts,
                domain,
            ),
            ExecutionExpr::DecimalToInteger { value, result_type } => {
                self.validate_decimal_to_integer(value, *result_type, facts, domain)
            }
            ExecutionExpr::DecimalBoundComparison {
                operand,
                bound,
                operand_type,
                ..
            } => self.validate_decimal_bound_comparison(
                operand,
                *bound,
                *operand_type,
                facts,
                domain,
            ),
            ExecutionExpr::BpcharValue { value, semantics } => {
                let spec = self
                    .runtime_values
                    .values()
                    .get(value.index())
                    .ok_or(QueryPlanError::RuntimeValueOutOfBounds)?;
                if spec.value_type.type_oid != pg_sys::BPCHAROID
                    || !spec.source_kind.is_static()
                {
                    return Err(QueryPlanError::UnsupportedRuntimeValueType);
                }
                Ok(ExprType {
                    typmod: semantics.typmod(),
                    ..spec.value_type
                })
            }
            ExecutionExpr::Output(output) => {
                let fact = facts.output(*output)?;
                Ok(fact.predicate_type())
            }
            ExecutionExpr::DecimalOutput {
                output,
                decimal_type,
            } => {
                let fact = facts.output(*output)?;
                if FixedDecimalType::for_type(fact.execution_type)
                    != Some(*decimal_type)
                {
                    return Err(QueryPlanError::TupleLayoutTypeMismatch);
                }
                Ok(fact.predicate_type())
            }
            ExecutionExpr::Comparison {
                operator,
                left: left_expression,
                right: right_expression,
            } => {
                let left = self.expression_type(left_expression, facts, domain)?;
                let right = self.expression_type(right_expression, facts, domain)?;
                // A built-in NUMERIC operator compares the operands' engine
                // representations, which PostgreSQL's value types leave
                // unbounded.
                if domain.numeric_comparison(*operator).is_some() {
                    self.numeric_repr(left_expression, facts)
                        .zip(self.numeric_repr(right_expression, facts))
                        .and_then(|(left, right)| {
                            domain.numeric_repr_comparison(*operator, left, right)
                        })
                        .ok_or(QueryPlanError::UnsupportedPredicate)?;
                    return Ok(Self::boolean_type());
                }
                if left.type_oid == pg_sys::BPCHAROID {
                    Self::validate_bpchar_comparison(
                        domain,
                        *operator,
                        (left_expression, left),
                        (right_expression, right),
                    )?;
                    return Ok(Self::boolean_type());
                }
                domain
                    .comparison(*operator, left, right)
                    .ok_or(QueryPlanError::UnsupportedPredicate)?;
                Ok(Self::boolean_type())
            }
            ExecutionExpr::IsNull(value) | ExecutionExpr::IsNotNull(value) => {
                let _ = self.expression_type(value, facts, domain)?;
                Ok(Self::boolean_type())
            }
            ExecutionExpr::IsNan(value) | ExecutionExpr::IsNotNan(value) => {
                let value_type = self.expression_type(value, facts, domain)?;
                if !matches!(
                    value_type.type_oid,
                    pg_sys::FLOAT4OID | pg_sys::FLOAT8OID
                ) || value_type.typmod != -1
                    || value_type.collation != pg_sys::InvalidOid
                {
                    return Err(QueryPlanError::UnsupportedPredicate);
                }
                Ok(Self::boolean_type())
            }
            ExecutionExpr::StrictTrue(value) | ExecutionExpr::StrictFalse(value) => {
                if !matches!(value.as_ref(), ExecutionExpr::Column(_)) {
                    return Err(QueryPlanError::UnsupportedPredicate);
                }
                let value_type = self.expression_type(value, facts, domain)?;
                // Exactly the planner's producers: NaN comparisons over floats,
                // date/timestamp comparisons that no date can satisfy, and
                // character(n) equality with a constant wider than the column.
                let produced = match value_type.type_oid {
                    pg_sys::FLOAT4OID | pg_sys::FLOAT8OID | pg_sys::DATEOID => {
                        value_type.typmod == -1
                            && value_type.collation == pg_sys::InvalidOid
                    }
                    pg_sys::BPCHAROID => {
                        PgBpcharSemantics::for_type(value_type).is_some()
                    }
                    _ => false,
                };
                if !produced {
                    return Err(QueryPlanError::UnsupportedPredicate);
                }
                Ok(Self::boolean_type())
            }
            ExecutionExpr::BooleanTest { value, .. } => {
                self.validate_boolean(value, facts, domain)?;
                Ok(Self::boolean_type())
            }
            ExecutionExpr::And(children) | ExecutionExpr::Or(children) => {
                if children.is_empty() {
                    return Err(QueryPlanError::UnsupportedPredicate);
                }
                for child in children {
                    self.validate_boolean(child, facts, domain)?;
                }
                Ok(Self::boolean_type())
            }
            ExecutionExpr::Not(child) => {
                self.validate_boolean(child, facts, domain)?;
                Ok(Self::boolean_type())
            }
            ExecutionExpr::Relabel { value, result_type } => {
                let input_type = self.expression_type(value, facts, domain)?;
                if unsafe {
                    !pg_sys::IsBinaryCoercible(
                        input_type.type_oid,
                        result_type.type_oid,
                    )
                } {
                    return Err(QueryPlanError::UnsupportedPredicate);
                }
                Ok(*result_type)
            }
            ExecutionExpr::WidenInteger { value, result_type } => {
                let input_type = self.expression_type(value, facts, domain)?;
                if input_type.typmod != -1
                    || result_type.typmod != -1
                    || input_type.collation != pg_sys::InvalidOid
                    || result_type.collation != pg_sys::InvalidOid
                    || PgIntegerWidening::for_types(
                        input_type.type_oid,
                        result_type.type_oid,
                    )
                    .is_none()
                {
                    return Err(QueryPlanError::UnsupportedPredicate);
                }
                Ok(*result_type)
            }
            ExecutionExpr::Case {
                when_then,
                else_expr,
                result_type,
            } => {
                // JSONBOID does not establish one physical Arrow type for
                // all branches: a struct and a map are both valid JSONB
                // outputs. Materializing either is supported, but combining
                // them inside DataFusion requires a separate semantic rule.
                if when_then.is_empty() || result_type.type_oid == pg_sys::JSONBOID {
                    return Err(QueryPlanError::UnsupportedPredicate);
                }
                if let Some(common) = expression.decimal_type() {
                    for branch in when_then {
                        self.validate_boolean(branch.when(), facts, domain)?;
                    }
                    self.validate_decimal_branches(
                        when_then
                            .iter()
                            .map(CaseWhen::then)
                            .chain(else_expr.as_deref()),
                        common,
                        *result_type,
                        facts,
                        domain,
                    )?;
                    return Ok(*result_type);
                }
                for branch in when_then {
                    self.validate_boolean(branch.when(), facts, domain)?;
                    if self.expression_type(branch.then(), facts, domain)?
                        != *result_type
                    {
                        return Err(QueryPlanError::TupleLayoutTypeMismatch);
                    }
                }
                if let Some(else_expr) = else_expr
                    && self.expression_type(else_expr, facts, domain)? != *result_type
                {
                    return Err(QueryPlanError::TupleLayoutTypeMismatch);
                }
                Ok(*result_type)
            }
            ExecutionExpr::InList { value, list, .. } => {
                if list.is_empty() {
                    return Err(QueryPlanError::UnsupportedPredicate);
                }
                let value_type = self.expression_type(value, facts, domain)?;
                if value_type.type_oid == pg_sys::BPCHAROID {
                    for item in list {
                        self.expression_type(item, facts, domain)?;
                    }
                    Self::validate_bpchar_in_list((value, value_type), list)?;
                    return Ok(Self::boolean_type());
                }
                // An integer NUMERIC value matches integers: int4 values bound
                // from the NUMERIC list, or the integers under its casts.
                let is_integer = |repr| matches!(repr, Some(NumericRepr::Integer(_)));
                if value_type.type_oid == pg_sys::NUMERICOID
                    && is_integer(self.numeric_repr(value, facts))
                {
                    for item in list {
                        self.expression_type(item, facts, domain)?;
                        if !is_integer(self.numeric_repr(item, facts)) {
                            return Err(QueryPlanError::UnsupportedPredicate);
                        }
                    }
                    return Ok(Self::boolean_type());
                }
                if !ScalarSemantics::Exact.supports_type(value_type) {
                    return Err(QueryPlanError::UnsupportedPredicate);
                }
                let decimal = FixedDecimalType::for_type(value_type);
                if decimal
                    .is_some_and(|decimal| value.decimal_type() != Some(decimal))
                {
                    return Err(QueryPlanError::UnsupportedPredicate);
                }
                for item in list {
                    let item_type = self.expression_type(item, facts, domain)?;
                    if item_type != value_type
                        && !(value_type.type_oid == pg_sys::TEXTOID
                            && item_type.type_oid == pg_sys::TEXTOID
                            && item_type.typmod == value_type.typmod)
                    {
                        return Err(QueryPlanError::TupleLayoutTypeMismatch);
                    }
                    if decimal
                        .is_some_and(|decimal| item.decimal_type() != Some(decimal))
                    {
                        return Err(QueryPlanError::UnsupportedPredicate);
                    }
                }
                Ok(Self::boolean_type())
            }
            ExecutionExpr::Function {
                kind,
                arguments,
                input_collation,
                result_type,
            } => {
                if matches!(
                    kind,
                    ScalarFunctionKind::Add
                        | ScalarFunctionKind::Subtract
                        | ScalarFunctionKind::Multiply
                        | ScalarFunctionKind::Divide
                ) && result_type.type_oid == pg_sys::NUMERICOID
                {
                    return self.validate_float_numeric_arithmetic(
                        *kind,
                        arguments,
                        *input_collation,
                        *result_type,
                        facts,
                        domain,
                    );
                }
                if *kind == ScalarFunctionKind::Abs
                    && result_type.type_oid == pg_sys::NUMERICOID
                {
                    return self.validate_decimal_abs(
                        arguments,
                        *result_type,
                        facts,
                        domain,
                    );
                }
                if *kind == ScalarFunctionKind::Coalesce
                    && let Some(common) = expression.decimal_type()
                {
                    self.validate_decimal_branches(
                        arguments.iter(),
                        common,
                        *result_type,
                        facts,
                        domain,
                    )?;
                    return Ok(*result_type);
                }
                let mut argument_types = Vec::with_capacity(arguments.len());
                for argument in arguments {
                    argument_types
                        .push(self.expression_type(argument, facts, domain)?);
                }
                if !kind.supports_signature(
                    &argument_types,
                    *input_collation,
                    *result_type,
                ) {
                    return Err(QueryPlanError::UnsupportedPredicate);
                }
                Ok(*result_type)
            }
            ExecutionExpr::Postgres(postgres) => {
                if postgres.serialized().to_bytes().is_empty() {
                    return Err(QueryPlanError::UnsupportedPredicate);
                }
                if postgres.inputs().len() > pg_sys::MaxTupleAttributeNumber as usize
                {
                    return Err(QueryPlanError::UnsupportedPredicate);
                }
                if ExecutionScalarRepr::for_postgres_eval(postgres.result_type())
                    .is_none()
                {
                    return Err(QueryPlanError::UnsupportedPredicate);
                }
                for input in postgres.inputs() {
                    if ExecutionScalarRepr::for_postgres_eval(input.value_type())
                        .is_none()
                    {
                        return Err(QueryPlanError::UnsupportedPredicate);
                    }
                    if !matches!(
                        input.expression(),
                        ExecutionExpr::Column(_)
                            | ExecutionExpr::Value(_)
                            | ExecutionExpr::Output(_)
                    ) {
                        return Err(QueryPlanError::UnsupportedPredicate);
                    }
                    if self.expression_type(input.expression(), facts, domain)?
                        != input.value_type()
                    {
                        return Err(QueryPlanError::TupleLayoutTypeMismatch);
                    }
                }
                Ok(postgres.result_type())
            }
        }
    }

    pub(super) const fn boolean_type() -> ExprType {
        ExprType {
            type_oid: pg_sys::BOOLOID,
            typmod: -1,
            collation: pg_sys::InvalidOid,
        }
    }

    /// A `bpchar` comparison holds only between a `character(n)` column or
    /// output and a value padded to that type's width.
    fn validate_bpchar_comparison(
        semantics: ScalarSemantics,
        operator: PgComparisonOp,
        left: (&ExecutionExpr, ExprType),
        right: (&ExecutionExpr, ExprType),
    ) -> Result<(), QueryPlanError> {
        let ((column, padded), value) = match (left.0, right.0) {
            (column, ExecutionExpr::BpcharValue { semantics, .. })
                if column.is_simple_reference() =>
            {
                ((left.1, *semantics), right.1)
            }
            (ExecutionExpr::BpcharValue { semantics, .. }, column)
                if column.is_simple_reference() =>
            {
                ((right.1, *semantics), left.1)
            }
            _ => return Err(QueryPlanError::UnsupportedPredicate),
        };
        match semantics.bpchar_comparison(operator, column, value) {
            Some((_, proven)) if proven == padded => Ok(()),
            _ => Err(QueryPlanError::UnsupportedPredicate),
        }
    }

    /// A `bpchar` membership holds only between a `character(n)` column or
    /// output under a deterministic collation and values padded to that
    /// type's width.
    fn validate_bpchar_in_list(
        (value, value_type): (&ExecutionExpr, ExprType),
        list: &[ExecutionExpr],
    ) -> Result<(), QueryPlanError> {
        let column = PgBpcharSemantics::for_type(value_type)
            .filter(|_| {
                value.is_simple_reference()
                    && unsafe {
                        PgTextComparisonSemantics::for_equality_collation(
                            value_type.collation,
                        )
                    }
                    .is_some()
            })
            .ok_or(QueryPlanError::UnsupportedPredicate)?;
        if list.iter().all(|item| {
            matches!(
                item,
                ExecutionExpr::BpcharValue { semantics, .. } if *semantics == column
            )
        }) {
            Ok(())
        } else {
            Err(QueryPlanError::UnsupportedPredicate)
        }
    }
}
