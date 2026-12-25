//! Exact query-expression lowering into DataFusion expressions.

use std::cell::RefCell;
use std::ops::Not;
use std::sync::Arc;

use arrow_schema::{DataType, Field};
use datafusion::common::{Column, DataFusionError, ScalarValue, TableReference};
use datafusion::functions::math::expr_fn::isnan;
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::expr::{Case, InList, Placeholder};
use datafusion::logical_expr::expr_fn::cast;
use datafusion::logical_expr::{Operator, binary_expr, lit};
use lagodb_core::expr::{
    ColumnRef, ExprType, RuntimeValue, RuntimeValueId, RuntimeValueLayout,
};
use lagodb_core::query_contract::OutputId;
use pgrx::pg_sys;

use crate::plan::{
    BooleanTestKind, ComparisonKind, ExecutionExpr, ExecutionScalarRepr,
    ScalarFunctionKind,
};

use super::DataFusionPlanError;
use crate::datafusion::ascii_case::PgAsciiCaseUdf;
use crate::datafusion::integer_abs::PgIntegerAbsUdf;
use crate::datafusion::pg_arithmetic::{PgArithmeticOperator, PgDateArithmeticUdf};
use crate::datafusion::postgres_eval::{PgExprRuntime, PgExprSignature, PgExprUdf};
use crate::datafusion::scan_binding::ScanBindings;

/// The expression tree is lowered identically for admission and execution.
/// Planning binds leaves to their physical types without evaluating PG values
/// or constructing PostgreSQL UDF runtime state.
enum ExpressionBindings<'a> {
    Execution {
        values: &'a [RuntimeValue],
        postgres: PgExprRuntime,
    },
    Planning {
        values: &'a RuntimeValueLayout,
    },
}

pub(in crate::datafusion) struct DataFusionExpressionCompiler<'a> {
    scans: &'a ScanBindings,
    bindings: ExpressionBindings<'a>,
    /// The scalar subqueries the expressions being compiled read, by the
    /// output holding each value: a HAVING's, while its predicate compiles.
    scalars: RefCell<Vec<(OutputId, Expr)>>,
}

impl<'a> DataFusionExpressionCompiler<'a> {
    pub(super) const fn new(
        scans: &'a ScanBindings,
        values: &'a [RuntimeValue],
        postgres: PgExprRuntime,
    ) -> Self {
        Self {
            scans,
            bindings: ExpressionBindings::Execution { values, postgres },
            scalars: RefCell::new(Vec::new()),
        }
    }

    pub(super) const fn for_planning(
        scans: &'a ScanBindings,
        values: &'a RuntimeValueLayout,
    ) -> Self {
        Self {
            scans,
            bindings: ExpressionBindings::Planning { values },
            scalars: RefCell::new(Vec::new()),
        }
    }

    pub(in crate::datafusion) fn compile(
        &self,
        expression: &ExecutionExpr,
    ) -> Result<Expr, DataFusionPlanError> {
        match expression {
            ExecutionExpr::StrictTrue(value) => {
                let value = self.compile(value)?;
                // Arrow comparisons propagate NULL and compare every value,
                // including a NaN bit pattern, equal to itself.
                Ok(value.clone().eq(value))
            }
            ExecutionExpr::StrictFalse(value) => {
                let value = self.compile(value)?;
                // The same reflexive ordering makes self-greater-than false
                // for every non-NULL value while retaining UNKNOWN for NULL.
                Ok(value.clone().gt(value))
            }
            ExecutionExpr::Column(column) => self.column(column),
            ExecutionExpr::Value(value) => match &self.bindings {
                ExpressionBindings::Execution { values, .. } => values
                    .get(value.index())
                    .copied()
                    .ok_or(DataFusionPlanError::MissingRuntimeValue {
                        index: value.index(),
                    })
                    .and_then(Self::runtime_value)
                    .map(|value| Expr::Literal(value, None)),
                ExpressionBindings::Planning { values, .. } => {
                    let value_type = values.values()[value.index()].value_type;
                    let representation = ExecutionScalarRepr::for_runtime_value(
                        value_type,
                    )
                    .expect("validated runtime value has a physical representation");
                    Ok(Self::typed_value(*value, representation.data_type()))
                }
            },
            ExecutionExpr::Null(value_type) => match value_type.type_oid {
                pg_sys::BPCHAROID => {
                    Ok(Expr::Literal(ScalarValue::Utf8View(None), None))
                }
                oid => Err(DataFusionPlanError::UnsupportedRuntimeType { oid }),
            },
            ExecutionExpr::DecimalValue {
                value,
                decimal_type,
            } => self.decimal_value(*value, *decimal_type),
            ExecutionExpr::DecimalArithmetic {
                operator,
                left,
                right,
                result_type,
            } => self.decimal_arithmetic(*operator, left, right, *result_type),
            ExecutionExpr::IntegerToDecimal { value, result_type }
            | ExecutionExpr::DecimalRound {
                value, result_type, ..
            } => self.decimal_cast(value, *result_type),
            ExecutionExpr::DecimalToInteger { value, result_type } => Ok(cast(
                self.compile(value)?,
                Self::scalar_data_type(*result_type)?,
            )),
            ExecutionExpr::DecimalBoundComparison {
                kind,
                operand,
                bound,
                operand_type,
            } => self.decimal_bound_comparison(*kind, operand, *bound, *operand_type),
            ExecutionExpr::BpcharValue { value, semantics } => match &self.bindings {
                ExpressionBindings::Execution { values, .. } => values
                    .get(value.index())
                    .copied()
                    .ok_or(DataFusionPlanError::MissingRuntimeValue {
                        index: value.index(),
                    })
                    .and_then(|value| Self::bpchar_runtime_value(value, *semantics))
                    .map(|value| Expr::Literal(value, None)),
                ExpressionBindings::Planning { .. } => Ok(Self::typed_value(
                    *value,
                    ExecutionScalarRepr::Utf8View.data_type(),
                )),
            },
            ExecutionExpr::Output(output)
            | ExecutionExpr::DecimalOutput { output, .. } => {
                Ok(self.scalar(*output).unwrap_or_else(|| {
                    Expr::Column(Column::new(
                        Some(Self::output_relation()),
                        Self::output_name(*output),
                    ))
                }))
            }
            ExecutionExpr::Comparison {
                operator,
                left,
                right,
            } => {
                let kind = operator
                    .builtin_signature()
                    .map(|signature| signature.kind())
                    .ok_or(DataFusionPlanError::UnsupportedOperator {
                        oid: operator.opno,
                    })?;
                let (left, right) = self.comparison_operands(left, right)?;
                Ok(Self::comparison(kind, left, right))
            }
            ExecutionExpr::IsNull(value) => Ok(self.compile(value)?.is_null()),
            ExecutionExpr::IsNotNull(value) => Ok(self.compile(value)?.is_not_null()),
            ExecutionExpr::IsNan(value) => Ok(isnan(self.compile(value)?)),
            ExecutionExpr::IsNotNan(value) => Ok(isnan(self.compile(value)?).not()),
            ExecutionExpr::BooleanTest { kind, value } => {
                let value = self.compile(value)?;
                Ok(match kind {
                    BooleanTestKind::IsTrue => value.is_true(),
                    BooleanTestKind::IsNotTrue => value.is_not_true(),
                    BooleanTestKind::IsFalse => value.is_false(),
                    BooleanTestKind::IsNotFalse => value.is_not_false(),
                    BooleanTestKind::IsUnknown => value.is_unknown(),
                    BooleanTestKind::IsNotUnknown => value.is_not_unknown(),
                })
            }
            ExecutionExpr::And(children) | ExecutionExpr::Or(children) => {
                let mut children = children.iter();
                let first = children.next().ok_or_else(|| {
                    DataFusionError::Plan("empty predicate".to_owned())
                })?;
                let mut result = self.compile(first)?;
                for child in children {
                    let child = self.compile(child)?;
                    result = if matches!(expression, ExecutionExpr::And(_)) {
                        result.and(child)
                    } else {
                        result.or(child)
                    };
                }
                Ok(result)
            }
            ExecutionExpr::Not(child) => Ok(self.compile(child)?.not()),
            ExecutionExpr::Relabel { value, .. } => self.compile(value),
            ExecutionExpr::WidenInteger { value, result_type } => Ok(cast(
                self.compile(value)?,
                Self::scalar_data_type(*result_type)?,
            )),
            ExecutionExpr::Case {
                when_then,
                else_expr,
                ..
            } => {
                let common = expression.decimal_type();
                let when_then_expr = when_then
                    .iter()
                    .map(|branch| {
                        Ok((
                            Box::new(self.compile(branch.when())?),
                            Box::new(self.compile_branch(branch.then(), common)?),
                        ))
                    })
                    .collect::<Result<Vec<_>, DataFusionPlanError>>()?;
                let else_expr = else_expr
                    .as_deref()
                    .map(|branch| self.compile_branch(branch, common).map(Box::new))
                    .transpose()?;
                Ok(Expr::Case(Case::new(None, when_then_expr, else_expr)))
            }
            ExecutionExpr::InList {
                value,
                list,
                negated,
            } => {
                let value = Box::new(self.compile(value)?);
                let list = list
                    .iter()
                    .map(|item| self.compile(item))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Expr::InList(InList::new(value, list, *negated)))
            }
            ExecutionExpr::Function {
                kind,
                arguments,
                result_type,
                ..
            } => {
                // Only COALESCE over NUMERIC has a common decimal type.
                let common = expression.decimal_type();
                let arguments = arguments
                    .iter()
                    .map(|argument| self.compile_branch(argument, common))
                    .collect::<Result<Vec<_>, _>>()?;
                Self::native_function(*kind, arguments, *result_type)
            }
            ExecutionExpr::Postgres(postgres) => {
                let arguments = postgres
                    .inputs()
                    .iter()
                    .map(|input| self.compile(input.expression()))
                    .collect::<Result<Vec<_>, _>>()?;
                match &self.bindings {
                    ExpressionBindings::Execution {
                        postgres: runtime, ..
                    } => PgExprUdf::try_new(postgres.clone(), *runtime)
                        .ok_or(DataFusionPlanError::UnsupportedPostgresExpression)
                        .map(|udf| udf.call(arguments)),
                    ExpressionBindings::Planning { .. } => {
                        PgExprSignature::try_new(postgres)
                            .ok_or(DataFusionPlanError::UnsupportedPostgresExpression)
                            .map(|signature| signature.into_udf().call(arguments))
                    }
                }
            }
        }
    }

    pub(super) fn comparison(kind: ComparisonKind, left: Expr, right: Expr) -> Expr {
        match kind {
            ComparisonKind::Equal => left.eq(right),
            ComparisonKind::NotEqual => left.not_eq(right),
            ComparisonKind::Less => left.lt(right),
            ComparisonKind::LessEqual => left.lt_eq(right),
            ComparisonKind::Greater => left.gt(right),
            ComparisonKind::GreaterEqual => left.gt_eq(right),
        }
    }

    /// Compile `compile` with the scalar subqueries `scalars` in scope, each
    /// read through its value's output.
    pub(super) fn with_scalars<T>(
        &self,
        scalars: Vec<(OutputId, Expr)>,
        compile: impl FnOnce(&Self) -> T,
    ) -> T {
        let depth = self.scalars.borrow().len();
        self.scalars.borrow_mut().extend(scalars);
        let compiled = compile(self);
        self.scalars.borrow_mut().truncate(depth);
        compiled
    }

    fn scalar(&self, output: OutputId) -> Option<Expr> {
        self.scalars
            .borrow()
            .iter()
            .rev()
            .find_map(|(scalar, value)| (*scalar == output).then(|| value.clone()))
    }

    /// A scalar subquery's value, which validation proved in scope.
    pub(super) fn scalar_value(
        &self,
        output: OutputId,
    ) -> Result<Expr, DataFusionPlanError> {
        self.scalar(output).ok_or_else(|| {
            DataFusionError::Internal(format!(
                "output {} is no scalar subquery in scope",
                output.index()
            ))
            .into()
        })
    }

    /// The runtime value bound for execution, or `None` while planning.
    pub(super) fn bound_value(
        &self,
        value: RuntimeValueId,
    ) -> Result<Option<RuntimeValue>, DataFusionPlanError> {
        match &self.bindings {
            ExpressionBindings::Execution { values, .. } => {
                values.get(value.index()).copied().map(Some).ok_or(
                    DataFusionPlanError::MissingRuntimeValue {
                        index: value.index(),
                    },
                )
            }
            ExpressionBindings::Planning { .. } => Ok(None),
        }
    }

    fn native_function(
        kind: ScalarFunctionKind,
        arguments: Vec<Expr>,
        result_type: ExprType,
    ) -> Result<Expr, DataFusionPlanError> {
        use datafusion::functions::core::expr_fn::{
            coalesce, greatest, least, nullif,
        };
        use datafusion::functions::datetime::expr_fn::date_part;
        use datafusion::functions::math::expr_fn::{abs, ceil, floor};
        use datafusion::functions::string::expr_fn::{
            ascii, concat, octet_length, repeat, replace, rtrim, starts_with,
        };
        use datafusion::functions::unicode::expr_fn::{
            character_length, reverse, strpos, substr, substring,
        };

        let mut arguments = arguments.into_iter();
        let missing = || {
            DataFusionError::Plan(
                "native scalar function has an invalid argument layout".to_owned(),
            )
        };
        let mut arithmetic =
            |operator: PgArithmeticOperator| -> Result<Expr, DataFusionPlanError> {
                let left = arguments.next().ok_or_else(missing)?;
                let right = arguments.next().ok_or_else(missing)?;
                Self::arithmetic(operator, left, right, result_type)
            };

        Ok(match kind {
            ScalarFunctionKind::Ascii => ascii(arguments.next().ok_or_else(missing)?),
            ScalarFunctionKind::Repeat => repeat(
                arguments.next().ok_or_else(missing)?,
                arguments.next().ok_or_else(missing)?,
            ),
            ScalarFunctionKind::StartsWith => starts_with(
                arguments.next().ok_or_else(missing)?,
                arguments.next().ok_or_else(missing)?,
            ),
            ScalarFunctionKind::Like => arguments
                .next()
                .ok_or_else(missing)?
                .like(arguments.next().ok_or_else(missing)?),
            ScalarFunctionKind::Replace => replace(
                arguments.next().ok_or_else(missing)?,
                arguments.next().ok_or_else(missing)?,
                arguments.next().ok_or_else(missing)?,
            ),
            ScalarFunctionKind::CharacterLength => {
                character_length(arguments.next().ok_or_else(missing)?)
            }
            ScalarFunctionKind::Substring => {
                let value = arguments.next().ok_or_else(missing)?;
                let start = arguments.next().ok_or_else(missing)?;
                match arguments.next() {
                    Some(length) => substring(value, start, length),
                    None => substr(value, start),
                }
            }
            ScalarFunctionKind::Reverse => {
                reverse(arguments.next().ok_or_else(missing)?)
            }
            ScalarFunctionKind::OctetLength => {
                octet_length(arguments.next().ok_or_else(missing)?)
            }
            ScalarFunctionKind::Concat => concat(arguments.collect()),
            ScalarFunctionKind::TextConcat => {
                let left = arguments.next().ok_or_else(missing)?;
                binary_expr(
                    left,
                    Operator::StringConcat,
                    arguments.next().ok_or_else(missing)?,
                )
            }
            ScalarFunctionKind::Upper => PgAsciiCaseUdf::upper()
                .call(vec![arguments.next().ok_or_else(missing)?]),
            ScalarFunctionKind::Lower => PgAsciiCaseUdf::lower()
                .call(vec![arguments.next().ok_or_else(missing)?]),
            ScalarFunctionKind::Strpos => strpos(
                arguments.next().ok_or_else(missing)?,
                arguments.next().ok_or_else(missing)?,
            ),
            ScalarFunctionKind::Abs => {
                let argument = arguments.next().ok_or_else(missing)?;
                match result_type.type_oid {
                    pg_sys::INT2OID | pg_sys::INT4OID | pg_sys::INT8OID => {
                        PgIntegerAbsUdf::for_type(result_type.type_oid)
                            .ok_or_else(|| {
                                DataFusionError::Plan(
                                    "native integer ABS has an invalid PostgreSQL type"
                                        .to_owned(),
                                )
                            })?
                            .call(vec![argument])
                    }
                    // A fixed decimal never holds the width's minimum
                    // coefficient, so its absolute value cannot overflow.
                    pg_sys::FLOAT4OID | pg_sys::FLOAT8OID | pg_sys::NUMERICOID => {
                        abs(argument)
                    }
                    _ => {
                        return Err(DataFusionError::Plan(
                            "native ABS has an unsupported PostgreSQL result type"
                                .to_owned(),
                        )
                        .into());
                    }
                }
            }
            ScalarFunctionKind::Ceil => ceil(arguments.next().ok_or_else(missing)?),
            ScalarFunctionKind::Floor => floor(arguments.next().ok_or_else(missing)?),
            ScalarFunctionKind::Greatest => greatest(arguments.collect()),
            ScalarFunctionKind::Least => least(arguments.collect()),
            ScalarFunctionKind::Coalesce => coalesce(arguments.collect()),
            ScalarFunctionKind::NullIf => nullif(
                arguments.next().ok_or_else(missing)?,
                arguments.next().ok_or_else(missing)?,
            ),
            ScalarFunctionKind::Rtrim => {
                rtrim(vec![arguments.next().ok_or_else(missing)?])
            }
            ScalarFunctionKind::Add => arithmetic(PgArithmeticOperator::Add)?,
            ScalarFunctionKind::Subtract => {
                arithmetic(PgArithmeticOperator::Subtract)?
            }
            ScalarFunctionKind::Multiply => {
                arithmetic(PgArithmeticOperator::Multiply)?
            }
            ScalarFunctionKind::Divide => arithmetic(PgArithmeticOperator::Divide)?,
            ScalarFunctionKind::DateAddDays => {
                PgDateArithmeticUdf::add_days().call(vec![
                    arguments.next().ok_or_else(missing)?,
                    arguments.next().ok_or_else(missing)?,
                ])
            }
            ScalarFunctionKind::DateSubtractDays => {
                PgDateArithmeticUdf::subtract_days().call(vec![
                    arguments.next().ok_or_else(missing)?,
                    arguments.next().ok_or_else(missing)?,
                ])
            }
            ScalarFunctionKind::Modulo => arithmetic(PgArithmeticOperator::Modulo)?,
            ScalarFunctionKind::FloatCast => cast(
                arguments.next().ok_or_else(missing)?,
                Self::scalar_data_type(result_type)?,
            ),
            // Int32, the function's execution result type; the output codec
            // builds PostgreSQL's NUMERIC.
            ScalarFunctionKind::ExtractYear => {
                date_part(lit("year"), arguments.next().ok_or_else(missing)?)
            }
        })
    }

    fn column(&self, column: &ColumnRef) -> Result<Expr, DataFusionPlanError> {
        let binding =
            self.scans
                .get(column.scan)
                .ok_or(DataFusionPlanError::MissingScan {
                    index: column.scan.index(),
                })?;
        binding.column(column.attno).map(Expr::Column).ok_or(
            DataFusionPlanError::MissingColumn {
                scan: column.scan.index(),
                attno: column.attno,
            },
        )
    }

    /// Planning stand-in for runtime value `value`, typed as it executes.
    /// Each value is its own parameter, as each PostgreSQL Param has its own
    /// paramid: DataFusion's type coercion requires all occurrences of one
    /// parameter id to share a type.
    pub(super) fn typed_value(value: RuntimeValueId, data_type: DataType) -> Expr {
        Expr::Placeholder(Placeholder::new_with_field(
            format!("${}", value.index() + 1),
            Some(Arc::new(Field::new("", data_type, true))),
        ))
    }

    /// The name of `output`'s column, in logical and physical plans alike.
    pub(in crate::datafusion) fn output_name(output: OutputId) -> String {
        format!("__lagodb_output_{}", output.index())
    }

    /// The relation qualifying every output column. Validation keeps the
    /// OutputIds of one schema disjoint, so the qualified names stay unique
    /// beside scan columns, which keep their source names under
    /// `__lagodb_scan_{n}`.
    pub(super) fn output_relation() -> TableReference {
        TableReference::bare("__lagodb_output")
    }
}
