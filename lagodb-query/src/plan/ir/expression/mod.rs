//! Exact expression IR executed by the query engine.
//!
//! Provider predicate fragments deliberately use the smaller pushdown IR in
//! `lagodb-core`.  This IR is the exact PostgreSQL-result contract: expressions
//! that do not have a proven native DataFusion lowering are represented by a
//! PostgreSQL evaluator node instead of weakening scan semantics.

mod bpchar;
mod kinds;
mod physical;
mod postgres_eval;
mod scalar_function;

pub use bpchar::BpcharWidth;
pub use kinds::BooleanTestKind;
pub use physical::ExecutionScalarRepr;
pub use postgres_eval::{
    PostgresEvalExpr, PostgresEvalInput, PostgresExprVolatility,
};
pub use scalar_function::{ScalarFunctionKind, ScalarFunctionNotation};

use lagodb_core::expr::{
    ColumnRef, ExprType, PgBpcharSemantics, PgComparisonOp, RuntimeValueId,
};
use lagodb_core::query_contract::OutputId;
use pgrx::pg_sys;

use super::decimal::{DecimalOperator, DecimalRounding, FixedDecimalType};
use super::semantics::{ComparisonKind, Decimal128Semantics, NumericRepr};

/// The NUMERIC value an [`ExecutionExpr::DecimalBoundComparison`] compares
/// with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecimalBound {
    /// An InitPlan's PARAM_EXEC that PostgreSQL computes, bound with the
    /// plan.
    Runtime(RuntimeValueId),
    /// The value of a scalar subquery the enclosing HAVING reads
    /// ([`ScalarSubquery`](super::ScalarSubquery)), in its fixed decimal
    /// execution type, placed once the subquery has run.
    Scalar(OutputId),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaseWhen {
    when: ExecutionExpr,
    then: ExecutionExpr,
}

impl CaseWhen {
    pub fn new(when: ExecutionExpr, then: ExecutionExpr) -> Self {
        Self { when, then }
    }

    pub fn when(&self) -> &ExecutionExpr {
        &self.when
    }

    pub fn then(&self) -> &ExecutionExpr {
        &self.then
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionExpr {
    /// TRUE for non-NULL input and UNKNOWN for NULL input.
    StrictTrue(Box<ExecutionExpr>),
    /// FALSE for non-NULL input and UNKNOWN for NULL input.
    StrictFalse(Box<ExecutionExpr>),
    Column(ColumnRef),
    Value(RuntimeValueId),
    /// A typed SQL NULL literal whose type is carried directly in the IR
    /// without allocating a runtime binding slot.
    Null(ExprType),
    /// A constant NUMERIC bound exactly in its fixed decimal type: a
    /// comparison operand's type, or an arithmetic constant's own digits and
    /// display scale.
    DecimalValue {
        value: RuntimeValueId,
        decimal_type: FixedDecimalType,
    },
    /// PostgreSQL NUMERIC `+`, `-`, `*` or `/` over fixed decimal operands. The
    /// PostgreSQL value type is unconstrained `numeric`; `result_type` is the
    /// proven execution type.
    DecimalArithmetic {
        operator: DecimalOperator,
        left: Box<ExecutionExpr>,
        right: Box<ExecutionExpr>,
        result_type: FixedDecimalType,
    },
    /// PostgreSQL's implicit `int2`/`int4`/`int8` to `numeric` cast.
    IntegerToDecimal {
        value: Box<ExecutionExpr>,
        result_type: FixedDecimalType,
    },
    /// A fixed decimal value rounded to `result_type`'s scale: a `numeric(p,
    /// s)` length coercion or `round(value, s)` ([`DecimalRounding`]).
    DecimalRound {
        value: Box<ExecutionExpr>,
        rounding: DecimalRounding,
        result_type: FixedDecimalType,
    },
    /// `int2`/`int4`/`int8(numeric)` over a fixed decimal value of scale 0,
    /// which PostgreSQL's rounding to an integer leaves unchanged. A value
    /// outside the integer type raises, as Arrow's checked cast does; Arrow
    /// truncates a fractional value, so a value with a scale has no image.
    DecimalToInteger {
        value: Box<ExecutionExpr>,
        result_type: ExprType,
    },
    /// `operand <kind> bound`, where `bound` is a NUMERIC value an InitPlan
    /// or scalar subquery computes, known only at execution. Execution places
    /// the value in `operand_type` with the rounding that preserves the
    /// comparison, or folds the comparison when no operand value can equal
    /// or pass it. No common type of the two is needed, so the operand is
    /// compared in its own type, however wide the bound's is.
    DecimalBoundComparison {
        kind: ComparisonKind,
        operand: Box<ExecutionExpr>,
        bound: DecimalBound,
        operand_type: FixedDecimalType,
    },
    /// A constant `bpchar` padded at execution to the width of the
    /// `character(n)` column it is compared with.
    BpcharValue {
        value: RuntimeValueId,
        semantics: PgBpcharSemantics,
    },
    Output(OutputId),
    /// A NUMERIC output in its fixed decimal execution type, the plan node's
    /// fact for that output. A decimal operation reads its operands' types
    /// from the expression structure, so an output it reads names its type.
    DecimalOutput {
        output: OutputId,
        decimal_type: FixedDecimalType,
    },
    Comparison {
        operator: PgComparisonOp,
        left: Box<ExecutionExpr>,
        right: Box<ExecutionExpr>,
    },
    IsNull(Box<ExecutionExpr>),
    IsNotNull(Box<ExecutionExpr>),
    IsNan(Box<ExecutionExpr>),
    IsNotNan(Box<ExecutionExpr>),
    BooleanTest {
        kind: BooleanTestKind,
        value: Box<ExecutionExpr>,
    },
    And(Box<[ExecutionExpr]>),
    Or(Box<[ExecutionExpr]>),
    Not(Box<ExecutionExpr>),
    Relabel {
        value: Box<ExecutionExpr>,
        result_type: ExprType,
    },
    WidenInteger {
        value: Box<ExecutionExpr>,
        result_type: ExprType,
    },
    Case {
        when_then: Box<[CaseWhen]>,
        else_expr: Option<Box<ExecutionExpr>>,
        result_type: ExprType,
    },
    InList {
        value: Box<ExecutionExpr>,
        list: Box<[ExecutionExpr]>,
        negated: bool,
    },
    Function {
        kind: ScalarFunctionKind,
        arguments: Box<[ExecutionExpr]>,
        input_collation: pg_sys::Oid,
        result_type: ExprType,
    },
    Postgres(PostgresEvalExpr),
}

impl ExecutionExpr {
    /// Whether evaluating this expression is a side-effect-free read of an
    /// already materialized column or output that can safely be duplicated or
    /// dropped when composing projections.
    #[inline]
    pub const fn is_simple_reference(&self) -> bool {
        matches!(
            self,
            Self::Column(_) | Self::Output(_) | Self::DecimalOutput { .. }
        )
    }

    /// Whether this expression can be proven to execute in `expected`'s fixed
    /// decimal type, either directly or by typing a bare `Output`.
    #[inline]
    pub fn matches_fixed_decimal(&self, expected: FixedDecimalType) -> bool {
        matches!(self, Self::Output(_)) || self.decimal_type() == Some(expected)
    }

    /// Prove this expression executes in `expected`'s fixed decimal type,
    /// upgrading a bare `Output` to `DecimalOutput { decimal_type: expected }`.
    /// Returns `Err(self)` unchanged when the expression cannot locally prove
    /// that fixed decimal type.
    pub fn into_fixed_decimal(
        self,
        expected: FixedDecimalType,
    ) -> Result<Self, Self> {
        match self {
            Self::Output(output) => Ok(Self::DecimalOutput {
                output,
                decimal_type: expected,
            }),
            expression if expression.decimal_type() == Some(expected) => {
                Ok(expression)
            }
            expression => Err(expression),
        }
    }

    /// The reference to output `output` of execution type `execution_type`:
    /// a `DecimalOutput` in a fixed decimal type, or else an `Output`, the
    /// one representation of each output every producer builds.
    pub fn output_in(output: OutputId, execution_type: ExprType) -> Self {
        match FixedDecimalType::for_type(execution_type) {
            Some(decimal_type) => Self::DecimalOutput {
                output,
                decimal_type,
            },
            None => Self::Output(output),
        }
    }

    /// The output this expression references, in either representation.
    #[inline]
    pub const fn output_id(&self) -> Option<OutputId> {
        match self {
            Self::Output(output) | Self::DecimalOutput { output, .. } => {
                Some(*output)
            }
            _ => None,
        }
    }

    /// This output reference reading `output` instead, in the same
    /// representation; `None` for an expression that is not one.
    #[inline]
    pub const fn with_output(&self, output: OutputId) -> Option<Self> {
        match self {
            Self::Output(_) => Some(Self::Output(output)),
            Self::DecimalOutput { decimal_type, .. } => Some(Self::DecimalOutput {
                output,
                decimal_type: *decimal_type,
            }),
            _ => None,
        }
    }

    /// Whether two simple references read the same value: the same column,
    /// or the same output in either of its representations.
    pub fn same_reference(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Column(left), Self::Column(right)) => left == right,
            _ => self
                .output_id()
                .is_some_and(|output| other.output_id() == Some(output)),
        }
    }

    /// Fixed decimal execution type carried by this expression's structure.
    /// Storage columns are Decimal128; a DecimalOutput's type is checked
    /// against its plan-node fact by validation. CASE and COALESCE take
    /// DataFusion's common type of their branches.
    pub fn decimal_type(&self) -> Option<FixedDecimalType> {
        match self {
            Self::Column(column) => {
                Decimal128Semantics::for_type(column.value_type).map(Into::into)
            }
            Self::DecimalValue { decimal_type, .. }
            | Self::DecimalOutput { decimal_type, .. } => Some(*decimal_type),
            Self::DecimalArithmetic { result_type, .. }
            | Self::IntegerToDecimal { result_type, .. }
            | Self::DecimalRound { result_type, .. } => Some(*result_type),
            Self::Function {
                kind: ScalarFunctionKind::Abs,
                arguments,
                result_type,
                ..
            } if result_type.type_oid == pg_sys::NUMERICOID => match &arguments[..] {
                [value] => value.decimal_type(),
                _ => None,
            },
            // A relabel to unconstrained `numeric` keeps every value in the
            // fixed type it has, as a set operation's column of mixed
            // typmods does (`generate_setop_tlist`).
            Self::Relabel { value, result_type }
                if result_type.type_oid == pg_sys::NUMERICOID
                    && result_type.typmod == -1
                    && result_type.collation == pg_sys::InvalidOid =>
            {
                value.decimal_type()
            }
            Self::Relabel { value, result_type } => {
                let result = FixedDecimalType::for_type(*result_type)?;
                (value.decimal_type() == Some(result)).then_some(result)
            }
            Self::Case {
                when_then,
                else_expr,
                result_type,
            } if result_type.type_oid == pg_sys::NUMERICOID => Self::common_decimal(
                when_then
                    .iter()
                    .map(CaseWhen::then)
                    .chain(else_expr.as_deref()),
            ),
            Self::Function {
                kind: ScalarFunctionKind::Coalesce,
                arguments,
                result_type,
                ..
            } if result_type.type_oid == pg_sys::NUMERICOID => {
                Self::common_decimal(arguments.iter())
            }
            _ => None,
        }
    }

    /// The engine representation of this value as an operand of a built-in
    /// NUMERIC operator. A fixed decimal value types itself
    /// ([`Self::decimal_type`]); an output takes its engine type from
    /// `leaf_type`, its execution type, and a NUMERIC runtime value is
    /// [`NumericRepr::Float64Value`]. Float64 arithmetic and conditionals
    /// derive theirs from their operands ([`Self::common_float`]); any other
    /// value takes its own static execution type without calling
    /// [`Self::execution_type_with`].
    pub fn numeric_repr(
        &self,
        leaf_type: impl Fn(&Self) -> Option<ExprType>,
    ) -> Option<NumericRepr> {
        self.numeric_repr_with(&leaf_type)
    }

    fn numeric_repr_with(
        &self,
        leaf_type: &dyn Fn(&Self) -> Option<ExprType>,
    ) -> Option<NumericRepr> {
        if let Some(decimal) = self.decimal_type() {
            return Some(NumericRepr::Decimal(decimal));
        }
        let execution_type = match self {
            Self::Value(_) => {
                let value_type = leaf_type(self)?;
                if value_type.type_oid == pg_sys::NUMERICOID {
                    return (value_type.typmod == -1)
                        .then_some(NumericRepr::Float64Value);
                }
                value_type
            }
            Self::Output(_) => leaf_type(self)?,
            Self::Relabel { value, result_type }
                if result_type.type_oid == pg_sys::NUMERICOID
                    && result_type.typmod == -1
                    && result_type.collation == pg_sys::InvalidOid =>
            {
                return value.numeric_repr_with(leaf_type);
            }
            Self::Function {
                kind:
                    ScalarFunctionKind::Add
                    | ScalarFunctionKind::Subtract
                    | ScalarFunctionKind::Multiply
                    | ScalarFunctionKind::Divide,
                arguments,
                result_type,
                ..
            } if result_type.type_oid == pg_sys::NUMERICOID => {
                let [left, right] = &arguments[..] else {
                    return None;
                };
                let reprs = [
                    left.numeric_repr_with(leaf_type)?,
                    right.numeric_repr_with(leaf_type)?,
                ];
                return reprs
                    .contains(&NumericRepr::Float64)
                    .then_some(NumericRepr::Float64);
            }
            Self::Function {
                kind: ScalarFunctionKind::Coalesce,
                arguments,
                result_type,
                ..
            } if result_type.type_oid == pg_sys::NUMERICOID => {
                return Self::common_float(arguments.iter(), leaf_type);
            }
            Self::Case {
                when_then,
                else_expr,
                result_type,
            } if result_type.type_oid == pg_sys::NUMERICOID => {
                return Self::common_float(
                    when_then
                        .iter()
                        .map(CaseWhen::then)
                        .chain(else_expr.as_deref()),
                    leaf_type,
                );
            }
            Self::Function {
                kind, result_type, ..
            } => kind.execution_result_type().unwrap_or(*result_type),
            _ => self.result_type_hint()?,
        };
        match NumericRepr::for_execution_type(execution_type)? {
            NumericRepr::Decimal(_) => None,
            repr => Some(repr),
        }
    }

    /// The representation of conditional branches without a common fixed
    /// type: Float64 when every branch is Float64 or a runtime value and at
    /// least one is Float64, and a runtime value, like a bare parameter, when
    /// every branch is one. Such a value compares as a runtime value does
    /// but has no execution type of its own, so it is never an output. A
    /// branch with an exact decimal or integer representation declines,
    /// since Float64 would make it approximate.
    fn common_float<'a>(
        branches: impl Iterator<Item = &'a ExecutionExpr>,
        leaf_type: &dyn Fn(&Self) -> Option<ExprType>,
    ) -> Option<NumericRepr> {
        let mut common = None;
        for branch in branches {
            match branch.numeric_repr_with(leaf_type)? {
                NumericRepr::Float64 => common = Some(NumericRepr::Float64),
                NumericRepr::Float64Value => {
                    common.get_or_insert(NumericRepr::Float64Value);
                }
                NumericRepr::Decimal(_) | NumericRepr::Integer(_) => return None,
            }
        }
        common
    }

    /// Common fixed type of conditional branches, all of which must have one.
    fn common_decimal<'a>(
        mut branches: impl Iterator<Item = &'a ExecutionExpr>,
    ) -> Option<FixedDecimalType> {
        let first = branches.next()?.decimal_type()?;
        branches.try_fold(first, |common, branch| {
            common.common(branch.decimal_type()?)
        })
    }

    /// The engine execution type of this expression, resolving leaf `Output`
    /// and `Value` facts from the caller.
    ///
    /// Leaf facts flow strictly one way into `decimal_type`, `numeric_repr`
    /// and `bpchar_width`, and from there to the composite execution type. A
    /// NUMERIC runtime value, bare or a conditional over runtime values alone,
    /// has no standalone execution type.
    pub fn execution_type_with(
        &self,
        output_execution_type: &dyn Fn(OutputId) -> Option<ExprType>,
        output_bpchar_width: &dyn Fn(OutputId) -> Option<BpcharWidth>,
        runtime_value_type: &dyn Fn(RuntimeValueId) -> Option<ExprType>,
    ) -> Option<ExprType> {
        if let Some(decimal_type) = self.decimal_type() {
            return Some(decimal_type.value_type());
        }
        match self {
            Self::Output(output) => {
                return output_execution_type(*output);
            }
            Self::Value(value) => {
                return runtime_value_type(*value)
                    .filter(|value_type| value_type.type_oid != pg_sys::NUMERICOID);
            }
            Self::Function { kind, .. } => {
                if let Some(execution_type) = kind.execution_result_type() {
                    return Some(execution_type);
                }
            }
            _ => {}
        }
        let value_type = self.result_type_hint()?;
        if value_type.type_oid == pg_sys::BPCHAROID {
            return Some(
                self.bpchar_width_with(output_bpchar_width)
                    .execution_type(value_type),
            );
        }
        if value_type.type_oid == pg_sys::NUMERICOID {
            let repr = self.numeric_repr_with(&|leaf| match *leaf {
                Self::Output(output) => output_execution_type(output),
                Self::Value(value) => runtime_value_type(value),
                _ => None,
            });
            match repr {
                Some(NumericRepr::Float64) => {
                    return Some(ExprType {
                        type_oid: pg_sys::FLOAT8OID,
                        typmod: -1,
                        collation: pg_sys::InvalidOid,
                    });
                }
                // Runtime values alone, as a bare NUMERIC runtime value.
                Some(NumericRepr::Float64Value) => return None,
                _ => {}
            }
        }
        Some(value_type)
    }

    /// The engine type of this value provable from its structure alone,
    /// without input output or runtime-value facts.
    pub fn execution_type_hint(&self) -> Option<ExprType> {
        self.execution_type_with(&|_| None, &|_| None, &|_| None)
    }

    /// Call `visit` with each column and output reference this expression
    /// reads, including the inputs of a PostgreSQL-evaluated expression.
    pub fn for_each_reference(&self, visit: &mut dyn FnMut(&Self)) {
        self.for_each_subexpression(&mut |expression| {
            if expression.is_simple_reference() {
                visit(expression);
            }
        });
    }

    /// Whether the expression calls a volatile function, which PostgreSQL
    /// evaluates once per row it reaches (`contain_volatile_functions`, kept
    /// by a PostgreSQL-evaluated expression).
    pub fn is_volatile(&self) -> bool {
        let mut volatile = false;
        self.for_each_subexpression(&mut |expression| {
            volatile |= matches!(
                expression,
                Self::Postgres(postgres)
                    if postgres.volatility() == PostgresExprVolatility::Volatile
            );
        });
        volatile
    }

    /// Whether evaluating the expression on any row raises no error and
    /// calls no volatile function, so the engine may evaluate it on rows
    /// PostgreSQL never evaluates it on: references and constants,
    /// comparisons, IN lists, NULL, NaN and Boolean tests of them, Boolean
    /// connectives, casts that keep the value or round it to a float
    /// (relabel, integer widening, integer or `real` to a float), and fixed
    /// decimal `+ - * /` whose result needs no precision cap
    /// ([`FixedDecimalType::arithmetic_fits`]), dividing only by a constant
    /// `nonzero` proves non-zero. A PostgreSQL-evaluated expression, which
    /// may raise or be volatile, never qualifies.
    pub fn cannot_fail(&self, nonzero: &dyn Fn(RuntimeValueId) -> bool) -> bool {
        match self {
            Self::Column(_)
            | Self::Output(_)
            | Self::DecimalOutput { .. }
            | Self::Value(_)
            | Self::Null(_)
            | Self::DecimalValue { .. }
            | Self::BpcharValue { .. } => true,
            Self::Comparison { left, right, .. } => {
                left.cannot_fail(nonzero) && right.cannot_fail(nonzero)
            }
            Self::DecimalBoundComparison { operand: value, .. }
            | Self::IsNull(value)
            | Self::IsNotNull(value)
            | Self::IsNan(value)
            | Self::IsNotNan(value)
            | Self::StrictTrue(value)
            | Self::StrictFalse(value)
            | Self::Not(value)
            | Self::BooleanTest { value, .. }
            | Self::Relabel { value, .. }
            | Self::WidenInteger { value, .. } => value.cannot_fail(nonzero),
            Self::And(items) | Self::Or(items) => {
                items.iter().all(|item| item.cannot_fail(nonzero))
            }
            Self::InList { value, list, .. } => {
                value.cannot_fail(nonzero)
                    && list.iter().all(|item| item.cannot_fail(nonzero))
            }
            Self::Function {
                kind: ScalarFunctionKind::FloatCast,
                arguments,
                ..
            } => arguments
                .iter()
                .all(|argument| argument.cannot_fail(nonzero)),
            Self::DecimalArithmetic {
                operator,
                left,
                right,
                ..
            } => {
                let fits = match (left.decimal_type(), right.decimal_type()) {
                    (Some(left), Some(right)) => {
                        left.arithmetic_fits(*operator, right)
                    }
                    _ => false,
                };
                let divisor = !matches!(operator, DecimalOperator::Divide)
                    || matches!(
                        right.as_ref(),
                        Self::DecimalValue { value, .. } if nonzero(*value)
                    );
                fits && divisor
                    && left.cannot_fail(nonzero)
                    && right.cannot_fail(nonzero)
            }
            Self::IntegerToDecimal { .. }
            | Self::DecimalRound { .. }
            | Self::DecimalToInteger { .. }
            | Self::Case { .. }
            | Self::Function { .. }
            | Self::Postgres(_) => false,
        }
    }

    /// Call `visit` with this expression and each expression inside it,
    /// the inputs of a PostgreSQL-evaluated expression included.
    fn for_each_subexpression(&self, visit: &mut dyn FnMut(&Self)) {
        visit(self);
        match self {
            Self::Column(_)
            | Self::Output(_)
            | Self::DecimalOutput { .. }
            | Self::Value(_)
            | Self::Null(_)
            | Self::DecimalValue { .. }
            | Self::BpcharValue { .. } => {}
            Self::Comparison { left, right, .. }
            | Self::DecimalArithmetic { left, right, .. } => {
                left.for_each_subexpression(visit);
                right.for_each_subexpression(visit);
            }
            Self::IntegerToDecimal { value, .. }
            | Self::DecimalRound { value, .. }
            | Self::DecimalToInteger { value, .. }
            | Self::DecimalBoundComparison { operand: value, .. }
            | Self::IsNull(value)
            | Self::IsNotNull(value)
            | Self::IsNan(value)
            | Self::IsNotNan(value)
            | Self::StrictTrue(value)
            | Self::StrictFalse(value)
            | Self::Not(value)
            | Self::BooleanTest { value, .. }
            | Self::Relabel { value, .. }
            | Self::WidenInteger { value, .. } => value.for_each_subexpression(visit),
            Self::And(children) | Self::Or(children) => {
                for child in children {
                    child.for_each_subexpression(visit);
                }
            }
            Self::Case {
                when_then,
                else_expr,
                ..
            } => {
                for branch in when_then {
                    branch.when().for_each_subexpression(visit);
                    branch.then().for_each_subexpression(visit);
                }
                if let Some(else_expr) = else_expr {
                    else_expr.for_each_subexpression(visit);
                }
            }
            Self::InList { value, list, .. } => {
                value.for_each_subexpression(visit);
                for item in list {
                    item.for_each_subexpression(visit);
                }
            }
            Self::Function { arguments, .. } => {
                for argument in arguments {
                    argument.for_each_subexpression(visit);
                }
            }
            Self::Postgres(expression) => {
                for input in expression.inputs() {
                    input.expression().for_each_subexpression(visit);
                }
            }
        }
    }

    /// PostgreSQL-style per-tuple operator units used by the central query
    /// cost estimator. Leaf references are free; calls, comparisons, tests,
    /// and IN-list comparisons each contribute one operator unit.
    pub(crate) fn cost_units(&self) -> usize {
        match self {
            Self::Column(_)
            | Self::Value(_)
            | Self::Null(_)
            | Self::DecimalValue { .. }
            | Self::BpcharValue { .. }
            | Self::Output(_)
            | Self::DecimalOutput { .. } => 0,
            Self::Comparison { left, right, .. }
            | Self::DecimalArithmetic { left, right, .. } => {
                1 + left.cost_units() + right.cost_units()
            }
            Self::IntegerToDecimal { value, .. }
            | Self::DecimalRound { value, .. }
            | Self::DecimalToInteger { value, .. }
            | Self::DecimalBoundComparison { operand: value, .. } => {
                1 + value.cost_units()
            }
            Self::IsNull(value)
            | Self::IsNotNull(value)
            | Self::IsNan(value)
            | Self::IsNotNan(value)
            | Self::StrictTrue(value)
            | Self::StrictFalse(value)
            | Self::Not(value)
            | Self::BooleanTest { value, .. } => 1 + value.cost_units(),
            Self::Relabel { value, .. } => value.cost_units(),
            Self::WidenInteger { value, .. } => 1 + value.cost_units(),
            Self::And(children) | Self::Or(children) => {
                children.iter().map(Self::cost_units).sum()
            }
            Self::Case {
                when_then,
                else_expr,
                ..
            } => {
                when_then
                    .iter()
                    .map(|branch| {
                        branch.when().cost_units() + branch.then().cost_units()
                    })
                    .sum::<usize>()
                    + else_expr.as_deref().map(Self::cost_units).unwrap_or(0)
            }
            Self::InList { value, list, .. } => {
                value.cost_units()
                    + list.iter().map(Self::cost_units).sum::<usize>()
                    + list.len()
            }
            Self::Function { arguments, .. } => {
                1 + arguments.iter().map(Self::cost_units).sum::<usize>()
            }
            Self::Postgres(expression) => {
                1 + expression
                    .inputs()
                    .iter()
                    .map(|input| input.expression().cost_units())
                    .sum::<usize>()
            }
        }
    }

    pub fn result_type_hint(&self) -> Option<ExprType> {
        match self {
            Self::Column(column) => Some(column.value_type),
            Self::Null(value_type) => Some(*value_type),
            Self::DecimalValue { decimal_type, .. } => {
                Some(decimal_type.value_type())
            }
            Self::DecimalRound {
                rounding: DecimalRounding::Typmod,
                result_type,
                ..
            } => Some(result_type.value_type()),
            Self::DecimalArithmetic { .. }
            | Self::IntegerToDecimal { .. }
            | Self::DecimalRound {
                rounding: DecimalRounding::Round,
                ..
            } => Some(ExprType {
                type_oid: pg_sys::NUMERICOID,
                typmod: -1,
                collation: pg_sys::InvalidOid,
            }),
            Self::Comparison { .. }
            | Self::DecimalBoundComparison { .. }
            | Self::IsNull(_)
            | Self::IsNotNull(_)
            | Self::IsNan(_)
            | Self::IsNotNan(_)
            | Self::StrictTrue(_)
            | Self::StrictFalse(_)
            | Self::BooleanTest { .. }
            | Self::And(_)
            | Self::Or(_)
            | Self::Not(_)
            | Self::InList { .. } => Some(ExprType {
                type_oid: pg_sys::BOOLOID,
                typmod: -1,
                collation: pg_sys::InvalidOid,
            }),
            Self::Relabel { result_type, .. }
            | Self::WidenInteger { result_type, .. }
            | Self::DecimalToInteger { result_type, .. }
            | Self::Case { result_type, .. }
            | Self::Function { result_type, .. } => Some(*result_type),
            Self::Postgres(expression) => Some(expression.result_type()),
            Self::Value(_)
            | Self::BpcharValue { .. }
            | Self::Output(_)
            | Self::DecimalOutput { .. } => None,
        }
    }

    pub fn has_postgres_fallback(&self) -> bool {
        self.postgres_fallback_count() != 0
    }

    pub fn postgres_fallback_count(&self) -> usize {
        match self {
            Self::Comparison { left, right, .. }
            | Self::DecimalArithmetic { left, right, .. } => {
                left.postgres_fallback_count() + right.postgres_fallback_count()
            }
            Self::IntegerToDecimal { value, .. }
            | Self::DecimalRound { value, .. }
            | Self::DecimalToInteger { value, .. }
            | Self::DecimalBoundComparison { operand: value, .. } => {
                value.postgres_fallback_count()
            }
            Self::IsNull(value)
            | Self::IsNotNull(value)
            | Self::IsNan(value)
            | Self::IsNotNan(value)
            | Self::StrictTrue(value)
            | Self::StrictFalse(value)
            | Self::Not(value)
            | Self::BooleanTest { value, .. }
            | Self::Relabel { value, .. } => value.postgres_fallback_count(),
            Self::WidenInteger { value, .. } => value.postgres_fallback_count(),
            Self::And(children) | Self::Or(children) => {
                children.iter().map(Self::postgres_fallback_count).sum()
            }
            Self::Function { arguments, .. } => {
                arguments.iter().map(Self::postgres_fallback_count).sum()
            }
            Self::Case {
                when_then,
                else_expr,
                ..
            } => {
                when_then
                    .iter()
                    .map(|branch| {
                        branch.when().postgres_fallback_count()
                            + branch.then().postgres_fallback_count()
                    })
                    .sum::<usize>()
                    + else_expr
                        .as_deref()
                        .map(Self::postgres_fallback_count)
                        .unwrap_or(0)
            }
            Self::InList { value, list, .. } => {
                value.postgres_fallback_count()
                    + list
                        .iter()
                        .map(Self::postgres_fallback_count)
                        .sum::<usize>()
            }
            Self::Postgres(expression) => {
                1 + expression
                    .inputs()
                    .iter()
                    .map(|input| input.expression().postgres_fallback_count())
                    .sum::<usize>()
            }
            Self::Column(_)
            | Self::Value(_)
            | Self::Null(_)
            | Self::DecimalValue { .. }
            | Self::BpcharValue { .. }
            | Self::Output(_)
            | Self::DecimalOutput { .. } => 0,
        }
    }
}
