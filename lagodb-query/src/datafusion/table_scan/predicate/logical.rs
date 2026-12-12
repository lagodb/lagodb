//! Logical-plan predicate lowering at the `TableProvider` boundary.

use std::borrow::Cow;

use arrow_schema::Schema;
use datafusion::common::ScalarValue;
use datafusion::functions::math::nans::IsNanFunc;
use datafusion::functions::string::starts_with::StartsWithFunc;
use datafusion::logical_expr::{Expr, Operator};
use lagodb_core::expr::BooleanTestKind;
use lagodb_core::runtime_api::{
    RuntimePredicateScalar, RuntimePredicateValue, RuntimePruningPredicate,
};

use super::DataFusionPredicateScalar;

/// One logical lowering decision. `complete` records whether the provider
/// predicate represents the entire DataFusion expression rather than only a
/// safe superset used for pruning. `source` is the DataFusion expression the
/// provider predicate was lowered from: the whole expression when complete,
/// otherwise only the conjuncts that survived lowering.
pub(in crate::datafusion::table_scan) struct LogicalPredicatePlan<'expr> {
    predicate: RuntimePruningPredicate<'expr>,
    source: Cow<'expr, Expr>,
    complete: bool,
}

impl<'expr> LogicalPredicatePlan<'expr> {
    const fn complete(
        predicate: RuntimePruningPredicate<'expr>,
        source: &'expr Expr,
    ) -> Self {
        Self {
            predicate,
            source: Cow::Borrowed(source),
            complete: true,
        }
    }

    pub(in crate::datafusion::table_scan) fn source(&self) -> &Expr {
        &self.source
    }

    pub(in crate::datafusion::table_scan) const fn predicate(
        &self,
    ) -> &RuntimePruningPredicate<'expr> {
        &self.predicate
    }

    pub(in crate::datafusion::table_scan) const fn is_complete(&self) -> bool {
        self.complete
    }

    pub(in crate::datafusion::table_scan) fn into_predicate(
        self,
    ) -> RuntimePruningPredicate<'expr> {
        self.predicate
    }
}

/// Resolve DataFusion columns to statement-bound source positions and lower
/// representable expression shapes. Provider capability is not decided here.
pub(in crate::datafusion::table_scan) struct LogicalPredicateAdapter<'a> {
    pub(super) source_schema: &'a Schema,
}

impl<'a> LogicalPredicateAdapter<'a> {
    pub(in crate::datafusion::table_scan) const fn new(
        source_schema: &'a Schema,
    ) -> Self {
        Self { source_schema }
    }

    pub(in crate::datafusion::table_scan) fn lower<'expr>(
        &self,
        expression: &'expr Expr,
    ) -> Option<LogicalPredicatePlan<'expr>> {
        if let Expr::BinaryExpr(binary) = expression {
            match binary.op {
                Operator::And => {
                    return Self::combine_and(
                        expression,
                        self.lower(&binary.left),
                        self.lower(&binary.right),
                    );
                }
                Operator::Or => {
                    return Self::combine_or(
                        expression,
                        self.lower(&binary.left),
                        self.lower(&binary.right),
                    );
                }
                _ => {}
            }
        }
        self.predicate(expression)
            .map(|predicate| LogicalPredicatePlan::complete(predicate, expression))
    }

    /// Lowers one expression that is not an AND or OR, entirely or not at all.
    fn predicate<'expr>(
        &self,
        expression: &'expr Expr,
    ) -> Option<RuntimePruningPredicate<'expr>> {
        match expression {
            Expr::Column(_) => self.boolean_column(expression, true),
            Expr::IsTrue(value) => self.boolean_test(value, BooleanTestKind::IsTrue),
            Expr::IsNotTrue(value) => {
                self.boolean_test(value, BooleanTestKind::IsNotTrue)
            }
            Expr::IsFalse(value) => {
                self.boolean_test(value, BooleanTestKind::IsFalse)
            }
            Expr::IsNotFalse(value) => {
                self.boolean_test(value, BooleanTestKind::IsNotFalse)
            }
            Expr::IsUnknown(value) => {
                self.boolean_test(value, BooleanTestKind::IsUnknown)
            }
            Expr::IsNotUnknown(value) => {
                self.boolean_test(value, BooleanTestKind::IsNotUnknown)
            }
            Expr::BinaryExpr(binary) => {
                self.comparison(&binary.left, binary.op, &binary.right)
            }
            Expr::Literal(value, _) => Self::boolean_literal(value),
            Expr::IsNull(value) => self
                .column(value)
                .map(RuntimePredicateScalar::Column)
                .map(RuntimePruningPredicate::IsNull),
            Expr::IsNotNull(value) => self
                .column(value)
                .map(RuntimePredicateScalar::Column)
                .map(RuntimePruningPredicate::IsNotNull),
            Expr::Not(value) => self.negated_unary(value),
            Expr::ScalarFunction(function)
                if function.func.inner().is::<IsNanFunc>() =>
            {
                self.nan_test(&function.args, false)
            }
            Expr::ScalarFunction(function)
                if function.func.inner().is::<StartsWithFunc>() =>
            {
                self.starts_with(&function.args)
            }
            _ => None,
        }
    }

    fn nan_test<'expr>(
        &self,
        arguments: &'expr [Expr],
        is_not_nan: bool,
    ) -> Option<RuntimePruningPredicate<'expr>> {
        let [value] = arguments else {
            return None;
        };
        let value = RuntimePredicateScalar::Column(self.column(value)?);
        Some(if is_not_nan {
            RuntimePruningPredicate::IsNotNan(value)
        } else {
            RuntimePruningPredicate::IsNan(value)
        })
    }

    fn negated_unary<'expr>(
        &self,
        expression: &'expr Expr,
    ) -> Option<RuntimePruningPredicate<'expr>> {
        if let Some(predicate) = self.boolean_column(expression, false) {
            return Some(predicate);
        }
        let Expr::ScalarFunction(function) = expression else {
            return None;
        };
        if function.func.inner().is::<IsNanFunc>() {
            self.nan_test(&function.args, true)
        } else {
            None
        }
    }

    fn combine_and<'expr>(
        expression: &'expr Expr,
        left: Option<LogicalPredicatePlan<'expr>>,
        right: Option<LogicalPredicatePlan<'expr>>,
    ) -> Option<LogicalPredicatePlan<'expr>> {
        match (left, right) {
            (Some(left), Some(right)) => Some(Self::combine(
                expression,
                left,
                right,
                Expr::and,
                RuntimePruningPredicate::and,
            )),
            (Some(plan), None) | (None, Some(plan)) => Some(LogicalPredicatePlan {
                complete: false,
                ..plan
            }),
            (None, None) => None,
        }
    }

    fn combine_or<'expr>(
        expression: &'expr Expr,
        left: Option<LogicalPredicatePlan<'expr>>,
        right: Option<LogicalPredicatePlan<'expr>>,
    ) -> Option<LogicalPredicatePlan<'expr>> {
        let (Some(left), Some(right)) = (left, right) else {
            return None;
        };
        Some(Self::combine(
            expression,
            left,
            right,
            Expr::or,
            RuntimePruningPredicate::or,
        ))
    }

    /// Joins two lowered children of `expression`. A complete result lowers
    /// all of `expression`; otherwise its source is rebuilt from the
    /// children's surviving conjuncts.
    fn combine<'expr>(
        expression: &'expr Expr,
        left: LogicalPredicatePlan<'expr>,
        right: LogicalPredicatePlan<'expr>,
        source: fn(Expr, Expr) -> Expr,
        predicate: fn(
            RuntimePruningPredicate<'expr>,
            RuntimePruningPredicate<'expr>,
        ) -> RuntimePruningPredicate<'expr>,
    ) -> LogicalPredicatePlan<'expr> {
        let complete = left.complete && right.complete;
        LogicalPredicatePlan {
            predicate: predicate(left.predicate, right.predicate),
            source: if complete {
                Cow::Borrowed(expression)
            } else {
                Cow::Owned(source(
                    left.source.into_owned(),
                    right.source.into_owned(),
                ))
            },
            complete,
        }
    }

    fn comparison<'expr>(
        &self,
        left: &'expr Expr,
        operator: Operator,
        right: &'expr Expr,
    ) -> Option<RuntimePruningPredicate<'expr>> {
        if matches!(
            operator,
            Operator::IsDistinctFrom | Operator::IsNotDistinctFrom
        ) {
            let (column, literal) = if let Expr::Literal(literal, _) = right {
                (left, literal)
            } else if let Expr::Literal(literal, _) = left {
                (right, literal)
            } else {
                return None;
            };
            let kind = DataFusionPredicateScalar::boolean_test(operator, literal)?;
            return self.boolean_test(column, kind);
        }
        if matches!(operator, Operator::Eq | Operator::Gt)
            && let (Some(left_column), Some(right_column)) =
                (self.column(left), self.column(right))
            && left_column == right_column
        {
            let column = RuntimePredicateScalar::Column(left_column);
            return Some(if operator == Operator::Eq {
                RuntimePruningPredicate::StrictTrue(column)
            } else {
                RuntimePruningPredicate::StrictFalse(column)
            });
        }
        if let (Some(column), Some(value)) =
            (self.comparison_column(left), Self::value(right))
        {
            return Some(RuntimePruningPredicate::Comparison {
                operator: DataFusionPredicateScalar::comparison_operator(operator)?,
                left: column,
                right: RuntimePredicateScalar::Value(value),
            });
        }
        let (Some(value), Some(column)) =
            (Self::value(left), self.comparison_column(right))
        else {
            return None;
        };
        Some(RuntimePruningPredicate::Comparison {
            operator: DataFusionPredicateScalar::comparison_operator(
                DataFusionPredicateScalar::reverse_operator(operator),
            )?,
            left: column,
            right: RuntimePredicateScalar::Value(value),
        })
    }

    fn starts_with<'expr>(
        &self,
        arguments: &'expr [Expr],
    ) -> Option<RuntimePruningPredicate<'expr>> {
        let [value, prefix] = arguments else {
            return None;
        };
        let column = self.column(value)?;
        let prefix = Self::value(prefix)?;
        if !matches!(prefix, RuntimePredicateValue::String(_)) {
            return None;
        }
        Some(RuntimePruningPredicate::StartsWith {
            value: RuntimePredicateScalar::Column(column),
            prefix: RuntimePredicateScalar::Value(prefix),
        })
    }

    pub(super) fn column(&self, expression: &Expr) -> Option<usize> {
        let Expr::Column(column) = expression else {
            return None;
        };
        self.source_schema.index_of(&column.name).ok()
    }

    fn comparison_column(
        &self,
        expression: &Expr,
    ) -> Option<RuntimePredicateScalar<'static>> {
        if let Some(column) = self.column(expression) {
            return Some(RuntimePredicateScalar::Column(column));
        }
        let Expr::Cast(cast) = expression else {
            return None;
        };
        let column = self.column(&cast.expr)?;
        let source = self.source_schema.field(column).data_type();
        let target = cast.field.data_type();
        if DataFusionPredicateScalar::binary_representation_cast(source, target) {
            return Some(RuntimePredicateScalar::Column(column));
        }
        let target = DataFusionPredicateScalar::integer_widening(source, target)?;
        Some(RuntimePredicateScalar::WidenedIntegerColumn { column, target })
    }

    fn boolean_literal(
        value: &ScalarValue,
    ) -> Option<RuntimePruningPredicate<'static>> {
        match value {
            ScalarValue::Boolean(Some(true)) => {
                Some(RuntimePruningPredicate::AlwaysTrue)
            }
            ScalarValue::Boolean(Some(false) | None) | ScalarValue::Null => {
                Some(RuntimePruningPredicate::AlwaysFalse)
            }
            _ => None,
        }
    }

    fn value(expression: &Expr) -> Option<RuntimePredicateValue<'_>> {
        let Expr::Literal(value, _) = expression else {
            return None;
        };
        DataFusionPredicateScalar::value(value)
    }
}
