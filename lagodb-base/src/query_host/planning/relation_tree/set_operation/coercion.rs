//! The common column types of a set operation's inputs.
//!
//! PostgreSQL resolves each column of a set operation to one type
//! (`transformSetOperationTree`, `select_common_type`) and coerces a leaf
//! column of another type above the leaf (`generate_setop_tlist`): a cast
//! such as `int4 -> int8` or `int4 -> numeric`, or, for a column of the same
//! type under another typmod, only a relabel to the operation's typmod, which
//! keeps every value. DataFusion likewise casts every UNION input to the
//! common type of its columns (`coerce_union_schema`).
//!
//! Here each column takes one engine type across the inputs, and an input
//! whose column differs ends in a projection converting it, as DataFusion's
//! coercion projects each input. Every conversion keeps the value: integer
//! widening, an integer's exact decimal image, a fixed decimal raised to the
//! common integer digits and scale ([`FixedDecimalType::common`]), and a
//! relabel between binary-coercible types. A NUMERIC column then executes
//! in the common scale, as a CASE over its branches does.

use lagodb_core::expr::{ExprType, PgBpcharSemantics};
use lagodb_core::query_contract::OutputId;
use lagodb_query::plan::{
    BpcharWidth, DecimalRounding, ExecutionExpr, FixedDecimalType, ProjectExpr,
};
use pgrx::pg_sys;

use super::DerivedRows;
use crate::query_host::planning::expression::OutputValue;
use crate::query_host::planning::relation_tree::{RelationNode, RelationTreePlanner};

/// Proven type conversion for one column of a set-operation input.
#[derive(Clone, Copy)]
enum CoercionPlan {
    Numeric {
        from_numeric: bool,
        source: FixedDecimalType,
        target: FixedDecimalType,
        value_type: ExprType,
    },
    WidenInteger {
        value_type: ExprType,
    },
    Relabel {
        value_type: ExprType,
    },
}

impl CoercionPlan {
    /// Whether this conversion can be applied directly to a leaf `ProjectExpr`'s
    /// expression without an intermediate `Project` boundary.
    fn can_apply_to_leaf(self, leaf: &ExecutionExpr) -> bool {
        match self {
            Self::Numeric {
                from_numeric: true,
                source,
                ..
            } => leaf.matches_fixed_decimal(source),
            Self::Numeric {
                from_numeric: false,
                ..
            }
            | Self::WidenInteger { .. }
            | Self::Relabel { .. } => true,
        }
    }

    fn apply(self, value: ExecutionExpr) -> ExecutionExpr {
        match self {
            Self::Numeric {
                from_numeric,
                source,
                target,
                value_type,
            } => {
                let mut value = if from_numeric {
                    value.into_fixed_decimal(source).expect(
                        "NUMERIC coercion input has proven fixed decimal type",
                    )
                } else {
                    ExecutionExpr::IntegerToDecimal {
                        value: Box::new(value),
                        result_type: source,
                    }
                };
                if source != target {
                    // The target holds the source's integer digits and
                    // scale, so the typmod coercion neither rounds nor
                    // overflows.
                    value = ExecutionExpr::DecimalRound {
                        value: Box::new(value),
                        rounding: DecimalRounding::Typmod,
                        result_type: target,
                    };
                }
                ExecutionExpr::Relabel {
                    value: Box::new(value),
                    result_type: value_type,
                }
            }
            Self::WidenInteger { value_type } => ExecutionExpr::WidenInteger {
                value: Box::new(value),
                result_type: value_type,
            },
            Self::Relabel { value_type } => ExecutionExpr::Relabel {
                value: Box::new(value),
                result_type: value_type,
            },
        }
    }
}

impl RelationTreePlanner {
    /// `inputs` with every column of `types` and one engine type per
    /// column, each input that needs a conversion ending in a projection
    /// converting it.
    pub(super) fn coerce_set_operation_inputs(
        &mut self,
        types: &[ExprType],
        inputs: Vec<DerivedRows>,
    ) -> Option<Vec<DerivedRows>> {
        if inputs
            .iter()
            .any(|input| input.columns.len() != types.len())
        {
            return None;
        }
        let execution_types = types
            .iter()
            .enumerate()
            .map(|(index, &value_type)| {
                Self::common_execution_type(
                    value_type,
                    inputs.iter().map(|input| &input.columns[index]),
                )
            })
            .collect::<Option<Vec<_>>>()?;
        inputs
            .into_iter()
            .map(|input| self.coerce_input(input, types, &execution_types))
            .collect()
    }

    fn coerce_input(
        &mut self,
        input: DerivedRows,
        types: &[ExprType],
        execution_types: &[ExprType],
    ) -> Option<DerivedRows> {
        let plans = input
            .columns
            .iter()
            .zip(types.iter().zip(execution_types))
            .map(|(column, (&value_type, &execution_type))| {
                Self::plan_column_conversion(column, value_type, execution_type)
            })
            .collect::<Option<Vec<_>>>()?;
        if plans.iter().all(Option::is_none) {
            return Some(input);
        }
        if Self::can_fuse_project(&input.node, &input.columns, &plans) {
            let RelationNode::Project {
                input: leaf_input,
                expressions: leaf_expressions,
                estimated_width,
            } = input.node
            else {
                unreachable!("can_fuse_project verified RelationNode::Project")
            };
            let mut expressions = Vec::with_capacity(plans.len());
            let mut columns = Vec::with_capacity(plans.len());
            for (((leaf, column), plan), (&value_type, &execution_type)) in
                leaf_expressions
                    .into_iter()
                    .zip(&input.columns)
                    .zip(plans)
                    .zip(types.iter().zip(execution_types))
            {
                let output = leaf.output();
                let projected = match plan {
                    Some(plan) => ProjectExpr::new(
                        plan.apply(leaf.into_expression()),
                        value_type,
                        output,
                        true,
                    ),
                    None => leaf,
                };
                expressions.push(projected);
                columns.push(Self::coerced_column(
                    output,
                    column,
                    value_type,
                    execution_type,
                ));
            }
            return Some(DerivedRows {
                node: RelationNode::Project {
                    input: leaf_input,
                    expressions: expressions.into_boxed_slice(),
                    estimated_width,
                },
                columns,
                estimate: input.estimate,
            });
        }
        let mut expressions = Vec::with_capacity(plans.len());
        let mut columns = Vec::with_capacity(plans.len());
        for ((plan, column), (&value_type, &execution_type)) in plans
            .into_iter()
            .zip(&input.columns)
            .zip(types.iter().zip(execution_types))
        {
            let output = self.allocate_output();
            let value = match plan {
                Some(plan) => plan.apply(column.value().clone()),
                None => column.value().clone(),
            };
            expressions.push(ProjectExpr::new(value, value_type, output, true));
            columns.push(Self::coerced_column(
                output,
                column,
                value_type,
                execution_type,
            ));
        }
        Some(DerivedRows {
            node: RelationNode::Project {
                input: Box::new(input.node),
                expressions: expressions.into_boxed_slice(),
                estimated_width: input.estimate.width,
            },
            columns,
            estimate: input.estimate,
        })
    }

    fn can_fuse_project(
        node: &RelationNode,
        columns: &[OutputValue],
        plans: &[Option<CoercionPlan>],
    ) -> bool {
        let RelationNode::Project { expressions, .. } = node else {
            return false;
        };
        expressions.len() == columns.len()
            && expressions.iter().zip(columns).zip(plans).all(
                |((leaf, column), &plan)| {
                    leaf.output() == column.output()
                        && plan.is_none_or(|plan| {
                            plan.can_apply_to_leaf(leaf.expression())
                        })
                },
            )
    }

    fn coerced_column(
        output: OutputId,
        source: &OutputValue,
        value_type: ExprType,
        execution_type: ExprType,
    ) -> OutputValue {
        if value_type.type_oid == pg_sys::BPCHAROID {
            OutputValue::with_bpchar_width(output, value_type, source.bpchar_width())
        } else {
            OutputValue::new(output, value_type, execution_type)
        }
    }

    /// The engine type of a column of PostgreSQL type `value_type` across
    /// `columns`: theirs when they all have that type and share one;
    /// otherwise the common fixed decimal of a NUMERIC column, or the
    /// operation's type of any other. `bpchar` branches keep their individual
    /// widths and merge them at the set operation's output boundary.
    fn common_execution_type<'a>(
        value_type: ExprType,
        columns: impl Iterator<Item = &'a OutputValue> + Clone,
    ) -> Option<ExprType> {
        if value_type.type_oid == pg_sys::BPCHAROID {
            return Some(value_type);
        }
        let mut shared = columns.clone().map(OutputValue::execution_type);
        let first = shared.next()?;
        if shared.all(|execution_type| execution_type == first)
            && columns
                .clone()
                .all(|column| column.value_type() == value_type)
        {
            return Some(first);
        }
        if value_type.type_oid != pg_sys::NUMERICOID {
            return Some(value_type);
        }
        let mut images = columns.map(Self::decimal_image);
        let first = images.next()??;
        images
            .try_fold(first, |common, image| common.common(image?))
            .map(FixedDecimalType::value_type)
    }

    /// The fixed decimal a NUMERIC or integer column executes in.
    fn decimal_image(column: &OutputValue) -> Option<FixedDecimalType> {
        let (value_type, execution_type) =
            (column.value_type(), column.execution_type());
        if value_type.type_oid == pg_sys::NUMERICOID {
            FixedDecimalType::for_type(execution_type)
        } else if execution_type == value_type
            && value_type.typmod == -1
            && value_type.collation == pg_sys::InvalidOid
        {
            FixedDecimalType::for_integer(value_type.type_oid)
        } else {
            None
        }
    }

    /// The conversion needed to bring `column` to `value_type` executed as
    /// `execution_type`, or `None` when the column has both already. A
    /// conversion that could change a value declines.
    fn plan_column_conversion(
        column: &OutputValue,
        value_type: ExprType,
        execution_type: ExprType,
    ) -> Option<Option<CoercionPlan>> {
        if value_type.type_oid == pg_sys::BPCHAROID {
            let from = column.value_type();
            if from.type_oid != pg_sys::BPCHAROID {
                return None;
            }
            if from == value_type {
                return Some(None);
            }
            if value_type.typmod != -1 {
                let expected = PgBpcharSemantics::for_type(value_type)?;
                let width = column.bpchar_width();
                if width != BpcharWidth::NullOnly
                    && width != BpcharWidth::Known(expected)
                {
                    return None;
                }
            }
            return Some(Some(CoercionPlan::Relabel { value_type }));
        }
        if column.value_type() == value_type
            && column.execution_type() == execution_type
        {
            return Some(None);
        }
        let (from, from_execution) = (column.value_type(), column.execution_type());
        let plan = match value_type.type_oid {
            pg_sys::NUMERICOID => {
                let target = FixedDecimalType::for_type(execution_type)?;
                let source = Self::decimal_image(column)?;
                // A typmod the inputs share is the common type itself.
                if value_type.typmod != -1
                    && FixedDecimalType::for_type(value_type)? != target
                {
                    return None;
                }
                CoercionPlan::Numeric {
                    from_numeric: from.type_oid == pg_sys::NUMERICOID,
                    source,
                    target,
                    value_type,
                }
            }
            pg_sys::INT2OID | pg_sys::INT4OID | pg_sys::INT8OID => {
                if from_execution != from || execution_type != value_type {
                    return None;
                }
                CoercionPlan::WidenInteger { value_type }
            }
            _ => {
                // Another type converts only by relabeling a value whose
                // engine type is its PostgreSQL type, as a typmod change or
                // a binary-coercible cast such as varchar -> text does.
                if from_execution != from
                    || execution_type != value_type
                    || from.type_oid == pg_sys::NUMERICOID
                    || !unsafe {
                        pg_sys::IsBinaryCoercible(from.type_oid, value_type.type_oid)
                    }
                {
                    return None;
                }
                CoercionPlan::Relabel { value_type }
            }
        };
        Some(Some(plan))
    }
}
