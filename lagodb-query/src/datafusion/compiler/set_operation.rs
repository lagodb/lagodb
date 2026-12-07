//! UNION, INTERSECT and EXCEPT lowering.

use datafusion::common::{Column, DataFusionError};
use datafusion::logical_expr::{Expr, LogicalPlanBuilder};

use crate::plan::{SetOperationKind, SetOperationNode};

use super::DataFusionPlanError;
use super::expression::DataFusionExpressionCompiler;
use super::logical::DataFusionLogicalPlanCompiler;

impl DataFusionLogicalPlanCompiler<'_> {
    /// Every input emits its columns' outputs in column order. DataFusion
    /// names a union's columns after its first input, and INTERSECT and
    /// EXCEPT keep their left input's, so the first input is renamed to the
    /// operation's outputs and the others keep their own, distinct names.
    /// INTERSECT and EXCEPT are DataFusion's semi and anti joins over the
    /// distinct left input, comparing every column with NULLs equal, as
    /// PostgreSQL's set operations do.
    pub(super) fn set_operation(
        &self,
        operation: &SetOperationNode,
    ) -> Result<LogicalPlanBuilder, DataFusionPlanError> {
        // Validation admits only inputs with one column per output.
        let invalid = || {
            DataFusionError::Plan(
                "set operation has an invalid input layout".to_owned(),
            )
        };
        let (first, rest) = operation.inputs().split_first().ok_or_else(invalid)?;
        let columns = SetOperationNode::input_columns(first).ok_or_else(invalid)?;
        let renamed = columns
            .iter()
            .zip(operation.outputs())
            .map(|(column, output)| {
                Expr::Column(Column::from_name(
                    DataFusionExpressionCompiler::output_name(*column),
                ))
                .alias(DataFusionExpressionCompiler::output_name(*output))
            })
            .collect::<Vec<_>>();
        let mut inputs = Vec::with_capacity(operation.inputs().len());
        inputs.push(self.node(first)?.project(renamed)?.build()?);
        for input in rest {
            inputs.push(self.node(input)?.build()?);
        }
        let mut inputs = inputs.into_iter();
        let first = inputs.next().ok_or_else(invalid)?;
        let combined = match operation.kind() {
            SetOperationKind::UnionAll | SetOperationKind::Union => {
                let mut union = LogicalPlanBuilder::from(first);
                for input in inputs {
                    union = union.union(input)?;
                }
                if operation.kind().is_distinct() {
                    union = union.distinct()?;
                }
                union
            }
            SetOperationKind::Intersect | SetOperationKind::Except => {
                let second = inputs.next().ok_or_else(invalid)?;
                let combined = if operation.kind() == SetOperationKind::Intersect {
                    LogicalPlanBuilder::intersect(first, second, false)?
                } else {
                    LogicalPlanBuilder::except(first, second, false)?
                };
                LogicalPlanBuilder::from(combined)
            }
        };
        combined
            .alias(DataFusionExpressionCompiler::output_relation())
            .map_err(Into::into)
    }
}
