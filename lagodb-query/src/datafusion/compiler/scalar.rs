//! Scalar subqueries a HAVING reads.
//!
//! Serially, each is DataFusion's uncorrelated scalar subquery, which its
//! physical planner runs once in `ScalarSubqueryExec`. A parallel run stages
//! each as a pre-stage instead (`parallel::scalar`), read through its slot.

use std::sync::Arc;

use arrow_schema::DataType;
use datafusion::common::{Column, DataFusionError};
use datafusion::logical_expr::expr_fn::scalar_subquery;
use datafusion::logical_expr::{Expr, LogicalPlan};

use super::DataFusionPlanError;
use super::expression::DataFusionExpressionCompiler;
use super::logical::DataFusionLogicalPlanCompiler;
use crate::datafusion::parallel::{ScalarSlot, ScalarSlotUdf};
use crate::plan::ScalarSubquery;

/// How the plan reads its scalar subqueries.
#[derive(Default)]
pub(super) enum CompiledScalars {
    /// As DataFusion scalar subqueries.
    #[default]
    Subqueries,
    /// Through the slots of the pre-stages staged so far, with the type
    /// DataFusion planned each to produce.
    Staged(Vec<(ScalarSlot, DataType)>),
}

impl DataFusionLogicalPlanCompiler<'_> {
    /// The expression reading `scalar`'s value.
    pub(super) fn scalar_reference(
        &self,
        scalar: &ScalarSubquery,
    ) -> Result<Expr, DataFusionPlanError> {
        match &self.scalars {
            CompiledScalars::Subqueries => {
                Ok(scalar_subquery(Arc::new(self.scalar_body(scalar)?)))
            }
            CompiledScalars::Staged(slots) => {
                let (slot, data_type) = slots
                    .iter()
                    .find(|(slot, _)| slot.id() == scalar.id())
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "scalar subquery {} is read before it was staged",
                            scalar.id().index()
                        ))
                    })?;
                Ok(ScalarSlotUdf::udf(slot.clone(), data_type.clone())
                    .call(Vec::new()))
            }
        }
    }

    /// A scalar subquery's body, projected to its one value.
    pub(super) fn scalar_body(
        &self,
        scalar: &ScalarSubquery,
    ) -> Result<LogicalPlan, DataFusionPlanError> {
        let value = Expr::Column(Column::new(
            Some(DataFusionExpressionCompiler::output_relation()),
            DataFusionExpressionCompiler::output_name(scalar.output()),
        ));
        Ok(self.node(scalar.input())?.project(vec![value])?.build()?)
    }

    /// Record a staged pre-stage's slot and the type DataFusion planned it
    /// to produce, for the plans after it.
    pub(super) fn stage_scalar(
        &mut self,
        slot: ScalarSlot,
        data_type: DataType,
    ) -> Result<(), DataFusionPlanError> {
        let CompiledScalars::Staged(slots) = &mut self.scalars else {
            return Err(DataFusionError::Internal(
                "a serial plan has no scalar pre-stage".to_owned(),
            )
            .into());
        };
        slots.push((slot, data_type));
        Ok(())
    }
}
