//! Relational-plan lowering into a DataFusion physical plan.

use std::sync::Arc;

use datafusion::dataframe::DataFrame;
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::limit::GlobalLimitExec;
use lagodb_core::expr::RuntimeValue;
use lagodb_core::query_contract::CteId;

use crate::plan::{Precomputed, QueryFragment, QueryNode};

use super::DataFusionPlanError;
use super::logical::DataFusionLogicalPlanCompiler;
use super::runtime_value::LimitWindow;
use crate::datafusion::parallel::{
    CteStore, CteWriteExec, ParallelTableProvider, ScalarSlot,
};
use crate::datafusion::physical_plan::CompiledPhysicalPlan;
use crate::datafusion::postgres_eval::PgExprRuntime;
use crate::datafusion::scan_binding::ScanBindings;
use crate::datafusion::table_scan::ExternalTableProvider;

pub(in crate::datafusion) struct DataFusionPlanCompiler<'session> {
    session: &'session SessionContext,
    postgres: PgExprRuntime,
}

impl<'session> DataFusionPlanCompiler<'session> {
    pub(in crate::datafusion) const fn new(
        session: &'session SessionContext,
        postgres: PgExprRuntime,
    ) -> Self {
        Self { session, postgres }
    }

    pub(in crate::datafusion) async fn compile(
        &self,
        fragment: &QueryFragment,
        scans: &[Arc<ExternalTableProvider>],
        values: &[RuntimeValue],
    ) -> Result<CompiledPhysicalPlan, DataFusionPlanError> {
        let scans = ScanBindings::new(scans);
        let logical =
            DataFusionLogicalPlanCompiler::new(&scans, values, self.postgres);
        self.compile_root(fragment, &logical, values).await
    }

    /// The parallel plan and, before it, one pre-stage per CTE definition and
    /// per scalar subquery, each before the plans reading it
    /// ([`QueryFragment::precomputed`]). Each pre-stage is planned before
    /// those plans: a CTE's scans decode its runs with the schema DataFusion
    /// planned it to write, and a scalar's readers return the type DataFusion
    /// planned it to produce.
    pub(in crate::datafusion) async fn compile_parallel(
        &self,
        fragment: &QueryFragment,
        scans: &[Arc<ParallelTableProvider>],
        values: &[RuntimeValue],
    ) -> Result<CompiledParallelPlan, DataFusionPlanError> {
        let scans = ScanBindings::parallel(scans);
        let ctes = Arc::new(CteStore::default());
        let mut logical =
            DataFusionLogicalPlanCompiler::new(&scans, values, self.postgres)
                .staged(Arc::clone(&ctes));
        let precomputed = fragment.precomputed();
        let mut pre_stages = Vec::with_capacity(precomputed.len());
        for precomputed in precomputed {
            let pre_stage = match precomputed {
                Precomputed::Cte(cte, definition) => {
                    let frame = DataFrame::new(
                        self.session.state(),
                        logical.cte_write(cte, definition)?,
                    );
                    let plan = frame.create_physical_plan().await?;
                    logical.stage_cte(CteWriteExec::written_schema(&plan)?)?;
                    PreStage {
                        plan: CompiledPhysicalPlan::try_new(plan)?,
                        output: PreStageOutput::Cte(cte),
                    }
                }
                Precomputed::Scalar(scalar) => {
                    let frame = DataFrame::new(
                        self.session.state(),
                        logical.scalar_body(scalar)?,
                    );
                    let plan = frame.create_physical_plan().await?;
                    // The body is projected to its one value.
                    let data_type = plan.schema().field(0).data_type().clone();
                    let slot = ScalarSlot::new(scalar.id());
                    logical.stage_scalar(slot.clone(), data_type)?;
                    PreStage {
                        plan: CompiledPhysicalPlan::try_new(plan)?,
                        output: PreStageOutput::Scalar(slot),
                    }
                }
            };
            pre_stages.push(pre_stage);
        }
        let plan = self.compile_root(fragment, &logical, values).await?;
        Ok(CompiledParallelPlan {
            plan,
            pre_stages: pre_stages.into_boxed_slice(),
            ctes,
        })
    }

    async fn compile_root(
        &self,
        fragment: &QueryFragment,
        logical: &DataFusionLogicalPlanCompiler<'_>,
        values: &[RuntimeValue],
    ) -> Result<CompiledPhysicalPlan, DataFusionPlanError> {
        if let QueryNode::Limit(limit) = fragment.root() {
            let window = LimitWindow::bind(limit, values)?;
            if !window.supports_bounded_top_k() {
                let frame = DataFrame::new(
                    self.session.state(),
                    logical.compile(limit.input())?,
                );
                let input = frame.create_physical_plan().await?;
                let exact_limit = Arc::new(GlobalLimitExec::new(
                    input,
                    window.offset,
                    window.count,
                ));
                return Ok(CompiledPhysicalPlan::try_new(exact_limit)?);
            }
        }
        let frame =
            DataFrame::new(self.session.state(), logical.compile(fragment.root())?);
        let physical_plan = frame.create_physical_plan().await?;
        Ok(CompiledPhysicalPlan::try_new(physical_plan)?)
    }
}

/// A plan a parallel run finishes before the plans reading what it
/// computes.
#[derive(Clone)]
pub(in crate::datafusion) struct PreStage {
    pub(in crate::datafusion) plan: CompiledPhysicalPlan,
    pub(in crate::datafusion) output: PreStageOutput,
}

/// What a pre-stage computes for its readers.
#[derive(Clone)]
pub(in crate::datafusion) enum PreStageOutput {
    /// A CTE's rows, which its tasks write as runs to the run's CteStore.
    Cte(CteId),
    /// A scalar subquery's value: its one row, streamed to the leader.
    Scalar(ScalarSlot),
}

impl PreStageOutput {
    pub(in crate::datafusion) const fn is_cte(&self) -> bool {
        matches!(self, Self::Cte(_))
    }
}

/// A parallel plan with its pre-stages, which commit their CTE rows to
/// `ctes` and their scalar values to their slots before the plan runs.
pub(in crate::datafusion) struct CompiledParallelPlan {
    pub(in crate::datafusion) plan: CompiledPhysicalPlan,
    pub(in crate::datafusion) pre_stages: Box<[PreStage]>,
    pub(in crate::datafusion) ctes: Arc<CteStore>,
}
