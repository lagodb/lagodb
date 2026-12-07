//! Relational-plan lowering into a DataFusion physical plan.

use std::sync::Arc;

use datafusion::dataframe::DataFrame;
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::limit::GlobalLimitExec;
use lagodb_core::expr::RuntimeValue;
use lagodb_core::query_contract::CteId;

use crate::plan::{QueryFragment, QueryNode};

use super::DataFusionPlanError;
use super::logical::DataFusionLogicalPlanCompiler;
use super::runtime_value::LimitWindow;
use crate::datafusion::parallel::{CteStore, CteWriteExec, ParallelTableProvider};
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

    /// The parallel plan and, before it, one pre-stage per CTE definition in
    /// the order they must run (`parallel::cte`). Each pre-stage is planned
    /// before the plans reading it, whose scans decode its runs with the
    /// schema DataFusion planned it to write.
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
                .with_staged_ctes(Arc::clone(&ctes));
        let definitions = fragment.cte_definitions();
        let mut pre_stages = Vec::with_capacity(definitions.len());
        for (index, definition) in definitions.iter().enumerate() {
            let cte = CteId::from_index(index);
            let frame = DataFrame::new(
                self.session.state(),
                logical.cte_write(cte, definition)?,
            );
            let plan = frame.create_physical_plan().await?;
            logical.stage_cte(CteWriteExec::written_schema(&plan)?)?;
            pre_stages.push(CtePreStage {
                cte,
                plan: CompiledPhysicalPlan::try_new(plan)?,
            });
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

/// A CTE definition's pre-stage, writing its rows for its readers.
#[derive(Clone)]
pub(in crate::datafusion) struct CtePreStage {
    pub(in crate::datafusion) cte: CteId,
    pub(in crate::datafusion) plan: CompiledPhysicalPlan,
}

/// A parallel plan with the pre-stages of its CTEs, which commit their rows
/// to `ctes` before the plan runs.
pub(in crate::datafusion) struct CompiledParallelPlan {
    pub(in crate::datafusion) plan: CompiledPhysicalPlan,
    pub(in crate::datafusion) pre_stages: Box<[CtePreStage]>,
    pub(in crate::datafusion) ctes: Arc<CteStore>,
}
