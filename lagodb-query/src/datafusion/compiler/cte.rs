//! CTE nodes as DataFusion materialized CTEs, or as parallel pre-stages.
//!
//! Serially, each definition becomes a `MaterializedCte` whose body
//! DataFusion runs once and buffers for every scan of it; a definition wraps
//! the ones after it, whose bodies may read it, and the relation tree is the
//! innermost continuation. A reference is a `MaterializedCteScan` under
//! [`CteScanInstance`], renamed to the reference's outputs.
//!
//! A parallel plan stages them instead (`parallel::cte`): each definition is
//! a pre-stage of its own, [`CteWrite`] over its body, planned in definition
//! order before the plans reading it, and a reference reads the runs its
//! pre-stage committed through [`CteSegmentScan`] under the same
//! [`CteScanInstance`], with the schema DataFusion planned the pre-stage to
//! write.

use std::cell::RefCell;
use std::cmp::Ordering;
use std::fmt::{self, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion::common::{Column, DFSchema, DFSchemaRef, DataFusionError, Result};
use datafusion::logical_expr::{
    Expr, Extension, LogicalPlan, LogicalPlanBuilder, MaterializedCte,
    MaterializedCteId, MaterializedCtePlan, MaterializedCteScan,
    UserDefinedLogicalNodeCore,
};
use lagodb_core::query_contract::{CteId, RelationInstanceId};

use super::DataFusionPlanError;
use super::expression::DataFusionExpressionCompiler;
use super::logical::DataFusionLogicalPlanCompiler;
use crate::datafusion::parallel::{CteStore, CteWriteExec};
use crate::plan::{CteDefinition, CteNode, CteScanNode};

/// A definition compiled with the plan reading it, which its scans bind to.
pub(super) struct CompiledCte {
    id: MaterializedCteId,
    name: String,
    schema: DFSchemaRef,
}

/// The CTEs compiled so far, by CteId.
pub(super) enum CompiledCtes {
    /// Serially, each definition is a `MaterializedCte` compiled with the
    /// plan reading it.
    Materialized(RefCell<Vec<CompiledCte>>),
    /// In a parallel run, each definition is a pre-stage over the run's
    /// `store`, compiled and physically planned before the plans reading
    /// it ([`DataFusionLogicalPlanCompiler::cte_write`]); `schemas` are the
    /// rows each pre-stage writes.
    Staged {
        store: Arc<CteStore>,
        schemas: Vec<DFSchemaRef>,
    },
}

impl Default for CompiledCtes {
    fn default() -> Self {
        Self::Materialized(RefCell::default())
    }
}

impl CompiledCtes {
    /// Definitions compiled as pre-stages of a parallel run over `store`.
    pub(super) const fn staged(store: Arc<CteStore>) -> Self {
        Self::Staged {
            store,
            schemas: Vec::new(),
        }
    }
}

impl DataFusionLogicalPlanCompiler<'_> {
    /// The fragment's CTEs and the relation tree reading them. A parallel
    /// run's definitions are its pre-stages, already compiled.
    pub(super) fn cte(
        &self,
        cte: &CteNode,
    ) -> Result<LogicalPlanBuilder, DataFusionPlanError> {
        let CompiledCtes::Materialized(compiled) = &self.ctes else {
            return self.node(cte.input());
        };
        let mut bodies = Vec::with_capacity(cte.definitions().len());
        for (index, definition) in cte.definitions().iter().enumerate() {
            let body = self.cte_body(definition)?;
            let id = MaterializedCteId::next();
            let name = format!("cte{}", index + 1);
            compiled.borrow_mut().push(CompiledCte {
                id,
                name: name.clone(),
                schema: Arc::clone(body.schema()),
            });
            bodies.push((id, name, body));
        }
        let mut plan = self.node(cte.input())?.build()?;
        for (id, name, body) in bodies.into_iter().rev() {
            plan = LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(
                MaterializedCte::try_new(id, name, Arc::new(body), Arc::new(plan))?,
            ));
        }
        Ok(LogicalPlanBuilder::from(plan))
    }

    /// The pre-stage of the parallel run's definition `cte`: its body
    /// written to the run's files. It reads only the definitions staged
    /// before it.
    pub(super) fn cte_write(
        &self,
        cte: CteId,
        definition: &CteDefinition,
    ) -> Result<LogicalPlan, DataFusionPlanError> {
        let CompiledCtes::Staged { store, schemas } = &self.ctes else {
            return Err(DataFusionError::Internal(
                "a serial plan has no CTE pre-stage".to_owned(),
            )
            .into());
        };
        if schemas.len() != cte.index() {
            return Err(DataFusionError::Internal(format!(
                "CTE {} was staged out of definition order",
                cte.index()
            ))
            .into());
        }
        CteWrite::plan(cte, self.cte_body(definition)?, Arc::clone(store))
            .map_err(Into::into)
    }

    /// Record the rows the next staged definition's pre-stage writes, as
    /// DataFusion planned it ([`CteWriteExec::written_schema`]): its scans
    /// decode the runs with them.
    pub(super) fn stage_cte(
        &mut self,
        written: SchemaRef,
    ) -> Result<(), DataFusionPlanError> {
        let CompiledCtes::Staged { schemas, .. } = &mut self.ctes else {
            return Err(DataFusionError::Internal(
                "a serial plan has no CTE pre-stage".to_owned(),
            )
            .into());
        };
        schemas.push(Arc::new(DFSchema::try_from(written)?));
        Ok(())
    }

    /// A definition's body under its columns' names, which every scan of
    /// it reads.
    fn cte_body(
        &self,
        definition: &CteDefinition,
    ) -> Result<LogicalPlan, DataFusionPlanError> {
        let columns = definition
            .outputs()
            .iter()
            .enumerate()
            .map(|(position, output)| {
                Expr::Column(Column::new(
                    Some(DataFusionExpressionCompiler::output_relation()),
                    DataFusionExpressionCompiler::output_name(*output),
                ))
                .alias(Self::cte_column(position))
            })
            .collect::<Vec<_>>();
        Ok(self.node(definition.body())?.project(columns)?.build()?)
    }

    pub(super) fn cte_scan(
        &self,
        scan: &CteScanNode,
    ) -> Result<LogicalPlanBuilder, DataFusionPlanError> {
        let undefined = || {
            DataFusionError::Internal(format!(
                "CTE scan reads undefined CTE {}",
                scan.cte().index()
            ))
        };
        let reference = match &self.ctes {
            CompiledCtes::Materialized(compiled) => {
                let compiled = compiled.borrow();
                let compiled =
                    compiled.get(scan.cte().index()).ok_or_else(undefined)?;
                LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(
                    MaterializedCteScan::new(
                        compiled.id,
                        compiled.name.as_str(),
                        Arc::clone(&compiled.schema),
                    ),
                ))
            }
            CompiledCtes::Staged { store, schemas } => CteSegmentScan::plan(
                scan.cte(),
                Arc::clone(schemas.get(scan.cte().index()).ok_or_else(undefined)?),
                Arc::clone(store),
            ),
        };
        let columns = scan
            .outputs()
            .iter()
            .enumerate()
            .map(|(position, output)| {
                Expr::Column(Column::from_name(Self::cte_column(position)))
                    .alias_qualified(
                        Some(DataFusionExpressionCompiler::output_relation()),
                        DataFusionExpressionCompiler::output_name(*output),
                    )
            })
            .collect::<Vec<_>>();
        LogicalPlanBuilder::from(CteScanInstance::plan(scan.instance(), reference))
            .project(columns)
            .map_err(Into::into)
    }

    fn cte_column(position: usize) -> String {
        format!("__lagodb_cte_column_{position}")
    }
}

/// One reference to a materialized CTE: its scan, and the relation instance
/// the join planner keys PostgreSQL's estimate by. It plans to
/// `CteScanInstanceExec`, which passes the scan through.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(in crate::datafusion) struct CteScanInstance {
    instance: RelationInstanceId,
    scan: Arc<LogicalPlan>,
}

impl CteScanInstance {
    fn plan(instance: RelationInstanceId, scan: LogicalPlan) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(Self {
                instance,
                scan: Arc::new(scan),
            }),
        })
    }

    pub(in crate::datafusion) const fn instance(&self) -> RelationInstanceId {
        self.instance
    }
}

/// Plans are ordered only to satisfy `UserDefinedLogicalNodeCore`, as
/// DataFusion's own nodes are.
impl PartialOrd for CteScanInstance {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (self.instance, &self.scan).partial_cmp(&(other.instance, &other.scan))
    }
}

impl UserDefinedLogicalNodeCore for CteScanInstance {
    fn name(&self) -> &str {
        "CteScanInstance"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.scan]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.scan.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "CteScanInstance: instance={}",
            self.instance.index()
        )
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let scan = inputs.pop().filter(|_| inputs.is_empty()).ok_or_else(|| {
            DataFusionError::Internal("CteScanInstance takes one input".to_owned())
        })?;
        Ok(Self {
            instance: self.instance,
            scan: Arc::new(scan),
        })
    }
}

/// A parallel pre-stage over a CTE body: its rows written to the run's
/// shared files as [`CteWriteExec`] plans it, emitting each run's summary.
#[derive(Debug, Clone)]
pub(in crate::datafusion) struct CteWrite {
    cte: CteId,
    body: Arc<LogicalPlan>,
    store: Arc<CteStore>,
    schema: DFSchemaRef,
}

impl CteWrite {
    fn plan(
        cte: CteId,
        body: LogicalPlan,
        store: Arc<CteStore>,
    ) -> Result<LogicalPlan> {
        let schema = DFSchema::try_from(CteWriteExec::summary_schema())?;
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(Self {
                cte,
                body: Arc::new(body),
                store,
                schema: Arc::new(schema),
            }),
        }))
    }

    pub(in crate::datafusion) const fn cte(&self) -> CteId {
        self.cte
    }

    pub(in crate::datafusion) const fn store(&self) -> &Arc<CteStore> {
        &self.store
    }
}

/// The store is the statement's; a plan names a CTE by its id.
impl PartialEq for CteWrite {
    fn eq(&self, other: &Self) -> bool {
        self.cte == other.cte
            && self.body == other.body
            && Arc::ptr_eq(&self.store, &other.store)
    }
}

impl Eq for CteWrite {}

impl Hash for CteWrite {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.cte.index().hash(state);
        self.body.hash(state);
    }
}

/// Pre-stages of different statements are unordered, as they are unequal.
impl PartialOrd for CteWrite {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        if !Arc::ptr_eq(&self.store, &other.store) {
            return None;
        }
        (self.cte.index(), &self.body).partial_cmp(&(other.cte.index(), &other.body))
    }
}

impl UserDefinedLogicalNodeCore for CteWrite {
    fn name(&self) -> &str {
        "CteWrite"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.body]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(formatter, "CteWrite: cte={}", self.cte.index())
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let body = inputs.pop().filter(|_| inputs.is_empty()).ok_or_else(|| {
            DataFusionError::Internal("CteWrite takes one input".to_owned())
        })?;
        Ok(Self {
            body: Arc::new(body),
            ..self.clone()
        })
    }
}

/// A parallel read of the runs a CTE's pre-stage committed.
#[derive(Debug, Clone)]
pub(in crate::datafusion) struct CteSegmentScan {
    cte: CteId,
    schema: DFSchemaRef,
    store: Arc<CteStore>,
}

impl CteSegmentScan {
    fn plan(cte: CteId, schema: DFSchemaRef, store: Arc<CteStore>) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(Self { cte, schema, store }),
        })
    }

    pub(in crate::datafusion) const fn cte(&self) -> CteId {
        self.cte
    }

    pub(in crate::datafusion) const fn store(&self) -> &Arc<CteStore> {
        &self.store
    }
}

/// One CTE has one schema in a statement.
impl PartialEq for CteSegmentScan {
    fn eq(&self, other: &Self) -> bool {
        self.cte == other.cte && Arc::ptr_eq(&self.store, &other.store)
    }
}

impl Eq for CteSegmentScan {}

impl Hash for CteSegmentScan {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.cte.index().hash(state);
    }
}

/// Scans of different statements are unordered, as they are unequal.
impl PartialOrd for CteSegmentScan {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        if !Arc::ptr_eq(&self.store, &other.store) {
            return None;
        }
        self.cte.index().partial_cmp(&other.cte.index())
    }
}

impl UserDefinedLogicalNodeCore for CteSegmentScan {
    fn name(&self) -> &str {
        "CteSegmentScan"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        Vec::new()
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(formatter, "CteSegmentScan: cte={}", self.cte.index())
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if !inputs.is_empty() {
            return Err(DataFusionError::Internal(
                "CteSegmentScan takes no input".to_owned(),
            ));
        }
        Ok(self.clone())
    }
}
