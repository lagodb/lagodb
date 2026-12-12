//! Parallel catalog provider using the shared predicate-lowering contract.

use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use lagodb_core::query_contract::ScanId;
use pgrx::pg_sys;

use super::catalog::ParallelSourceCatalog;
use super::scan_exec::ParallelTableScanExec;
use crate::datafusion::scan_binding::AttnoPositions;
use crate::datafusion::scan_callbacks::{
    BoundTableScanHandle, WorkerTableScanCallbacks,
};
use crate::datafusion::table_scan::static_filters::{
    StaticFilterSet, StaticFilterSummary,
};

/// Inputs bound once on the owning PostgreSQL backend thread.
pub(in crate::datafusion) struct ParallelTableScanBinding {
    pub scan: ScanId,
    pub schema: SchemaRef,
    pub projected_attnos: Box<[pg_sys::AttrNumber]>,
    pub bound: Arc<BoundTableScanHandle>,
    pub worker: WorkerTableScanCallbacks,
}

/// The callback context is backend-local even though DataFusion's catalog
/// requires `Send + Sync`. Only the owning current-thread runtime calls it.
struct BackendParallelScan {
    bound: Arc<BoundTableScanHandle>,
    worker: WorkerTableScanCallbacks,
}

// SAFETY: as with BoundTableScanHandle, the backend-thread owner keeps the
// registration and bound handle alive, and polls/drops its DataFusion plans
// exclusively on a current-thread runtime before releasing the binding.
unsafe impl Send for BackendParallelScan {}
// SAFETY: catalog sharing does not authorize concurrent callback execution;
// every preparation callback runs on the same owning backend thread. The
// provider-owned WorkerSource, not this callback context, crosses worker tasks.
unsafe impl Sync for BackendParallelScan {}

pub(in crate::datafusion) struct ParallelTableProvider {
    scan: ScanId,
    schema: SchemaRef,
    positions_by_attno: AttnoPositions,
    maximum_batch_rows: u64,
    backend: BackendParallelScan,
    sources: Arc<ParallelSourceCatalog>,
}

impl ParallelTableProvider {
    pub(in crate::datafusion) fn new(
        binding: ParallelTableScanBinding,
        maximum_batch_rows: u64,
        sources: Arc<ParallelSourceCatalog>,
    ) -> Result<Self> {
        let ParallelTableScanBinding {
            scan,
            schema,
            projected_attnos,
            bound,
            worker,
        } = binding;
        if schema.fields().len() != projected_attnos.len() {
            return Err(DataFusionError::Internal(format!(
                "parallel table scan {} returned {} Arrow fields for {} projected attributes",
                scan.index(),
                schema.fields().len(),
                projected_attnos.len(),
            )));
        }
        Ok(Self {
            scan,
            schema,
            positions_by_attno: AttnoPositions::from_attnos(projected_attnos),
            maximum_batch_rows,
            backend: BackendParallelScan { bound, worker },
            sources,
        })
    }

    pub(in crate::datafusion) fn column_name(
        &self,
        attno: pg_sys::AttrNumber,
    ) -> Option<&str> {
        self.positions_by_attno
            .position(attno)
            .map(|position| self.schema.field(position).name().as_str())
    }

    /// How the bound provider evaluates the scan restriction conjunct
    /// `filter`.
    pub(in crate::datafusion) fn filter_support(
        &self,
        filter: &Expr,
    ) -> Result<TableProviderFilterPushDown> {
        StaticFilterSet::support(filter, self.schema.as_ref(), &self.backend.bound)
    }
}

impl fmt::Debug for ParallelTableProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ParallelTableProvider")
            .field("scan", &self.scan)
            .field("schema", &self.schema)
            .field("maximum_batch_rows", &self.maximum_batch_rows)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl TableProvider for ParallelTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        filters
            .iter()
            .map(|filter| {
                StaticFilterSet::offered_support(
                    filter,
                    self.schema.as_ref(),
                    &self.backend.bound,
                )
            })
            .collect()
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if projection.is_some_and(|projection| {
            projection
                .iter()
                .any(|position| *position >= self.schema.fields().len())
        }) {
            return Err(DataFusionError::Plan(
                "parallel table scan projection is out of bounds".to_owned(),
            ));
        }
        let projection = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let filters = StaticFilterSet::plan(
            filters,
            self.schema.as_ref(),
            &projection,
            &self.backend.bound,
        )?;
        let schema =
            Arc::new(self.schema.project(&projection).map_err(|error| {
                DataFusionError::ArrowError(Box::new(error), None)
            })?);
        let predicate_handles = filters.handles();
        let (planned, _) = self
            .backend
            .bound
            .plan_tasks(&projection, &predicate_handles, None, false)
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let prepared = self.backend.worker.prepare(&self.backend.bound, &planned);
        let cleanup = planned.close();
        let prepared = match (prepared, cleanup) {
            (Err(primary), Err(cleanup)) => {
                return Err(DataFusionError::External(Box::new(
                    primary.with_context_detail(
                        "Parallel source preparation failed.",
                        Some(format!("Planned scan release also failed: {cleanup}.")),
                    ),
                )));
            }
            (Err(error), Ok(())) | (Ok(_), Err(error)) => {
                return Err(DataFusionError::External(Box::new(error)));
            }
            (Ok(prepared), Ok(())) => prepared,
        };
        let Some(prepared) = prepared else {
            self.sources.mark_unsupported()?;
            return Ok(Arc::new(
                ParallelTableScanExec::unsupported(
                    self.scan,
                    schema,
                    self.maximum_batch_rows,
                )
                .with_static_filters(StaticFilterSummary::explained(
                    filters.summary().explain().clone(),
                )),
            ));
        };
        let work_count = prepared.work_count();
        self.sources.install(self.scan, prepared)?;
        Ok(Arc::new(
            ParallelTableScanExec::leader(
                self.scan,
                schema,
                self.maximum_batch_rows,
                work_count,
            )
            .with_static_filters(filters.into_summary()),
        ))
    }
}
