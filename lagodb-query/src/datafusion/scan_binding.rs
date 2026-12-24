//! Query-local table-scan identity binding for DataFusion lowering.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Column, DataFusionError, Result, TableReference};
use datafusion::datasource::{empty::EmptyTable, provider_as_source};
use datafusion::logical_expr::expr_rewriter::unnormalize_col;
use datafusion::logical_expr::utils::{conjunction, split_conjunction_owned};
use datafusion::logical_expr::{
    Expr, LogicalPlanBuilder, TableProviderFilterPushDown, TableType, UNNAMED_TABLE,
};
use datafusion::physical_plan::ExecutionPlan;
use lagodb_core::query_contract::ScanId;
use pgrx::pg_sys;

use crate::plan::QueryFragment;

use super::parallel::ParallelTableProvider;
use super::table_scan::ExternalTableProvider;

/// Projected column positions indexed by `attno - 1`, the dense layout
/// PostgreSQL uses for attribute maps.
///
/// Query planning lowers only user attributes, so every attno is `>= 1`.
#[derive(Debug, Clone)]
pub(in crate::datafusion) struct AttnoPositions(Arc<[Option<usize>]>);

impl AttnoPositions {
    /// Map each attno to its position in `attnos`.
    pub(in crate::datafusion) fn from_attnos(
        attnos: impl IntoIterator<Item = pg_sys::AttrNumber>,
    ) -> Self {
        let mut positions = Vec::new();
        for (position, attno) in attnos.into_iter().enumerate() {
            let index = Self::index(attno);
            if positions.len() <= index {
                positions.resize(index + 1, None);
            }
            positions[index] = Some(position);
        }
        Self(positions.into())
    }

    /// Position of `attno`, or `None` when this scan does not project it.
    pub(in crate::datafusion) fn position(
        &self,
        attno: pg_sys::AttrNumber,
    ) -> Option<usize> {
        self.0.get(Self::index(attno)).copied().flatten()
    }

    const fn index(attno: pg_sys::AttrNumber) -> usize {
        (attno - 1) as usize
    }
}

enum ScanProvider {
    Serial(Arc<ExternalTableProvider>),
    Parallel(Arc<ParallelTableProvider>),
    Planning {
        schema: SchemaRef,
        positions: AttnoPositions,
    },
}

impl ScanProvider {
    fn table_provider(&self) -> Arc<dyn TableProvider> {
        match self {
            Self::Serial(provider) => provider.clone(),
            Self::Parallel(provider) => provider.clone(),
            Self::Planning { schema, .. } => {
                Arc::new(EmptyTable::new(Arc::clone(schema)))
            }
        }
    }

    fn column_name(&self, attno: pg_sys::AttrNumber) -> Option<&str> {
        match self {
            Self::Serial(provider) => provider.column_name(attno),
            Self::Parallel(provider) => provider.column_name(attno),
            Self::Planning { schema, positions } => {
                Some(schema.field(positions.position(attno)?).name())
            }
        }
    }

    /// Admission binds no provider, so every conjunct stays above the scan.
    fn filter_support(&self, filter: &Expr) -> Result<TableProviderFilterPushDown> {
        match self {
            Self::Serial(provider) => provider.filter_support(filter),
            Self::Parallel(provider) => provider.filter_support(filter),
            Self::Planning { .. } => Ok(TableProviderFilterPushDown::Unsupported),
        }
    }
}

/// A bound provider reading the scan restriction conjuncts it supports.
///
/// The conjuncts stay outside the logical plan, so the provider plans exactly
/// the expressions whose support it reported. DataFusion would simplify
/// `TableScan.filters`, rewriting `starts_with` into a LIKE that no provider
/// predicate represents. They are held unqualified and a filter
/// `push_down_filter` offers is compared unqualified, since it arrives under
/// the scan's own table name; the provider maps columns by name.
#[derive(Debug)]
struct RestrictedProvider {
    provider: Arc<dyn TableProvider>,
    /// Each conjunct with the support the provider reported for it.
    filters: Box<[(Expr, TableProviderFilterPushDown)]>,
}

impl RestrictedProvider {
    fn held(&self, filter: &Expr) -> Option<&TableProviderFilterPushDown> {
        let filter = unnormalize_col(filter.clone());
        self.filters
            .iter()
            .find(|(held, _)| *held == filter)
            .map(|(_, support)| support)
    }
}

#[async_trait]
impl TableProvider for RestrictedProvider {
    fn schema(&self) -> SchemaRef {
        self.provider.schema()
    }

    fn table_type(&self) -> TableType {
        self.provider.table_type()
    }

    /// A held conjunct keeps the support it was given, and the scan reads
    /// it once, as `push_down_filter` merges a repeated TableScan filter. It
    /// returns as the Inexact residual left above, or as a filter DataFusion
    /// derives across join keys. The provider supports any other filter,
    /// derived or rewritten by DataFusion, at most inexactly.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        filters
            .iter()
            .map(|&filter| {
                if let Some(support) = self.held(filter) {
                    return Ok(support.clone());
                }
                self.provider
                    .supports_filters_pushdown(&[filter])?
                    .pop()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "table provider reported no filter support".to_owned(),
                        )
                    })
            })
            .collect()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let filters = self
            .filters
            .iter()
            .map(|(filter, _)| filter)
            .chain(filters.iter().filter(|filter| self.held(filter).is_none()))
            .cloned()
            .collect::<Vec<_>>();
        self.provider.scan(state, projection, &filters, limit).await
    }
}

/// One semantic `ScanId` bound to a stable DataFusion relation qualifier.
pub(super) struct ScanBinding {
    provider: ScanProvider,
    qualifier: TableReference,
}

impl ScanBinding {
    fn new(scan: ScanId, provider: ScanProvider) -> Self {
        Self {
            provider,
            qualifier: TableReference::bare(format!(
                "__lagodb_scan_{}",
                scan.index()
            )),
        }
    }

    /// The scan reading `filter`, its PostgreSQL restriction.
    ///
    /// The restriction reaches the provider here, whatever DataFusion rules
    /// run: `push_down_filter` is off for HAVING and volatile expressions
    /// (`QuerySessionRules::apply`). The provider reads each
    /// conjunct it supports for pruning; one it evaluates inexactly or not at
    /// all stays in the Filter above. A filter DataFusion derives later, such
    /// as one inferred across join keys, still reaches the provider through
    /// `push_down_filter`, as an Inexact filter DataFusion keeps evaluating
    /// unless the scan absorbs it at physical filter pushdown.
    pub(super) fn plan(&self, filter: Option<Expr>) -> Result<LogicalPlanBuilder> {
        let mut scan_filters = Vec::new();
        let mut residual = Vec::new();
        for conjunct in filter.map(split_conjunction_owned).unwrap_or_default() {
            match self.provider.filter_support(&conjunct)? {
                support @ TableProviderFilterPushDown::Exact => {
                    scan_filters.push((unnormalize_col(conjunct), support));
                }
                support @ TableProviderFilterPushDown::Inexact => {
                    scan_filters.push((unnormalize_col(conjunct.clone()), support));
                    residual.push(conjunct);
                }
                TableProviderFilterPushDown::Unsupported => residual.push(conjunct),
            }
        }
        let mut provider = self.provider.table_provider();
        if !scan_filters.is_empty() {
            provider = Arc::new(RestrictedProvider {
                provider,
                filters: scan_filters.into_boxed_slice(),
            });
        }
        // Preserve SessionContext::read_table(...).alias(...) plan shape.
        let scan = LogicalPlanBuilder::scan(
            UNNAMED_TABLE,
            provider_as_source(provider),
            None,
        )?
        .alias(self.qualifier.clone())?;
        match conjunction(residual) {
            Some(predicate) => scan.filter(predicate),
            None => Ok(scan),
        }
    }

    pub(super) fn column(&self, attno: pg_sys::AttrNumber) -> Option<Column> {
        self.provider
            .column_name(attno)
            .map(|name| Column::new(Some(self.qualifier.clone()), name))
    }
}

/// Dense query-local binding table indexed by `ScanId`.
pub(super) struct ScanBindings {
    entries: Box<[ScanBinding]>,
}

impl ScanBindings {
    pub(super) fn new(providers: &[Arc<ExternalTableProvider>]) -> Self {
        let entries = providers
            .iter()
            .enumerate()
            .map(|(index, provider)| {
                ScanBinding::new(
                    ScanId::from_index(index),
                    ScanProvider::Serial(Arc::clone(provider)),
                )
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self { entries }
    }

    pub(super) fn parallel(providers: &[Arc<ParallelTableProvider>]) -> Self {
        let entries = providers
            .iter()
            .enumerate()
            .map(|(index, provider)| {
                ScanBinding::new(
                    ScanId::from_index(index),
                    ScanProvider::Parallel(Arc::clone(provider)),
                )
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self { entries }
    }

    /// Schema-only sources for the same logical lowering used by execution.
    /// No provider scan is bound or opened during admission.
    pub(super) fn for_planning<'schema>(
        fragment: &QueryFragment,
        schemas: impl ExactSizeIterator<Item = &'schema SchemaRef>,
    ) -> Self {
        let entries = schemas
            .enumerate()
            .map(|(index, schema)| {
                let scan_id = ScanId::from_index(index);
                let scan = fragment
                    .scan(scan_id)
                    .expect("validated query references every planned scan");
                ScanBinding::new(
                    scan_id,
                    ScanProvider::Planning {
                        schema: Arc::clone(schema),
                        positions: AttnoPositions::from_attnos(
                            scan.columns().iter().map(|column| column.attno),
                        ),
                    },
                )
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self { entries }
    }

    pub(super) fn get(&self, scan: ScanId) -> Option<&ScanBinding> {
        self.entries.get(scan.index())
    }
}
