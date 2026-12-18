//! Engine-owned dynamic row filters bound to one Parquet file's physical
//! roots, for early `RowFilter` and pre-conversion batch evaluation.

use std::sync::Arc;

use arrow_array::{BooleanArray, RecordBatch};
use arrow_schema::{ArrowError, Schema, SchemaRef};
use arrow_select::filter::{FilterBuilder, filter as filter_array};
use lagodb_arrow::scan::{ScanRowFilter, SelectionDensityObserver};
use lagodb_core::diag::PgReportError;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowPredicate, ArrowPredicateFn};
use parquet::schema::types::SchemaDescriptor;

use crate::error::ConnectorError;
use crate::format::FormatKind;

use super::super::columnar::ColumnConversion;

/// Crate-private backend-thread wrapper around [`ScanRowFilter`].
///
/// `ScanRowFilter` intentionally remains `!Send + !Sync` and exposes `unsafe fn
/// evaluate`. This adapter confines the PostgreSQL backend-thread and
/// stream-lifetime proof to the connector's synchronous Parquet reader boundary
/// (matching [`ParquetObjectReader`](super::super::reader::ParquetObjectReader)).
pub(super) struct BackendLocalRowFilter(ScanRowFilter);

// SAFETY: The connector constructs, polls, and drops this wrapper strictly
// synchronously on the single owning PostgreSQL backend thread inside one
// offload `Stream`, which is released before the query engine drops the
// backing `BatchPredicateSlot`. `ArrowPredicateFn` requires `Send` only
// because parquet-rs's trait bound requires `Send`.
unsafe impl Send for BackendLocalRowFilter {}
unsafe impl Sync for BackendLocalRowFilter {}

impl BackendLocalRowFilter {
    pub(super) fn new(filter: ScanRowFilter) -> Self {
        Self(filter)
    }

    fn columns(&self) -> &[usize] {
        self.0.columns()
    }

    fn expected_schema(&self) -> &SchemaRef {
        self.0.expected_schema()
    }

    fn keep_post_filter(&self) -> bool {
        self.0.keep_post_filter()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray, PgReportError> {
        // SAFETY: Invoked synchronously on the owning PostgreSQL backend
        // thread while the enclosing Arrow C Stream (and therefore the
        // engine's `BatchPredicateSlot`) is live.
        unsafe { self.0.evaluate(batch) }
    }
}

/// An external [`ScanRowFilter`] bound to one Parquet file's physical roots,
/// carrying each key column's [`ColumnConversion`] (zero-copy `Identity` when
/// physical and canonical types match) so dynamic filters participate in early
/// Parquet `RowFilter` late materialization without post-conversion fallback.
#[derive(Clone)]
pub(super) struct PhysicalExternalFilter {
    filter: Arc<BackendLocalRowFilter>,
    /// File root indices in `filter.expected_schema()` order.
    roots_in_expected_order: Box<[usize]>,
    /// Sorted unique file roots for `ProjectionMask::roots`.
    sorted_roots: Box<[usize]>,
    /// For each column in `filter.expected_schema()`, its index in `sorted_roots`.
    remap_from_sorted: Box<[usize]>,
    /// Per-key-column conversion from the file's physical Arrow type to
    /// `filter.expected_schema()`, reusing `ParquetColumnarBinding`'s
    /// canonical [`ColumnConversion`].
    conversions: Box<[ColumnConversion]>,
}

impl PhysicalExternalFilter {
    pub(super) fn bind(
        filter: &Arc<BackendLocalRowFilter>,
        output_schema: &Schema,
        file_schema: &Schema,
    ) -> Result<Option<Self>, ConnectorError> {
        let expected = filter.expected_schema();
        let columns = filter.columns();
        if columns.is_empty() || columns.len() != expected.fields().len() {
            return Ok(None);
        }
        let mut roots_in_expected_order = Vec::with_capacity(columns.len());
        let mut conversions = Vec::with_capacity(columns.len());
        for (&out_pos, expected_field) in columns.iter().zip(expected.fields().iter())
        {
            let Some(out_field) = output_schema.fields().get(out_pos) else {
                return Err(ConnectorError::invalid_object_schema(
                    FormatKind::Parquet,
                    "row filter column position exceeds output schema",
                ));
            };
            let Ok(root_idx) = file_schema.index_of(out_field.name()) else {
                return Ok(None);
            };
            let Some(conversion) = ColumnConversion::bind(
                file_schema.field(root_idx).data_type(),
                expected_field.data_type(),
            ) else {
                return Ok(None);
            };
            roots_in_expected_order.push(root_idx);
            conversions.push(conversion);
        }
        let mut sorted_roots = roots_in_expected_order.clone();
        sorted_roots.sort_unstable();
        sorted_roots.dedup();
        let remap_from_sorted = roots_in_expected_order
            .iter()
            .map(|root| {
                sorted_roots
                    .binary_search(root)
                    .expect("root retained in sorted set")
            })
            .collect();
        Ok(Some(Self {
            filter: Arc::clone(filter),
            roots_in_expected_order: roots_in_expected_order.into_boxed_slice(),
            sorted_roots: sorted_roots.into_boxed_slice(),
            remap_from_sorted,
            conversions: conversions.into_boxed_slice(),
        }))
    }

    /// Sorted unique file roots holding this filter's key columns.
    pub(super) fn sorted_roots(&self) -> &[usize] {
        &self.sorted_roots
    }

    pub(super) fn keep_post_filter(&self) -> bool {
        self.filter.keep_post_filter()
    }

    pub(super) fn to_arrow_predicate(
        &self,
        parquet_schema: &SchemaDescriptor,
        observer: Option<Arc<SelectionDensityObserver>>,
    ) -> Box<dyn ArrowPredicate> {
        let projection =
            ProjectionMask::roots(parquet_schema, self.sorted_roots.iter().copied());
        let filter = Arc::clone(&self.filter);
        let remap = self.remap_from_sorted.clone();
        let conversions = self.conversions.clone();
        Box::new(ArrowPredicateFn::new(projection, move |batch| {
            let mut cols = Vec::with_capacity(remap.len());
            for (&idx, conversion) in remap.iter().zip(conversions.iter()) {
                cols.push(conversion.convert(Arc::clone(batch.column(idx)))?);
            }
            let key_batch =
                RecordBatch::try_new(Arc::clone(filter.expected_schema()), cols)?;
            let mask = filter
                .evaluate(&key_batch)
                .map_err(|error| ArrowError::ExternalError(Box::new(error)))?;
            if let Some(obs) = &observer {
                obs.observe_mask(&mask);
            }
            Ok(mask)
        }))
    }
}

/// One [`PhysicalExternalFilter`] with its column positions resolved once
/// against an active run's decoded `batch_roots`.
pub(super) struct BoundPreExternalFilter {
    filter: PhysicalExternalFilter,
    /// Column indices into the run's raw decoded `RecordBatch`, in
    /// `filter.expected_schema()` order.
    batch_indices: Box<[usize]>,
}

impl BoundPreExternalFilter {
    pub(super) fn bind(
        filter: PhysicalExternalFilter,
        batch_roots: &[usize],
    ) -> Result<Self, ConnectorError> {
        let batch_indices = filter
            .roots_in_expected_order
            .iter()
            .map(|root| {
                batch_roots.binary_search(root).map_err(|_| {
                    ConnectorError::invalid_filter_plan(FormatKind::Parquet)
                })
            })
            .collect::<Result<Vec<_>, _>>()?
            .into_boxed_slice();
        Ok(Self {
            filter,
            batch_indices,
        })
    }

    pub(super) fn evaluate_batch(
        &self,
        batch: &RecordBatch,
        active_mask: Option<&BooleanArray>,
    ) -> Result<BooleanArray, ConnectorError> {
        let num_keys = self.batch_indices.len();
        let compiled_filter = active_mask
            .filter(|_| num_keys > 1)
            .map(|mask| FilterBuilder::new(mask).optimize().build());
        let mut cols = Vec::with_capacity(num_keys);
        for (&idx, conversion) in self
            .batch_indices
            .iter()
            .zip(self.filter.conversions.iter())
        {
            let source_col = batch.column(idx);
            let narrowed_col = match (&compiled_filter, active_mask) {
                (Some(predicate), _) => predicate.filter(source_col.as_ref())?,
                (None, Some(mask)) => filter_array(source_col.as_ref(), mask)?,
                (None, None) => Arc::clone(source_col),
            };
            cols.push(conversion.convert(narrowed_col)?);
        }
        let key_batch = RecordBatch::try_new(
            Arc::clone(self.filter.filter.expected_schema()),
            cols,
        )?;
        Ok(self.filter.filter.evaluate(&key_batch)?)
    }
}
