//! Per-file filter placement, compact Decimal widening hints, and row-group
//! run execution over synchronous [`ParquetPushReader`].

mod external_filter;
mod selection_mask;

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use lagodb_arrow::scan::{
    RowFilterPlacement, ScanRowFilter, SelectionDensityObserver,
};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowPredicate, ArrowReaderMetadata, ArrowReaderOptions, RowFilter,
};
use parquet::arrow::push_decoder::ParquetPushDecoderBuilder;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::SchemaDescriptor;

use crate::error::ConnectorError;

use self::external_filter::{
    BackendLocalRowFilter, BoundPreExternalFilter, PhysicalExternalFilter,
};
use self::selection_mask::SelectionMask;
use super::filter::{BatchRowFilter, ParquetBoundPredicate, ParquetFilePredicate};
use super::reader::{ParquetObjectReader, ParquetPushReader};

/// Filter execution policy supplied to [`ParquetBatchSource`](super::ParquetBatchSource).
///
/// COPY, ANALYZE, and FDW scans use [`Default`] (`row_filter_enabled = true`,
/// no compact Decimal widening, no external row filters). Query offload uses
/// [`Self::offload`] (`row_filter_enabled = false`, `compact_decimal_enabled =
/// true`, strings decoded as views, plus engine-owned dynamic row filters).
pub(crate) struct ParquetScanFilterOptions {
    row_filter_enabled: bool,
    compact_decimal_enabled: bool,
    string_views_enabled: bool,
    output_schema: Option<SchemaRef>,
    external_row_filters: Box<[Arc<BackendLocalRowFilter>]>,
}

impl Default for ParquetScanFilterOptions {
    fn default() -> Self {
        Self {
            row_filter_enabled: true,
            compact_decimal_enabled: false,
            string_views_enabled: false,
            output_schema: None,
            external_row_filters: Box::new([]),
        }
    }
}

impl ParquetScanFilterOptions {
    pub(crate) fn offload(
        output_schema: SchemaRef,
        external_row_filters: Vec<ScanRowFilter>,
    ) -> Self {
        Self {
            row_filter_enabled: false,
            compact_decimal_enabled: true,
            string_views_enabled: true,
            output_schema: Some(output_schema),
            external_row_filters: external_row_filters
                .into_iter()
                .map(|filter| Arc::new(BackendLocalRowFilter::new(filter)))
                .collect(),
        }
    }

    #[inline]
    pub(crate) const fn row_filter_enabled(&self) -> bool {
        self.row_filter_enabled
    }

    /// Whether top-level strings are decoded as `Utf8View`.
    pub(crate) const fn string_views_enabled(&self) -> bool {
        self.string_views_enabled
    }

    #[inline]
    pub(crate) fn has_external_row_filters(&self) -> bool {
        !self.external_row_filters.is_empty()
    }
}

/// Maximum number of single-row-group probe splits peeled from multi-RG runs
/// per file (initial RG0 probe + at most one recovery split when an earlier
/// filter starves a later filter on RG0).
const MAX_PROBE_SPLITS: usize = 2;

struct RowGroupRun {
    row_groups: Vec<usize>,
    partial_indices: Vec<usize>,
}

/// File-level compact `Decimal32`/`Decimal64` decoding hints. Every root a
/// filter may evaluate before logical type restoration is excluded, so one
/// plan serves every run of the file.
struct CompactDecimalPlan {
    metadata: ArrowReaderMetadata,
    /// `(binding position, logical Decimal128 type)` pairs widened after
    /// pre-conversion filtering.
    widening: Arc<[(usize, DataType)]>,
}

struct ActiveFileRun {
    reader: ParquetPushReader,
    pre_static: Option<BatchRowFilter>,
    pre_external: Vec<BoundPreExternalFilter>,
    /// Output batch column indices (into `batch_roots`) for `binding_roots`,
    /// `None` when `batch_roots == binding_roots` with no widening needed.
    output_indices: Option<Box<[usize]>>,
    /// Compact `Decimal32`/`Decimal64` columns (indexed in `output` order,
    /// i.e. `binding_roots` order) to widen back to `Decimal128` after
    /// pre-conversion filtering.
    compact_widening: Option<Arc<[(usize, DataType)]>>,
    /// Target logical Arrow schema of `binding_roots` when projection or
    /// Decimal widening rebuilds the raw batch before `binding.bind_batch`.
    binding_roots_schema: Option<SchemaRef>,
    /// Per-filter `(physical_external_idx, observer)` pairs active during probe runs.
    probe_observers: Vec<(usize, Arc<SelectionDensityObserver>)>,
}

/// Stateful per-file row-group run executor shared across FDW, COPY, ANALYZE,
/// and query offload.
pub(crate) struct ParquetFileRunner {
    object: ParquetObjectReader,
    logical_metadata: ArrowReaderMetadata,
    compact: Option<CompactDecimalPlan>,
    predicate: Option<ParquetFilePredicate>,
    binding_roots: Box<[usize]>,
    physical_external: Box<[PhysicalExternalFilter]>,
    has_non_external_payload: bool,
    row_filter_enabled: bool,
    batch_size: usize,
    runs: VecDeque<RowGroupRun>,
    probe_splits: usize,
    active: Option<ActiveFileRun>,
    external_placements: Vec<Option<RowFilterPlacement>>,
}

impl ParquetFileRunner {
    /// Build a runner for one Parquet split. Returns `Ok(None)` when no row
    /// group in the split can match.
    pub(crate) fn try_new(
        object: ParquetObjectReader,
        logical_metadata: ArrowReaderMetadata,
        filters: &[ParquetBoundPredicate],
        binding_roots: &[usize],
        range: Option<Range<u64>>,
        options: &ParquetScanFilterOptions,
        batch_size: usize,
    ) -> Result<Option<Self>, ConnectorError> {
        let metadata = logical_metadata.metadata();
        let candidates: Vec<usize> = match range {
            Some(range) => Self::owned_row_groups(metadata, range),
            None => (0..metadata.num_row_groups()).collect(),
        };

        let mut physical_external = Vec::new();
        if let Some(output_schema) = &options.output_schema {
            for ext in &options.external_row_filters {
                if let Some(bound) = PhysicalExternalFilter::bind(
                    ext,
                    output_schema.as_ref(),
                    logical_metadata.schema().as_ref(),
                )? {
                    physical_external.push(bound);
                }
            }
        }

        let (predicate, surviving) = if !filters.is_empty() {
            let predicate = ParquetFilePredicate::try_new(
                filters,
                logical_metadata.parquet_schema(),
                logical_metadata.schema().as_ref(),
            )?;
            let surviving = predicate.evaluate_row_groups(metadata, &candidates);
            (Some(predicate), surviving)
        } else {
            let surviving = candidates
                .into_iter()
                .filter(|&rg| metadata.row_group(rg).num_rows() > 0)
                .map(|rg| (rg, Vec::new()))
                .collect();
            (None, surviving)
        };

        if surviving.is_empty() {
            return Ok(None);
        }

        let runs = Self::group_runs(surviving);
        let compact = if options.compact_decimal_enabled {
            // Conjuncts still `Partial` in some run: the only static
            // conjuncts any run of this file evaluates row by row.
            let mut partial_conjuncts: Vec<usize> = runs
                .iter()
                .flat_map(|run| run.partial_indices.iter().copied())
                .collect();
            partial_conjuncts.sort_unstable();
            partial_conjuncts.dedup();
            let may_pre_filter = !physical_external.is_empty()
                || (!options.row_filter_enabled && !partial_conjuncts.is_empty());
            if may_pre_filter {
                Self::compact_decimal_plan(
                    &logical_metadata,
                    predicate.as_ref(),
                    &partial_conjuncts,
                    &physical_external,
                    binding_roots,
                )?
            } else {
                None
            }
        } else {
            None
        };

        let has_non_external_payload = !physical_external.is_empty()
            && Self::has_non_external_payload(binding_roots, &physical_external);
        let external_placements = vec![None; physical_external.len()];
        Ok(Some(Self {
            object,
            logical_metadata,
            compact,
            predicate,
            binding_roots: binding_roots.into(),
            physical_external: physical_external.into_boxed_slice(),
            has_non_external_payload,
            row_filter_enabled: options.row_filter_enabled,
            batch_size,
            runs,
            probe_splits: 0,
            active: None,
            external_placements,
        }))
    }

    /// Yield the next filtered raw batch projected to `binding_roots` and
    /// widened back to logical Arrow types.
    pub(crate) fn next_batch(
        &mut self,
    ) -> Result<Option<RecordBatch>, ConnectorError> {
        loop {
            if let Some(active) = self.active.as_mut() {
                if let Some(raw) = active.reader.next_batch()? {
                    if raw.num_rows() == 0 {
                        continue;
                    }
                    let Some(filtered) = active.process_batch(raw)? else {
                        continue;
                    };
                    return Ok(Some(filtered));
                }
                for (idx, observer) in &active.probe_observers {
                    if let Some(placement) = observer.finish_probe() {
                        self.external_placements[*idx] = Some(placement);
                    }
                }
                self.active = None;
            }
            if !self.open_next_run()? {
                return Ok(None);
            }
        }
    }

    fn open_next_run(&mut self) -> Result<bool, ConnectorError> {
        let Some(mut run) = self.runs.pop_front() else {
            return Ok(false);
        };
        let has_undecided_external =
            self.external_placements.iter().any(Option::is_none);
        if has_undecided_external
            && self.has_non_external_payload
            && self.probe_splits < MAX_PROBE_SPLITS
            && run.row_groups.len() > 1
        {
            let first_rg = run.row_groups.remove(0);
            let probe_run = RowGroupRun {
                row_groups: vec![first_rg],
                partial_indices: run.partial_indices.clone(),
            };
            self.runs.push_front(run);
            run = probe_run;
            self.probe_splits += 1;
        }

        let has_future_runs = !self.runs.is_empty();
        let parquet_schema = self.logical_metadata.parquet_schema();
        let logical_schema = self.logical_metadata.schema();

        let mut static_pre_indices: &[usize] = &[];
        let mut static_pre_roots = Vec::new();
        let mut static_early_predicate = None;
        if let Some(predicate) = &self.predicate
            && !run.partial_indices.is_empty()
        {
            if self.row_filter_enabled {
                static_early_predicate = predicate.compile_arrow_predicate(
                    &run.partial_indices,
                    parquet_schema,
                    logical_schema.as_ref(),
                )?;
            } else {
                static_pre_indices = &run.partial_indices;
                predicate.collect_conjunct_roots(
                    static_pre_indices,
                    logical_schema.as_ref(),
                    &mut static_pre_roots,
                )?;
            }
        }

        let has_compact_candidates = self.compact.is_some();
        let mut early_predicates: Vec<Box<dyn ArrowPredicate>> = Vec::new();
        let mut probe_observers = Vec::new();
        let mut pre_external = Vec::new();
        let mut pre_external_roots = Vec::new();

        for (idx, ext) in self.physical_external.iter().enumerate() {
            match self.external_placements[idx] {
                None | Some(RowFilterPlacement::KeepEarly)
                    if self.has_non_external_payload =>
                {
                    // Skip probe instrumentation on the final run (including
                    // single-RG files) where no subsequent run can act on it.
                    let observer = if has_future_runs
                        && self.external_placements[idx].is_none()
                    {
                        let observer = Arc::new(SelectionDensityObserver::new());
                        observer.begin_probe();
                        probe_observers.push((idx, Arc::clone(&observer)));
                        Some(observer)
                    } else {
                        None
                    };
                    early_predicates
                        .push(ext.to_arrow_predicate(parquet_schema, observer));
                }
                None
                | Some(RowFilterPlacement::KeepEarly)
                | Some(RowFilterPlacement::PostDecode) => {
                    if ext.keep_post_filter() || has_compact_candidates {
                        pre_external_roots.extend_from_slice(ext.sorted_roots());
                        pre_external.push(ext.clone());
                    }
                }
                Some(RowFilterPlacement::Bypass) => {}
            }
        }
        if let Some(arrow_pred) = static_early_predicate {
            early_predicates.push(arrow_pred);
        }

        let mut batch_roots: Vec<usize> = self.binding_roots.to_vec();
        batch_roots.extend_from_slice(&static_pre_roots);
        batch_roots.extend_from_slice(&pre_external_roots);
        batch_roots.sort_unstable();
        batch_roots.dedup();

        let bound_pre_external = pre_external
            .into_iter()
            .map(|ext| BoundPreExternalFilter::bind(ext, &batch_roots))
            .collect::<Result<Vec<_>, _>>()?;

        let pre_static = match (&self.predicate, static_pre_indices.is_empty()) {
            (Some(predicate), false) => predicate.compile_batch_filter(
                static_pre_indices,
                &batch_roots,
                logical_schema.as_ref(),
            )?,
            _ => None,
        };
        let has_pre_filter = pre_static.is_some() || !bound_pre_external.is_empty();

        // Compact decoding pays off only when a pre-conversion filter can
        // discard rows before they are widened.
        let (run_metadata, compact_widening) = match &self.compact {
            Some(plan) if has_pre_filter => {
                (plan.metadata.clone(), Some(Arc::clone(&plan.widening)))
            }
            _ => (self.logical_metadata.clone(), None),
        };

        let needs_projection = batch_roots.len() != self.binding_roots.len();
        let output_indices = if needs_projection {
            Some(
                self.binding_roots
                    .iter()
                    .map(|root| {
                        batch_roots
                            .binary_search(root)
                            .expect("binding root retained in batch_roots")
                    })
                    .collect(),
            )
        } else {
            None
        };
        let binding_roots_schema = if needs_projection || compact_widening.is_some() {
            Some(Arc::new(logical_schema.project(&self.binding_roots)?))
        } else {
            None
        };

        let projection =
            ProjectionMask::roots(parquet_schema, batch_roots.iter().copied());
        let mut builder = ParquetPushDecoderBuilder::new_with_metadata(run_metadata)
            .with_projection(projection)
            .with_row_groups(run.row_groups)
            .with_batch_size(self.batch_size);
        if !early_predicates.is_empty() {
            builder = builder.with_row_filter(RowFilter::new(early_predicates));
        }

        self.active = Some(ActiveFileRun {
            reader: ParquetPushReader::try_new(builder, self.object.clone())?,
            pre_static,
            pre_external: bound_pre_external,
            output_indices,
            compact_widening,
            binding_roots_schema,
            probe_observers,
        });
        Ok(true)
    }

    fn group_runs(surviving: Vec<(usize, Vec<usize>)>) -> VecDeque<RowGroupRun> {
        let mut runs: VecDeque<RowGroupRun> = VecDeque::new();
        for (rg_idx, partial_indices) in surviving {
            if let Some(last) = runs.back_mut()
                && last.partial_indices == partial_indices
            {
                last.row_groups.push(rg_idx);
            } else {
                runs.push_back(RowGroupRun {
                    row_groups: vec![rg_idx],
                    partial_indices,
                });
            }
        }
        runs
    }

    fn has_non_external_payload(
        binding_roots: &[usize],
        physical_external: &[PhysicalExternalFilter],
    ) -> bool {
        binding_roots.iter().any(|root| {
            !physical_external
                .iter()
                .any(|ext| ext.sorted_roots().binary_search(root).is_ok())
        })
    }

    fn compact_decimal_target(
        field: &Field,
        root_idx: usize,
        parquet_schema: &SchemaDescriptor,
    ) -> Option<DataType> {
        let DataType::Decimal128(precision, scale) = *field.data_type() else {
            return None;
        };
        let leaf = (0..parquet_schema.num_columns())
            .find(|&l| parquet_schema.get_column_root_idx(l) == root_idx)?;
        if parquet_schema.get_column_root(leaf).is_group() {
            return None;
        }
        let col_descr = parquet_schema.column(leaf);
        match col_descr.physical_type() {
            PhysicalType::INT32 if precision <= 9 => {
                Some(DataType::Decimal32(precision, scale))
            }
            PhysicalType::INT64 if precision <= 18 => {
                Some(DataType::Decimal64(precision, scale))
            }
            PhysicalType::FIXED_LEN_BYTE_ARRAY
                if col_descr.type_length() > 0
                    && col_descr.type_length() <= 4
                    && precision <= 9 =>
            {
                Some(DataType::Decimal32(precision, scale))
            }
            PhysicalType::FIXED_LEN_BYTE_ARRAY
                if col_descr.type_length() > 0
                    && col_descr.type_length() <= 8
                    && precision <= 18 =>
            {
                Some(DataType::Decimal64(precision, scale))
            }
            _ => None,
        }
    }

    /// Build the file's compact Decimal plan, or `None` when no binding root
    /// qualifies.
    ///
    /// Invariant: every root any filter may evaluate before logical type
    /// restoration (static conjuncts `Partial` in any run, early external
    /// `RowFilter`s, and pre-conversion external filters) keeps its logical
    /// type. Conjuncts `FullyMatched` in every surviving row group are never
    /// evaluated, so their roots stay compact candidates.
    fn compact_decimal_plan(
        logical_metadata: &ArrowReaderMetadata,
        predicate: Option<&ParquetFilePredicate>,
        partial_conjuncts: &[usize],
        physical_external: &[PhysicalExternalFilter],
        binding_roots: &[usize],
    ) -> Result<Option<CompactDecimalPlan>, ConnectorError> {
        let schema = logical_metadata.schema();
        let parquet_schema = logical_metadata.parquet_schema();

        let mut excluded_roots = Vec::new();
        if let Some(predicate) = predicate {
            predicate.collect_conjunct_roots(
                partial_conjuncts,
                schema.as_ref(),
                &mut excluded_roots,
            )?;
        }
        for ext in physical_external {
            excluded_roots.extend_from_slice(ext.sorted_roots());
        }
        excluded_roots.sort_unstable();
        excluded_roots.dedup();

        let mut new_fields = Vec::with_capacity(schema.fields().len());
        let mut widening = Vec::new();
        for (root_idx, field) in schema.fields().iter().enumerate() {
            let compact = if excluded_roots.binary_search(&root_idx).is_err()
                && let Ok(out_pos) = binding_roots.binary_search(&root_idx)
                && let Some(compact_type) =
                    Self::compact_decimal_target(field, root_idx, parquet_schema)
            {
                widening.push((out_pos, field.data_type().clone()));
                Some(compact_type)
            } else {
                None
            };
            if let Some(compact_type) = compact {
                new_fields.push(Arc::new(
                    Field::new(field.name(), compact_type, field.is_nullable())
                        .with_metadata(field.metadata().clone()),
                ));
            } else {
                new_fields.push(Arc::clone(field));
            }
        }

        if widening.is_empty() {
            return Ok(None);
        }

        let hinted_schema = Arc::new(Schema::new_with_metadata(
            new_fields,
            schema.metadata().clone(),
        ));
        let options = ArrowReaderOptions::new().with_schema(hinted_schema);
        let metadata = ArrowReaderMetadata::try_new(
            Arc::clone(logical_metadata.metadata()),
            options,
        )?;
        Ok(Some(CompactDecimalPlan {
            metadata,
            widening: widening.into(),
        }))
    }

    /// Row groups are stored sequentially after the 4-byte magic header; a
    /// range owns each row group whose midpoint it contains.
    fn owned_row_groups(metadata: &ParquetMetaData, range: Range<u64>) -> Vec<usize> {
        let mut offset = 4_u64;
        let mut owned = Vec::new();
        for (index, row_group) in metadata.row_groups().iter().enumerate() {
            let size = u64::try_from(row_group.compressed_size()).unwrap_or(0);
            if range.contains(&offset.saturating_add(size / 2)) {
                owned.push(index);
            }
            offset = offset.saturating_add(size);
        }
        owned
    }
}

impl ActiveFileRun {
    fn process_batch(
        &self,
        batch: RecordBatch,
    ) -> Result<Option<RecordBatch>, ConnectorError> {
        let mut selection = SelectionMask::all(batch.num_rows());

        if let Some(static_filter) = &self.pre_static {
            let mask = static_filter.evaluate(&batch)?;
            selection.intersect_full(mask);
            if selection.is_empty() {
                return Ok(None);
            }
        }

        for ext in &self.pre_external {
            let child_mask =
                ext.evaluate_batch(&batch, selection.as_subset_filter())?;
            selection.narrow(child_mask);
            if selection.is_empty() {
                return Ok(None);
            }
        }

        let Some(batch) = selection.apply(batch)? else {
            return Ok(None);
        };

        let Some(target_schema) = &self.binding_roots_schema else {
            return Ok(Some(batch));
        };

        let rows = batch.num_rows();
        let mut cols = match &self.output_indices {
            Some(indices) => indices
                .iter()
                .map(|&idx| Arc::clone(batch.column(idx)))
                .collect(),
            None => batch.columns().to_vec(),
        };
        if let Some(widening) = &self.compact_widening {
            for (col_idx, target_type) in widening.iter() {
                cols[*col_idx] = cast(&cols[*col_idx], target_type)?;
            }
        }
        // SAFETY: `cols` has the exact column types and row count of
        // `target_schema` (`binding_roots` after Decimal128 widening).
        Ok(Some(unsafe {
            RecordBatch::new_unchecked(Arc::clone(target_schema), cols, rows)
        }))
    }
}
