//! Statement-bound Iceberg reads and PostgreSQL row materialization.

use std::collections::HashMap;
use std::sync::Arc;

use iceberg_lite::expr::Predicate;
use iceberg_lite::metadata_columns::{RESERVED_FIELD_ID_FILE, RESERVED_FIELD_ID_POS};
use iceberg_lite::overlay::SnapshotDelta;
use iceberg_lite::scan::{ArrowRecordBatchIterator, FileScanTask, TableScan};
use iceberg_lite::spec::Schema as IcebergSchema;
use iceberg_lite::table::Table;
use lagodb_arrow::ArrowColumnDecoder;
use lagodb_core::runtime_api::TableScanTaskMetrics;
use pgrx::pg_sys;

use crate::error::{IcebergError, IcebergResult};
use crate::schema::{
    IcebergTableKind, ReadSchemaBinding, RelationLayout, SlotProjection,
    StorageProjection,
};

use super::batch::{ArrowBatches, InterruptibleArrowBatches};
use super::columnar::{ScanSourceBinding, ScanTaskPlanner};
use super::{IcebergTaskMetrics, PgRowCursor};

const TOTAL_DATA_FILES: &str = "total-data-files";

/// Iceberg transaction view captured once for a statement. Managed reads keep
/// the PG-visible data version separate from the current definition's schema;
/// foreign reads use the schema of their executor-bound remote Table.
pub(crate) struct IcebergReadSnapshot {
    table: Table,
    delta: Option<Arc<SnapshotDelta>>,
    read_schema: Arc<IcebergSchema>,
    /// Fixed committed baseline; None means empty, never "use current".
    snapshot_id: Option<i64>,
}

impl IcebergReadSnapshot {
    pub(crate) fn new(table: Table, delta: Option<Arc<SnapshotDelta>>) -> Self {
        let read_schema = Arc::clone(table.metadata().current_schema());
        let snapshot_id = table.metadata().current_snapshot_id();
        Self::with_baseline(table, delta, read_schema, snapshot_id)
    }

    pub(crate) fn with_baseline(
        table: Table,
        delta: Option<Arc<SnapshotDelta>>,
        read_schema: Arc<IcebergSchema>,
        snapshot_id: Option<i64>,
    ) -> Self {
        Self {
            table,
            delta,
            read_schema,
            snapshot_id,
        }
    }

    pub(crate) fn schema(&self) -> &Arc<IcebergSchema> {
        &self.read_schema
    }

    /// Total data files in this read's committed baseline snapshot, or `None`
    /// when transaction-local file changes are overlaid or the snapshot summary
    /// lacks a valid count.
    pub(crate) fn total_data_files(&self) -> Option<u64> {
        if self.delta.is_some() {
            return None;
        }
        let Some(snapshot_id) = self.snapshot_id else {
            return Some(0);
        };
        self.table
            .metadata()
            .snapshot_by_id(snapshot_id)?
            .summary()
            .additional_properties
            .get(TOTAL_DATA_FILES)?
            .parse::<u64>()
            .ok()
    }
}

/// Predicate proven statement-stable by its PostgreSQL planning adapter.
pub(crate) struct StablePruningPredicate(Option<Predicate>);

impl StablePruningPredicate {
    pub(crate) fn new(predicate: Option<Predicate>) -> Self {
        Self(predicate)
    }
}

/// Exact reader predicate for the currently bound executor values.
pub(crate) struct ReaderPredicate(Option<Predicate>);

impl ReaderPredicate {
    pub(crate) fn new(predicate: Option<Predicate>) -> Self {
        Self(predicate)
    }
}

/// Validated predicate roles for one statement-bound read.
pub(crate) struct ScanPredicates {
    stable_pruning: StablePruningPredicate,
    current_reader: ReaderPredicate,
}

impl ScanPredicates {
    pub(crate) fn unfiltered() -> Self {
        Self::new(
            StablePruningPredicate::new(None),
            ReaderPredicate::new(None),
        )
    }

    pub(crate) fn new(
        stable_pruning: StablePruningPredicate,
        current_reader: ReaderPredicate,
    ) -> Self {
        Self {
            stable_pruning,
            current_reader,
        }
    }
}

/// Storage-facing, statement-bound Iceberg query read.
///
/// This layer contains no PostgreSQL datum decoder. Query Offload can therefore
/// bind field ids and Arrow schema without constructing a decoder it discards.
pub(crate) struct PreparedIcebergRead {
    table: Table,
    snapshot_id: Option<i64>,
    total_data_files: Option<u64>,
    projection: StorageProjection,
    predicates: ScanPredicates,
    delta: Option<Arc<SnapshotDelta>>,
    query_tasks: Option<Arc<[FileScanTask]>>,
}

/// Typed zero-column source used only by scalar `COUNT(*)` offload.
pub(crate) struct CountRowsRead(PreparedIcebergRead);

impl CountRowsRead {
    pub(crate) fn bind_scan_source(self) -> IcebergResult<ScanSourceBinding> {
        self.0.bind_scan_source()
    }
}

impl PreparedIcebergRead {
    /// Build the zero-column source needed by scalar `COUNT(*)` offload.
    ///
    /// The normal Iceberg reader still establishes row visibility through
    /// delete descriptors and the transaction overlay; only output columns and
    /// PostgreSQL datum materialization are omitted.
    pub(crate) fn count_rows(snapshot: IcebergReadSnapshot) -> CountRowsRead {
        let projection = StorageProjection::empty(snapshot.schema().clone());
        CountRowsRead(Self::from_projection(
            snapshot,
            projection,
            ScanPredicates::unfiltered(),
        ))
    }

    pub(crate) fn from_projection(
        snapshot: IcebergReadSnapshot,
        projection: StorageProjection,
        predicates: ScanPredicates,
    ) -> Self {
        let total_data_files = snapshot.total_data_files();
        Self {
            table: snapshot.table,
            snapshot_id: snapshot.snapshot_id,
            total_data_files,
            projection,
            predicates,
            delta: snapshot.delta,
            query_tasks: None,
        }
    }

    pub(crate) fn rebind_reader_filter(&mut self, predicate: ReaderPredicate) {
        self.predicates.current_reader = predicate;
    }

    pub(crate) fn planned_query_tasks(
        &mut self,
    ) -> IcebergResult<Arc<[FileScanTask]>> {
        if let Some(tasks) = self.query_tasks.as_ref() {
            return Ok(Arc::clone(tasks));
        }
        let tasks = self
            .build_scan(
                RowLocationProjection::Exclude,
                self.predicates.stable_pruning.0.as_ref(),
            )?
            .plan_files()?;
        let tasks = Arc::from(tasks.into_boxed_slice());
        self.query_tasks = Some(Arc::clone(&tasks));
        Ok(tasks)
    }

    fn read_planned_tasks(
        &self,
        row_locations: RowLocationProjection,
        tasks: Arc<[FileScanTask]>,
    ) -> IcebergResult<ArrowRecordBatchIterator> {
        self.build_scan(row_locations, None)?
            .to_arrow_with_shared_tasks_and_filter(
                tasks,
                self.predicates.current_reader.0.clone(),
            )
            .map_err(IcebergError::from)
    }

    pub(crate) fn query_arrow_schema(
        &self,
    ) -> IcebergResult<arrow_schema::SchemaRef> {
        Ok(Arc::new(self.projection.to_arrow_schema()?))
    }

    pub(crate) fn table_properties(&self) -> &HashMap<String, String> {
        self.table.metadata().properties()
    }

    pub(crate) fn file_io(&self) -> iceberg_lite::io::FileIO {
        self.table.file_io().clone()
    }

    pub(crate) fn starting_snapshot_id(&self) -> Option<i64> {
        self.snapshot_id
    }

    pub(crate) fn bind_scan_source(self) -> IcebergResult<ScanSourceBinding> {
        let arrow_schema = Arc::new(self.projection.to_arrow_schema()?);
        let field_ids = self.projection.field_ids().into();
        let scan = self.build_scan(
            RowLocationProjection::Exclude,
            self.predicates.stable_pruning.0.as_ref(),
        )?;
        let task_planner = ScanTaskPlanner::new(
            self.table,
            self.snapshot_id,
            self.total_data_files,
            self.projection.shared_schema(),
            field_ids,
            self.predicates.stable_pruning.0,
            self.delta,
        );
        Ok(ScanSourceBinding {
            scan,
            arrow_schema,
            row_filter: self.predicates.current_reader.0,
            task_planner,
        })
    }

    fn build_scan(
        &self,
        row_locations: RowLocationProjection,
        filter: Option<&Predicate>,
    ) -> IcebergResult<TableScan> {
        let mut builder = self
            .table
            .scan()
            .with_read_schema(self.projection.shared_schema());
        builder = match self.snapshot_id {
            Some(snapshot_id) => builder.snapshot_id(snapshot_id),
            None => builder.without_snapshot(),
        };
        builder = match row_locations {
            RowLocationProjection::Exclude => {
                builder.select_field_ids(self.projection.field_ids().iter().copied())
            }
            RowLocationProjection::Include => builder.select_field_ids(
                self.projection
                    .field_ids()
                    .iter()
                    .copied()
                    .chain([RESERVED_FIELD_ID_FILE, RESERVED_FIELD_ID_POS]),
            ),
        };
        if let Some(predicate) = filter {
            // This limitation is also present in upstream iceberg-rust. The
            // predicate and inclusive partition projection use the scan schema,
            // but partition tuples use each manifest's embedded schema. After
            // identity-source promotion int -> long, StructAccessor pairs the
            // historical Int literal with the scan's Long type without converting
            // it. ExpressionEvaluator compares that Datum with the predicate's
            // Long literal: equality is false and PartialOrd returns None, so
            // equality/range visitors can discard a live data file.
            // Upstream and iceberg-lite default scans use the current table
            // schema, exposing this after schema-only evolution. Explicit
            // snapshot scans also expose it when the snapshot uses the promoted
            // schema and retains old manifests. Neither coerces values here.
            //
            // A separate upstream fallback checks whether any source id in a
            // spec is absent from the current schema before projection. On the
            // first miss it caches AlwaysTrue by spec id, so both manifest
            // summary pruning and data-file partition-tuple pruning are disabled
            // for every field in that spec. Data-file metrics and reader filters
            // remain active, so this is conservative but can scan extra files.
            // PR #2845 introduced the fallback; PR #2869 moved it into the
            // per-spec cache and made the whole-spec behavior persistent.
            // Related issue #3122 covers Arrow reader/page-index promotion, not
            // this manifest partition/metrics pruning boundary: PR #3540 fixes
            // the row filter and PRs #3507/#3521 the page index (all open;
            // PR #3123 was closed unmerged). Those reader changes do not fix
            // manifest partition pruning.
            // Do not add a LagoDB-only coercion here. Wait for iceberg-rust to
            // make these evaluators promotion-aware, then merge that upstream
            // change into iceberg-lite and remove this limitation.
            // https://github.com/apache/iceberg-rust/pull/2845
            // https://github.com/apache/iceberg-rust/pull/2869
            // https://github.com/apache/iceberg-rust/issues/3122
            // https://github.com/apache/iceberg-rust/pull/3540
            // https://github.com/apache/iceberg-rust/pull/3507
            // https://github.com/apache/iceberg-rust/pull/3521
            builder = builder.with_filter(predicate.clone());
        }
        if let Some(delta) = self.delta.as_ref() {
            builder = builder.with_delta(Arc::clone(delta));
        }
        Ok(builder.build()?)
    }
}

/// PostgreSQL row-producing read composed from a storage read and decoder.
///
/// It owns no mutation lifecycle or mutation task cache. Mutation adapters use
/// its row-location planning and reader primitives while retaining their own
/// task inventory.
pub(crate) struct PreparedRowScan {
    read: PreparedIcebergRead,
    decoder: ArrowColumnDecoder,
}

impl PreparedRowScan {
    pub(crate) fn full(
        kind: IcebergTableKind,
        snapshot: IcebergReadSnapshot,
        predicates: ScanPredicates,
        layout: &RelationLayout,
    ) -> IcebergResult<Self> {
        let binding =
            ReadSchemaBinding::bind_full(kind, snapshot.schema().clone(), layout)?;
        Ok(Self::from_binding(snapshot, binding, predicates))
    }

    pub(crate) fn projected_relation(
        kind: IcebergTableKind,
        snapshot: IcebergReadSnapshot,
        attnos: &[pg_sys::AttrNumber],
        predicates: ScanPredicates,
        layout: &RelationLayout,
    ) -> IcebergResult<Self> {
        let binding = ReadSchemaBinding::bind_relation_projection(
            kind,
            snapshot.schema().clone(),
            layout,
            attnos,
        )?;
        Ok(Self::from_binding(snapshot, binding, predicates))
    }

    pub(crate) fn projected(
        kind: IcebergTableKind,
        snapshot: IcebergReadSnapshot,
        projection: SlotProjection,
        predicates: ScanPredicates,
        layout: &RelationLayout,
        scan_attr_types: &[(pg_sys::Oid, i32)],
    ) -> IcebergResult<Self> {
        let binding = ReadSchemaBinding::bind_projection(
            kind,
            snapshot.schema().clone(),
            layout,
            &projection,
            scan_attr_types,
        )?;
        Ok(Self::from_binding(snapshot, binding, predicates))
    }

    fn from_binding(
        snapshot: IcebergReadSnapshot,
        binding: ReadSchemaBinding,
        predicates: ScanPredicates,
    ) -> Self {
        let (projection, decoder) = binding.into_parts();
        Self {
            read: PreparedIcebergRead::from_projection(
                snapshot, projection, predicates,
            ),
            decoder,
        }
    }

    pub(crate) fn rebind_reader_filter(&mut self, predicate: ReaderPredicate) {
        self.read.rebind_reader_filter(predicate);
    }

    pub(crate) fn planned_query_tasks(
        &mut self,
    ) -> IcebergResult<Arc<[FileScanTask]>> {
        self.read.planned_query_tasks()
    }

    pub(crate) fn open_row_cursor(&mut self) -> IcebergResult<PgRowCursor> {
        let tasks = self.read.planned_query_tasks()?;
        self.open_row_cursor_with_tasks(tasks)
    }

    /// Summarize the retained inventory selected with rescan-stable predicates.
    /// Runtime reader filters do not replace this inventory on rescan.
    pub(crate) fn query_task_metrics(&self) -> Option<TableScanTaskMetrics> {
        self.read
            .query_tasks
            .as_ref()
            .map(|tasks| tasks.as_ref().task_metrics(self.read.total_data_files))
    }

    pub(crate) fn open_analyze_row_cursor(
        &mut self,
    ) -> IcebergResult<PgRowCursor<InterruptibleArrowBatches>> {
        let tasks = self.read.planned_query_tasks()?;
        let source = InterruptibleArrowBatches(
            self.read
                .read_planned_tasks(RowLocationProjection::Exclude, tasks)?,
        );
        // SAFETY: from_binding derives projection and decoder from one
        // ReadSchemaBinding; iceberg-lite transforms each file batch to that
        // projected scan schema.
        Ok(unsafe { PgRowCursor::new(source, self.decoder.clone()) })
    }

    pub(crate) fn open_row_cursor_with_tasks(
        &self,
        tasks: Arc<[FileScanTask]>,
    ) -> IcebergResult<PgRowCursor> {
        let source = ArrowBatches(
            self.read
                .read_planned_tasks(RowLocationProjection::Exclude, tasks)?,
        );
        // SAFETY: from_binding derives projection and decoder from one
        // ReadSchemaBinding; iceberg-lite transforms each file batch to that
        // projected scan schema.
        Ok(unsafe { PgRowCursor::new(source, self.decoder.clone()) })
    }

    pub(crate) fn query_arrow_schema(
        &self,
    ) -> IcebergResult<arrow_schema::SchemaRef> {
        self.read.query_arrow_schema()
    }

    pub(crate) fn table_properties(&self) -> &HashMap<String, String> {
        self.read.table_properties()
    }

    pub(crate) fn file_io(&self) -> iceberg_lite::io::FileIO {
        self.read.file_io()
    }

    pub(crate) fn starting_snapshot_id(&self) -> Option<i64> {
        self.read.starting_snapshot_id()
    }

    pub(crate) fn analyze_input(
        &self,
        storage_bytes: u64,
    ) -> IcebergResult<AnalyzeScanInput> {
        let scan = self.read.build_scan(RowLocationProjection::Include, None)?;
        let tasks = scan.plan_files()?;
        Ok(AnalyzeScanInput {
            scan,
            tasks,
            decoder: self.decoder.clone(),
            storage_bytes,
        })
    }

    /// Plan the row-location-bearing task inventory needed by a concrete
    /// mutation adapter. Ownership and caching of that inventory belong to the
    /// adapter's mutation lifecycle.
    pub(crate) fn plan_row_location_tasks(&self) -> IcebergResult<Vec<FileScanTask>> {
        self.read
            .build_scan(
                RowLocationProjection::Include,
                self.read.predicates.stable_pruning.0.as_ref(),
            )?
            .plan_files()
            .map_err(IcebergError::from)
    }

    /// Open a row-location-bearing reader over an adapter-owned task inventory.
    pub(crate) fn open_row_location_scan(
        &self,
        tasks: Arc<[FileScanTask]>,
    ) -> IcebergResult<RowLocationScanInput> {
        let source = ArrowBatches(
            self.read
                .read_planned_tasks(RowLocationProjection::Include, tasks)?,
        );
        Ok(RowLocationScanInput {
            source,
            decoder: self.decoder.clone(),
        })
    }
}

#[derive(Clone, Copy)]
enum RowLocationProjection {
    Exclude,
    Include,
}

/// Shared ANALYZE planning output.
/// Constructed by PreparedRowScan: scan projection and decoder share one
/// ReadSchemaBinding. Consumers must preserve this pairing; iceberg-lite
/// resolves file schema evolution before returning batches in that projection.
pub(crate) struct AnalyzeScanInput {
    pub(crate) scan: TableScan,
    pub(crate) tasks: Vec<FileScanTask>,
    pub(crate) decoder: ArrowColumnDecoder,
    pub(crate) storage_bytes: u64,
}

/// Low-level row-location reader input. Managed and foreign mutation adapters
/// bind it to their own distinct identity and lifecycle objects.
/// Constructed by PreparedRowScan from one ReadSchemaBinding. Keep source and
/// decoder paired: the reader transforms file batches to the decoder's scan
/// projection.
pub(crate) struct RowLocationScanInput {
    pub(crate) source: ArrowBatches,
    pub(crate) decoder: ArrowColumnDecoder,
}
