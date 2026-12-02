//! Preparation and execution of statement-bound tuple-slot scans.

use std::collections::HashMap;
use std::sync::Arc;

use iceberg_lite::expr::Predicate;
use iceberg_lite::metadata_columns::{RESERVED_FIELD_ID_FILE, RESERVED_FIELD_ID_POS};
use iceberg_lite::scan::{ArrowRecordBatchIterator, FileScanTask, TableScan};
use lagodb_arrow::ArrowColumnDecoder;
use lagodb_core::runtime_api::TableScanTaskMetrics;
use once_cell::unsync::OnceCell;
use pgrx::pg_sys;

use crate::error::{IcebergError, IcebergResult};
use crate::schema::{
    IcebergTableKind, ReadSchemaBinding, RelationLayout, SlotProjection,
    StorageProjection,
};

use super::batch::{ArrowBatches, InterruptibleArrowBatches};
use super::definition::{IcebergReadSnapshot, ScanDefinition};
use super::{IcebergTaskMetrics, SlotCursor};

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

/// Validated predicate roles for one statement-bound scan.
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

/// Statement-bound Iceberg storage scan backing [`PreparedScan`].
///
/// Mirrors [`StorageProjection`]: owns Iceberg snapshot, storage projection,
/// predicates, task cache, and cached [`TableScan`] readers without PostgreSQL
/// datum decoding. Planning scans (carrying `stable_pruning`) stay separate
/// from unfiltered reader scans, and standard vs. positioned (`_file`, `_pos`)
/// projections keep distinct cached [`TableScan`] instances so rescans and
/// parallel task groups never rebuild `TableScan` metadata.
struct StorageScan {
    definition: ScanDefinition,
    projection: StorageProjection,
    predicates: ScanPredicates,
    tasks: Option<Arc<[FileScanTask]>>,
    reader: OnceCell<TableScan>,
    positioned_reader: OnceCell<TableScan>,
}

impl StorageScan {
    fn new(
        snapshot: IcebergReadSnapshot,
        projection: StorageProjection,
        predicates: ScanPredicates,
    ) -> Self {
        Self {
            definition: ScanDefinition::new(snapshot),
            projection,
            predicates,
            tasks: None,
            reader: OnceCell::new(),
            positioned_reader: OnceCell::new(),
        }
    }

    fn rebind_reader_filter(&mut self, predicate: ReaderPredicate) {
        self.predicates.current_reader = predicate;
    }

    fn plan_tasks(&mut self) -> IcebergResult<Arc<[FileScanTask]>> {
        if let Some(tasks) = self.tasks.as_ref() {
            return Ok(Arc::clone(tasks));
        }
        let tasks = self
            .definition
            .build_scan(
                self.projection.field_ids().iter().copied(),
                self.predicates.stable_pruning.0.as_ref(),
            )?
            .plan_files()?;
        let tasks = Arc::from(tasks.into_boxed_slice());
        self.tasks = Some(Arc::clone(&tasks));
        Ok(tasks)
    }

    fn reader(&self) -> IcebergResult<&TableScan> {
        self.reader.get_or_try_init(|| {
            self.definition
                .build_scan(self.projection.field_ids().iter().copied(), None)
        })
    }

    fn positioned_reader(&self) -> IcebergResult<&TableScan> {
        self.positioned_reader.get_or_try_init(|| {
            self.definition
                .build_scan(self.positioned_field_ids(), None)
        })
    }

    fn positioned_field_ids(&self) -> impl Iterator<Item = i32> + '_ {
        self.projection
            .field_ids()
            .iter()
            .copied()
            .chain([RESERVED_FIELD_ID_FILE, RESERVED_FIELD_ID_POS])
    }

    fn read_tasks(
        &self,
        tasks: Arc<[FileScanTask]>,
    ) -> IcebergResult<ArrowRecordBatchIterator> {
        self.reader()?
            .to_arrow_with_shared_tasks_and_filter(
                tasks,
                self.predicates.current_reader.0.clone(),
            )
            .map_err(IcebergError::from)
    }

    fn read_positioned_tasks(
        &self,
        tasks: Arc<[FileScanTask]>,
    ) -> IcebergResult<ArrowRecordBatchIterator> {
        self.positioned_reader()?
            .to_arrow_with_shared_tasks_and_filter(
                tasks,
                self.predicates.current_reader.0.clone(),
            )
            .map_err(IcebergError::from)
    }
}

/// PostgreSQL tuple-slot scan composed from a [`StorageScan`] and column decoder.
///
/// It owns no mutation lifecycle or mutation task cache. Mutation adapters use
/// its positioned task-planning and batch-reading primitives while retaining
/// their own task inventory.
pub(crate) struct PreparedScan {
    // Storage metadata and cached readers are cold, statement-scoped state.
    // Keep them indirect so row-producing adapter states remain compact while
    // their per-row cursor stays inline.
    storage: Box<StorageScan>,
    decoder: ArrowColumnDecoder,
}

impl PreparedScan {
    pub(crate) fn full(
        kind: IcebergTableKind,
        snapshot: IcebergReadSnapshot,
        predicates: ScanPredicates,
        layout: &RelationLayout,
    ) -> IcebergResult<Self> {
        let binding = ReadSchemaBinding::bind_full(
            kind,
            Arc::clone(snapshot.schema()),
            layout,
        )?;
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
            Arc::clone(snapshot.schema()),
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
            Arc::clone(snapshot.schema()),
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
            storage: Box::new(StorageScan::new(snapshot, projection, predicates)),
            decoder,
        }
    }

    pub(crate) fn projection(&self) -> &StorageProjection {
        &self.storage.projection
    }

    pub(crate) fn rebind_reader_filter(&mut self, predicate: ReaderPredicate) {
        self.storage.rebind_reader_filter(predicate);
    }

    pub(crate) fn plan_tasks(&mut self) -> IcebergResult<Arc<[FileScanTask]>> {
        self.storage.plan_tasks()
    }

    pub(crate) fn open_cursor(&mut self) -> IcebergResult<SlotCursor> {
        let tasks = self.storage.plan_tasks()?;
        self.open_task_cursor(tasks)
    }

    /// Summarize the retained inventory selected with rescan-stable predicates.
    /// Runtime reader filters do not replace this inventory on rescan.
    pub(crate) fn task_metrics(&self) -> Option<TableScanTaskMetrics> {
        self.storage.tasks.as_ref().map(|tasks| {
            tasks
                .as_ref()
                .task_metrics(self.storage.definition.total_data_files())
        })
    }

    pub(crate) fn open_analyze_cursor(
        &mut self,
    ) -> IcebergResult<SlotCursor<InterruptibleArrowBatches>> {
        let tasks = self.storage.plan_tasks()?;
        let source = InterruptibleArrowBatches(self.storage.read_tasks(tasks)?);
        // SAFETY: from_binding derives projection and decoder from one
        // ReadSchemaBinding; iceberg-lite transforms each file batch to that
        // projected scan schema.
        Ok(unsafe { SlotCursor::new(source, self.decoder.clone()) })
    }

    pub(crate) fn open_task_cursor(
        &self,
        tasks: Arc<[FileScanTask]>,
    ) -> IcebergResult<SlotCursor> {
        let source = ArrowBatches(self.storage.read_tasks(tasks)?);
        // SAFETY: from_binding derives projection and decoder from one
        // ReadSchemaBinding; iceberg-lite transforms each file batch to that
        // projected scan schema.
        Ok(unsafe { SlotCursor::new(source, self.decoder.clone()) })
    }

    pub(crate) fn table_properties(&self) -> &HashMap<String, String> {
        self.storage.definition.table_properties()
    }

    pub(crate) fn starting_snapshot_id(&self) -> Option<i64> {
        self.storage.definition.starting_snapshot_id()
    }

    pub(crate) fn analyze_input(
        &self,
        storage_bytes: u64,
    ) -> IcebergResult<AnalyzeScanInput> {
        let scan = self
            .storage
            .definition
            .build_scan(self.storage.positioned_field_ids(), None)?;
        let tasks = scan.plan_files()?;
        Ok(AnalyzeScanInput {
            scan,
            tasks,
            decoder: self.decoder.clone(),
            storage_bytes,
        })
    }

    /// Plan the `(_file, _pos)`-bearing task inventory needed by a concrete
    /// mutation adapter. Ownership and caching of that inventory belong to the
    /// adapter's mutation lifecycle.
    pub(crate) fn plan_positioned_tasks(&self) -> IcebergResult<Vec<FileScanTask>> {
        self.storage
            .definition
            .build_scan(
                self.storage.positioned_field_ids(),
                self.storage.predicates.stable_pruning.0.as_ref(),
            )?
            .plan_files()
            .map_err(IcebergError::from)
    }

    /// Open a `(_file, _pos)`-bearing batch stream paired with this scan's slot
    /// decoder over an adapter-owned task inventory.
    pub(crate) fn open_positioned_batches(
        &self,
        tasks: Arc<[FileScanTask]>,
    ) -> IcebergResult<PositionedBatches> {
        let source = ArrowBatches(self.storage.read_positioned_tasks(tasks)?);
        Ok(PositionedBatches {
            source,
            decoder: self.decoder.clone(),
        })
    }
}

/// Shared ANALYZE planning output.
/// Constructed by PreparedScan: scan projection and decoder share one
/// ReadSchemaBinding. Consumers must preserve this pairing; iceberg-lite
/// resolves file schema evolution before returning batches in that projection.
pub(crate) struct AnalyzeScanInput {
    pub(crate) scan: TableScan,
    pub(crate) tasks: Vec<FileScanTask>,
    pub(crate) decoder: ArrowColumnDecoder,
    pub(crate) storage_bytes: u64,
}

/// Positioned batch stream (`_file`, `_pos`) paired with its slot decoder.
/// Managed and foreign mutation adapters bind it to their own identity and
/// lifecycle objects. Keep `source` and `decoder` paired: the reader transforms
/// file batches to the decoder's scan projection.
pub(crate) struct PositionedBatches {
    pub(crate) source: ArrowBatches,
    pub(crate) decoder: ArrowColumnDecoder,
}
