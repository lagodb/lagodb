//! Statement-bound columnar Iceberg scans and run-local task sets.

use std::sync::{Arc, Mutex};

use arrow_schema::SchemaRef;
use iceberg_lite::arrow::ExternalRowFilter;
use iceberg_lite::expr::Predicate;
use iceberg_lite::scan::{
    ArrowRecordBatchIterator, FileScanTask, SharedTaskArrowReader, TableScan,
};
use iceberg_lite::spec::Schema as IcebergSchema;
use lagodb_core::expr::pushdown::PredicateTranslation;
use lagodb_core::runtime_api::{RuntimePruningPredicate, TableScanTaskMetrics};
use once_cell::sync::OnceCell;

use crate::error::{IcebergError, IcebergResult};
use crate::predicate::IcebergRuntimePredicateTranslator;
use crate::scan::parallel::{TaskGrouping, TaskGroupingConfig};
use crate::scan::{
    IcebergReadSnapshot, IcebergTaskMetrics, ScanDefinition, ScanError,
};
use crate::schema::StorageProjection;

/// Immutable statement snapshot and schema binding. Physical tasks and the
/// unfiltered serial reader `TableScan` are constructed on demand and cached.
#[derive(Debug)]
pub(super) struct StatementScan {
    definition: ScanDefinition,
    arrow_schema: SchemaRef,
    field_ids: Box<[i32]>,
    reader_scan: OnceCell<TableScan>,
    planned_tasks: Mutex<Option<CachedTaskSet>>,
}

impl StatementScan {
    fn reader_scan(&self) -> IcebergResult<&TableScan> {
        self.reader_scan.get_or_try_init(|| {
            self.definition
                .build_offload_reader_scan(self.field_ids.iter().copied())
        })
    }

    pub(super) fn open_batches(
        &self,
        tasks: Arc<[FileScanTask]>,
        row_filter: Option<Predicate>,
        batch_size: usize,
        external_row_filters: Vec<Arc<dyn ExternalRowFilter>>,
    ) -> IcebergResult<ArrowRecordBatchIterator> {
        Ok(self
            .reader_scan()?
            .to_arrow_with_shared_tasks_and_external_filters(
                tasks,
                row_filter,
                batch_size,
                external_row_filters,
            )?)
    }

    pub(super) fn shared_task_reader(
        &self,
        tasks: Arc<[FileScanTask]>,
        batch_size: usize,
        row_filter: Option<Predicate>,
        external_row_filters: Vec<Arc<dyn ExternalRowFilter>>,
    ) -> IcebergResult<SharedTaskArrowReader> {
        Ok(self
            .reader_scan()?
            .shared_task_arrow_reader_with_external_filters(
                tasks,
                batch_size,
                row_filter,
                external_row_filters,
            )?)
    }

    pub(super) fn negotiate_predicate(
        &self,
        predicate: &RuntimePruningPredicate<'_>,
    ) -> IcebergResult<PredicateTranslation<Predicate>> {
        IcebergRuntimePredicateTranslator::new(
            self.arrow_schema.as_ref(),
            &self.field_ids,
        )
        .translate(predicate)
    }

    fn plan_files(
        &self,
        projected_field_ids: &[i32],
        filter: Option<&Predicate>,
    ) -> IcebergResult<Vec<FileScanTask>> {
        Ok(self
            .definition
            .build_scan(projected_field_ids.iter().copied(), filter)?
            .plan_files()?)
    }
}

/// Statement-owned columnar Iceberg scan binding.
///
/// The retained values contain no direct PostgreSQL plan/executor node,
/// Relation, MemoryContext, Datum, or borrowed backend pointer. `ScanDefinition`
/// owns the exact snapshot/schema/overlay reader context used later to produce
/// tasks; its `FileIO` may encapsulate a backend-thread storage service behind
/// the private Iceberg trait adapter. Consequently this value is not an
/// independently thread-safe capability even though the upstream trait bounds
/// require it to be `Send + Sync`.
#[derive(Debug)]
pub(super) struct ColumnarScan {
    scan: Arc<StatementScan>,
    task_grouping: TaskGroupingConfig,
}

impl ColumnarScan {
    pub(super) fn bind(
        snapshot: IcebergReadSnapshot,
        projection: StorageProjection,
        task_grouping: TaskGroupingConfig,
    ) -> IcebergResult<Self> {
        let arrow_schema = Arc::new(projection.to_engine_schema()?);
        let field_ids = projection.field_ids().into();
        let scan = StatementScan {
            definition: ScanDefinition::new(snapshot),
            arrow_schema,
            field_ids,
            reader_scan: OnceCell::new(),
            planned_tasks: Mutex::new(None),
        };
        Ok(Self {
            scan: Arc::new(scan),
            task_grouping,
        })
    }

    pub(super) fn statement(&self) -> &Arc<StatementScan> {
        &self.scan
    }

    pub(super) fn plan_tasks(
        &self,
        projection: &[usize],
        static_filter: Option<Predicate>,
        runtime_filter: Option<Predicate>,
    ) -> IcebergResult<PlannedTasks> {
        if let Some(runtime_filter) = runtime_filter {
            // A complete HashJoin predicate belongs to this QueryRun. Its task
            // subset must never enter the statement cache because a ReScan can
            // rebuild the join with different keys.
            let (projected_field_ids, projected_schema) =
                self.project_schema(projection)?;
            let filter = Some(match static_filter {
                Some(static_filter) => Predicate::and(static_filter, runtime_filter),
                None => runtime_filter,
            });
            let tasks = Arc::from(
                self.scan
                    .plan_files(&projected_field_ids, filter.as_ref())?
                    .into_boxed_slice(),
            );
            return Ok(PlannedTasks {
                task_set: Arc::new(TaskSet::new(
                    tasks,
                    projected_field_ids,
                    self.scan.definition.total_data_files(),
                )),
                row_filter: filter,
                schema: projected_schema,
                read_schema: Arc::clone(self.scan.definition.read_schema()),
            });
        }

        // Projection and static DataFusion predicates are statement-stable, so
        // check the cache before allocating projected field IDs or Arrow schema.
        let mut cached = self.scan.planned_tasks.lock().map_err(|_| {
            IcebergError::InvariantViolated(
                "Iceberg scan task-plan cache was poisoned",
            )
        })?;
        let (task_set, projected_schema) = match cached.as_ref() {
            Some(cached)
                if cached.projection.as_ref() == projection
                    && cached.static_filter.as_ref() == static_filter.as_ref() =>
            {
                (Arc::clone(&cached.task_set), Arc::clone(&cached.schema))
            }
            _ => {
                let (projected_field_ids, projected_schema) =
                    self.project_schema(projection)?;
                let tasks = Arc::from(
                    self.scan
                        .plan_files(&projected_field_ids, static_filter.as_ref())?
                        .into_boxed_slice(),
                );
                let task_set = Arc::new(TaskSet::new(
                    tasks,
                    projected_field_ids,
                    self.scan.definition.total_data_files(),
                ));
                *cached = Some(CachedTaskSet {
                    projection: projection.into(),
                    static_filter: static_filter.clone(),
                    task_set: Arc::clone(&task_set),
                    schema: Arc::clone(&projected_schema),
                });
                (task_set, projected_schema)
            }
        };
        Ok(PlannedTasks {
            task_set,
            row_filter: static_filter,
            schema: projected_schema,
            read_schema: Arc::clone(self.scan.definition.read_schema()),
        })
    }

    fn project_schema(
        &self,
        projection: &[usize],
    ) -> IcebergResult<(Box<[i32]>, SchemaRef)> {
        let projected_field_ids = projection
            .iter()
            .map(|position| {
                self.scan.field_ids.get(*position).copied().ok_or(
                    IcebergError::InvariantViolated(
                        "Iceberg execution projection exceeds the bound source schema",
                    ),
                )
            })
            .collect::<IcebergResult<Vec<_>>>()?
            .into_boxed_slice();
        let projected_schema = Arc::new(
            self.scan
                .arrow_schema
                .project(projection)
                .map_err(IcebergError::from)?,
        );
        Ok((projected_field_ids, projected_schema))
    }

    pub(super) fn negotiate_predicate(
        &self,
        predicate: &RuntimePruningPredicate<'_>,
    ) -> IcebergResult<PredicateTranslation<Predicate>> {
        self.scan.negotiate_predicate(predicate)
    }

    pub(super) fn schema(&self) -> SchemaRef {
        Arc::clone(&self.scan.arrow_schema)
    }

    pub(super) fn task_grouping(&self) -> Result<TaskGrouping, ScanError> {
        self.task_grouping.resolve()
    }
}

/// Run-local handle retaining either the shared statement-stable inventory or
/// a QueryRun-owned inventory narrowed by a complete runtime predicate.
pub(super) struct PlannedTasks {
    task_set: Arc<TaskSet>,
    row_filter: Option<Predicate>,
    schema: SchemaRef,
    read_schema: Arc<IcebergSchema>,
}

#[derive(Debug)]
struct CachedTaskSet {
    projection: Box<[usize]>,
    static_filter: Option<Predicate>,
    task_set: Arc<TaskSet>,
    schema: SchemaRef,
}

#[derive(Debug)]
struct TaskSet {
    tasks: Arc<[FileScanTask]>,
    projected_field_ids: Box<[i32]>,
    metrics: TableScanTaskMetrics,
}

impl TaskSet {
    fn new(
        tasks: Arc<[FileScanTask]>,
        projected_field_ids: Box<[i32]>,
        total_data_files: Option<u64>,
    ) -> Self {
        let metrics = tasks.as_ref().task_metrics(total_data_files);
        Self {
            tasks,
            projected_field_ids,
            metrics,
        }
    }
}

impl PlannedTasks {
    /// File metrics can answer an unfiltered, zero-column scan only when no
    /// task has deletes. These are whole-file tasks, before parallel splitting.
    pub(super) fn exact_rows(&self) -> Option<u64> {
        if !self.schema.fields().is_empty() || self.row_filter.is_some() {
            return None;
        }
        self.task_set.tasks.iter().try_fold(0_u64, |rows, task| {
            if !task.deletes.is_empty() || task.predicate.is_some() {
                return None;
            }
            rows.checked_add(task.record_count?)
        })
    }

    pub(super) fn metrics(&self) -> TableScanTaskMetrics {
        self.task_set.metrics
    }

    pub(super) fn tasks(&self) -> &Arc<[FileScanTask]> {
        &self.task_set.tasks
    }

    pub(super) fn row_filter(&self) -> Option<&Predicate> {
        self.row_filter.as_ref()
    }

    pub(super) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub(super) fn read_schema(&self) -> &Arc<IcebergSchema> {
        &self.read_schema
    }

    pub(super) fn projected_field_ids(&self) -> &[i32] {
        &self.task_set.projected_field_ids
    }
}
