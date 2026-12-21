//! Run-local serial and worker Arrow streams for query-offload scans.

use std::mem;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use iceberg_lite::arrow::ExternalRowFilter;
use iceberg_lite::expr::Predicate;
use iceberg_lite::scan::{
    ArrowRecordBatchIterator, FileScanTask, SharedTaskArrowReader,
};
use lagodb_arrow::scan::{
    EvolvingPredicate, RuntimePredicateUpdate, ScanStreamOptions, TableScanStream,
};
use lagodb_core::runtime_api::RuntimePruningPredicate;

use crate::predicate::IcebergRuntimePredicateTranslator;
use crate::scan::ScanError;

use super::error::Error;
use super::row_filter::IcebergScanRowFilter;
use super::scan::{ColumnarScan, PlannedTasks, StatementScan};

enum ReaderMode {
    /// Not yet opened: every task is read under the planned predicate.
    Static {
        tasks: Arc<[FileScanTask]>,
        row_filter: Option<Predicate>,
        external_row_filters: Vec<Arc<dyn ExternalRowFilter>>,
    },
    Open(ArrowRecordBatchIterator),
    Evolving(TaskBatches),
    Finished,
}

pub(super) struct ScanStream {
    schema: SchemaRef,
    bound: Arc<StatementScan>,
    batch_size: usize,
    reader: ReaderMode,
}

impl ScanStream {
    pub(super) fn open(
        scan: &ColumnarScan,
        planned: &PlannedTasks,
        batch_size: usize,
        mut options: ScanStreamOptions,
    ) -> Result<Self, Error> {
        let bound = Arc::clone(scan.statement());
        let tasks = Arc::clone(planned.tasks());
        let row_filter = planned.row_filter().cloned();
        let schema = Arc::clone(planned.schema());
        let external_row_filters = IcebergScanRowFilter::from_scan_filters(
            options.take_row_filters(),
            planned.projected_field_ids(),
        )?;
        let reader = match options.take_evolving_predicate() {
            Some(predicate) => {
                let reader = bound
                    .shared_task_reader(
                        tasks,
                        batch_size,
                        row_filter,
                        external_row_filters,
                    )
                    .map_err(ScanError::from)?;
                // The planned base predicate already holds the runtime
                // filters complete at planning.
                ReaderMode::Evolving(TaskBatches::new(reader, Some(predicate)))
            }
            None => ReaderMode::Static {
                tasks,
                row_filter,
                external_row_filters,
            },
        };
        Ok(Self {
            schema,
            bound,
            batch_size,
            reader,
        })
    }

    fn next_scan_batch(&mut self) -> Result<Option<RecordBatch>, ScanError> {
        loop {
            let next = match &mut self.reader {
                ReaderMode::Static {
                    tasks,
                    row_filter,
                    external_row_filters,
                } => {
                    // The state is replaced below, so its parts move out.
                    match self.bound.open_batches(
                        Arc::clone(tasks),
                        row_filter.take(),
                        self.batch_size,
                        mem::take(external_row_filters),
                    ) {
                        Ok(cursor) => self.reader = ReaderMode::Open(cursor),
                        Err(error) => {
                            self.reader = ReaderMode::Finished;
                            return Err(error.into());
                        }
                    }
                    continue;
                }
                ReaderMode::Open(cursor) => cursor.next(),
                ReaderMode::Evolving(batches) => {
                    let bound = &self.bound;
                    return batches.next_batch(|predicate| {
                        Ok(bound.negotiate_predicate(predicate)?.into_predicate())
                    });
                }
                ReaderMode::Finished => return Ok(None),
            };
            return match next {
                Some(Ok(batch)) => Ok(Some(batch)),
                Some(Err(error)) => {
                    self.reader = ReaderMode::Finished;
                    Err(error.into())
                }
                None => {
                    self.reader = ReaderMode::Finished;
                    Ok(None)
                }
            };
        }
    }
}

/// Tasks read one at a time, for serial evolving streams and every worker
/// stream.
///
/// The reader's base predicate filters rows exactly: the planned predicate
/// plus, in a worker, the runtime filters complete at open. With an evolving
/// predicate, each task opens under its newest snapshot, which only prunes
/// (`SharedTaskArrowReader::replace_advisory_filter`): the engine evaluates
/// the evolving filters on every batch itself, under a snapshot at least as
/// new as the one a task opened with, so filtering the rows here too would
/// evaluate them twice.
pub(super) struct TaskBatches {
    /// Touched once per task, so it stays indirect; the per-batch cursor
    /// stays inline.
    reader: Box<SharedTaskArrowReader>,
    evolving: Option<EvolvingSnapshot>,
    cursor: Option<ArrowRecordBatchIterator>,
    finished: bool,
}

/// The engine's evolving predicate and the generation the reader holds.
struct EvolvingSnapshot {
    predicate: EvolvingPredicate,
    generation: u64,
}

// SAFETY: `TaskBatches` is created and polled strictly synchronously on the
// single owning PostgreSQL backend thread inside `ScanStream` or
// `WorkerStream`, which is released before the query engine drops the
// evolving predicate slot. `TableScanStream` requires `Send` only for the
// engine's plan traits.
unsafe impl Send for TaskBatches {}

impl TaskBatches {
    pub(super) fn new(
        reader: SharedTaskArrowReader,
        evolving: Option<EvolvingPredicate>,
    ) -> Self {
        Self {
            reader: Box::new(reader),
            evolving: evolving.map(|predicate| EvolvingSnapshot {
                predicate,
                generation: 0,
            }),
            cursor: None,
            finished: false,
        }
    }

    /// The next batch; `translate` lowers a new evolving snapshot to an
    /// Iceberg predicate, `None` when no leaf is representable.
    pub(super) fn next_batch(
        &mut self,
        translate: impl Fn(
            &RuntimePruningPredicate<'_>,
        ) -> Result<Option<Predicate>, ScanError>,
    ) -> Result<Option<RecordBatch>, ScanError> {
        loop {
            if self.finished {
                return Ok(None);
            }
            if self.cursor.is_none() {
                match self.open_next_task(&translate) {
                    Ok(cursor) => self.cursor = cursor,
                    Err(error) => {
                        self.finished = true;
                        return Err(error);
                    }
                }
            }
            let Some(cursor) = &mut self.cursor else {
                self.finished = true;
                return Ok(None);
            };
            match cursor.next() {
                Some(Ok(batch)) => return Ok(Some(batch)),
                Some(Err(error)) => {
                    self.finished = true;
                    self.cursor = None;
                    return Err(error.into());
                }
                None => self.cursor = None,
            }
        }
    }

    fn open_next_task(
        &mut self,
        translate: &impl Fn(
            &RuntimePruningPredicate<'_>,
        ) -> Result<Option<Predicate>, ScanError>,
    ) -> Result<Option<ArrowRecordBatchIterator>, ScanError> {
        if let Some(evolving) = &mut self.evolving
            // SAFETY: called from `next_batch`, which runs only inside the
            // owning stream's Arrow `get_next` callback on the backend
            // thread, before the stream's release callback returns.
            && let Some(update) =
                unsafe { evolving.predicate.update(evolving.generation) }?
        {
            let generation = update.generation();
            let advisory = match update {
                RuntimePredicateUpdate::Replace { predicate, .. } => {
                    translate(&predicate)?
                }
                RuntimePredicateUpdate::Clear { .. } => None,
            };
            self.reader.replace_advisory_filter(advisory)?;
            evolving.generation = generation;
        }
        Ok(self.reader.read_next_task()?)
    }
}

impl TableScanStream for ScanStream {
    type Error = Error;

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>, Self::Error> {
        Ok(self.next_scan_batch()?)
    }
}

pub(super) struct WorkerStream {
    schema: SchemaRef,
    batches: TaskBatches,
    /// The inventory's projected field IDs, which an evolving predicate's
    /// columns index together with the stream schema.
    field_ids: Box<[i32]>,
}

impl WorkerStream {
    pub(super) fn new(
        schema: SchemaRef,
        batches: TaskBatches,
        field_ids: Box<[i32]>,
    ) -> Self {
        Self {
            schema,
            batches,
            field_ids,
        }
    }
}

impl TableScanStream for WorkerStream {
    type Error = Error;

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>, Self::Error> {
        // Match the parallel engine's cooperative batch boundary. The stream
        // wrapper checks PostgreSQL interrupts before and immediately after
        // this synchronous call, and the worker runtime's `RunWatch` observes
        // leader `Shutdown` / `Abort` between polled batches; no cancellation
        // check belongs on the per-row/per-datum path.
        let schema = self.schema.as_ref();
        let field_ids: &[i32] = &self.field_ids;
        Ok(self.batches.next_batch(|predicate| {
            Ok(IcebergRuntimePredicateTranslator::new(schema, field_ids)
                .translate(predicate)?
                .into_predicate())
        })?)
    }
}
