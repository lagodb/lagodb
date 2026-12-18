//! Run-local serial and worker Arrow streams for query-offload scans.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use iceberg_lite::arrow::ExternalRowFilter;
use iceberg_lite::expr::Predicate;
use iceberg_lite::scan::{
    ArrowRecordBatchIterator, FileScanTask, SharedTaskArrowReader,
};
use lagodb_arrow::scan::{
    RuntimePredicateUpdate, ScanStreamOptions, TableScanStream,
};

use crate::scan::ScanError;

use super::error::Error;
use super::row_filter::IcebergScanRowFilter;
use super::scan::{ColumnarScan, PlannedTasks, StatementScan};

enum BatchCursor {
    Pending,
    OpenAll(ArrowRecordBatchIterator),
    OpenTask(ArrowRecordBatchIterator),
    Finished,
}

enum ReaderMode {
    Static {
        tasks: Arc<[FileScanTask]>,
        row_filter: Option<Predicate>,
        external_row_filters: Vec<Arc<dyn ExternalRowFilter>>,
    },
    Evolving(SharedTaskArrowReader),
}

pub(super) struct ScanStream {
    schema: SchemaRef,
    bound: Arc<StatementScan>,
    options: ScanStreamOptions,
    batch_size: usize,
    reader: ReaderMode,
    predicate_generation: u64,
    cursor: BatchCursor,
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
        let reader = if options.has_evolving_predicate() {
            ReaderMode::Evolving(
                bound
                    .shared_task_reader(
                        tasks,
                        batch_size,
                        row_filter,
                        external_row_filters,
                    )
                    .map_err(ScanError::from)?,
            )
        } else {
            ReaderMode::Static {
                tasks,
                row_filter,
                external_row_filters,
            }
        };
        Ok(Self {
            schema,
            bound,
            options,
            batch_size,
            reader,
            predicate_generation: 0,
            cursor: BatchCursor::Pending,
        })
    }

    fn next_scan_batch(&mut self) -> Result<Option<RecordBatch>, ScanError> {
        loop {
            self.open_if_needed()?;
            let next = match &mut self.cursor {
                BatchCursor::OpenAll(cursor) | BatchCursor::OpenTask(cursor) => {
                    cursor.next()
                }
                BatchCursor::Finished => return Ok(None),
                BatchCursor::Pending => {
                    unreachable!("open_if_needed resolves the pending state")
                }
            };
            match next {
                Some(Ok(batch)) => return Ok(Some(batch)),
                Some(Err(error)) => {
                    self.cursor = BatchCursor::Finished;
                    return Err(error.into());
                }
                None if matches!(&self.cursor, BatchCursor::OpenTask(_)) => {
                    self.cursor = BatchCursor::Pending;
                }
                None => {
                    self.cursor = BatchCursor::Finished;
                    return Ok(None);
                }
            }
        }
    }

    fn open_all(&mut self) -> Result<(), ScanError> {
        let ReaderMode::Static {
            tasks,
            row_filter,
            external_row_filters,
        } = &self.reader
        else {
            unreachable!("static cursor opening requires the static reader mode")
        };
        let cursor = self.bound.open_batches(
            Arc::clone(tasks),
            row_filter.clone(),
            self.batch_size,
            external_row_filters.clone(),
        )?;
        self.cursor = BatchCursor::OpenAll(cursor);
        Ok(())
    }

    fn open_next_task(&mut self) -> Result<(), ScanError> {
        let ReaderMode::Evolving(reader) = &mut self.reader else {
            unreachable!("task cursor opening requires the evolving reader mode")
        };
        if let Some(update) = self
            .options
            .runtime_predicate_update(self.predicate_generation)?
        {
            let generation = update.generation();
            let evolving = match update {
                RuntimePredicateUpdate::Replace { predicate, .. } => {
                    self.bound.negotiate_predicate(&predicate)?.into_predicate()
                }
                RuntimePredicateUpdate::Clear { .. } => None,
            };
            reader.replace_supplemental_filter(evolving)?;
            self.predicate_generation = generation;
        }
        let cursor = match reader.read_next_task() {
            Ok(Some(cursor)) => cursor,
            Ok(None) => {
                self.cursor = BatchCursor::Finished;
                return Ok(());
            }
            Err(error) => {
                self.cursor = BatchCursor::Finished;
                return Err(error.into());
            }
        };
        self.cursor = BatchCursor::OpenTask(cursor);
        Ok(())
    }

    fn open_if_needed(&mut self) -> Result<(), ScanError> {
        if !matches!(&self.cursor, BatchCursor::Pending) {
            return Ok(());
        }
        if matches!(&self.reader, ReaderMode::Evolving(_)) {
            self.open_next_task()
        } else {
            self.open_all()
        }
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
    batches: ArrowRecordBatchIterator,
}

impl WorkerStream {
    pub(super) fn new(schema: SchemaRef, batches: ArrowRecordBatchIterator) -> Self {
        Self { schema, batches }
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
        self.batches
            .next()
            .transpose()
            .map_err(|error| ScanError::from(error).into())
    }
}
