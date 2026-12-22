//! Lazy worker-local stream for one parallel table-scan partition.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::SchemaRef;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::physical_plan::RecordBatchStream;
use futures::Stream;
use lagodb_core::runtime_api::SourceWorkId;

use super::super::host::{ParallelInterrupt, ParallelWorkerHost};
use super::super::scan_metrics::ParallelScanMetrics;
use super::ParallelTableScanExec;
use crate::datafusion::error::QueryExecutionError;
use crate::datafusion::scan_callbacks::{
    WorkerProviderStreamReader, WorkerTableScanSource,
};
use crate::datafusion::table_scan::{
    ActiveWorkerRuntimeFilters, BatchFilterRefresh, RuntimeFilterSet,
    WorkerFilterActivation,
};

pub(super) struct ParallelTableScanStream {
    schema: SchemaRef,
    work_ids: Arc<[SourceWorkId]>,
    maximum_batch_rows: u64,
    // Field order drops the provider reader before runtime filter owners and
    // the worker source handle.
    reader: Option<WorkerProviderStreamReader>,
    runtime_filters: Option<ActiveWorkerRuntimeFilters>,
    pending_filters: Option<RuntimeFilterSet>,
    source: Arc<WorkerTableScanSource>,
    host: Arc<dyn ParallelWorkerHost>,
    memory_pool: Arc<dyn MemoryPool>,
    finished: bool,
    metrics: Option<ParallelScanMetrics>,
}

impl ParallelTableScanStream {
    pub(super) fn new(
        plan: &ParallelTableScanExec,
        work_ids: Arc<[SourceWorkId]>,
        source: Arc<WorkerTableScanSource>,
        host: Arc<dyn ParallelWorkerHost>,
        memory_pool: Arc<dyn MemoryPool>,
    ) -> Self {
        Self {
            schema: Arc::clone(&plan.schema),
            work_ids,
            maximum_batch_rows: plan.maximum_batch_rows,
            reader: None,
            runtime_filters: None,
            pending_filters: Some(plan.runtime_filters.clone()),
            source,
            host,
            memory_pool,
            finished: false,
            metrics: plan.scan_metrics.clone(),
        }
    }

    /// Opens the provider stream on the first poll unless a completed dynamic
    /// filter, or the first snapshot of an evolving one, already resolved to
    /// constant `false`/`null` (`Ok(false)`).
    fn open_if_needed(&mut self) -> Result<bool> {
        if self.reader.is_some() {
            return Ok(true);
        }
        let counters = self
            .metrics
            .as_ref()
            .map(ParallelScanMetrics::row_filter_counters);
        let (filters, open_predicate) = match self
            .pending_filters
            .take()
            .expect("a lazy parallel table scan opens exactly once")
            .activate_worker(&self.schema, &self.memory_pool, counters)?
        {
            WorkerFilterActivation::Empty => {
                self.finished = true;
                return Ok(false);
            }
            WorkerFilterActivation::Active {
                filters,
                open_predicate,
            } => (filters, open_predicate),
        };
        let row_filters = filters.collect_row_filter_abis();
        let mut reader = self
            .source
            .open_stream(
                &self.work_ids,
                self.maximum_batch_rows,
                open_predicate.as_deref(),
                filters.evolving_predicate(),
                &row_filters,
            )
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        if reader.schema() != self.schema {
            let primary = DataFusionError::Execution(
                "parallel table-scan Arrow C Stream schema differs from its planned schema"
                    .to_owned(),
            );
            return Err(match reader.close() {
                Ok(()) => primary,
                Err(cleanup) => primary.context(format!(
                    "parallel source stream release also failed: {cleanup}",
                )),
            });
        }
        self.reader = Some(reader);
        self.runtime_filters = Some(filters);
        Ok(true)
    }

    fn close_reader_with_error(
        &mut self,
        primary: DataFusionError,
    ) -> DataFusionError {
        match self.reader.as_mut().map(WorkerProviderStreamReader::close) {
            None | Some(Ok(())) => primary,
            Some(Err(cleanup)) => primary.context(format!(
                "parallel source stream release also failed: {cleanup}",
            )),
        }
    }

    /// Ends the stream on a cancel or terminate. Any other pending interrupt,
    /// such as a ProcSignalBarrier, is serviced by the reactor once the poll
    /// returns, and the scan goes on.
    fn poll_cancellation(&mut self) -> Option<Poll<Option<Result<RecordBatch>>>> {
        if self.host.interrupt() == ParallelInterrupt::Abort {
            self.finished = true;
            let error =
                self.close_reader_with_error(QueryExecutionError::interrupted());
            return Some(Poll::Ready(Some(Err(error))));
        }
        None
    }
}

impl Stream for ParallelTableScanStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        _context: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        if self.finished {
            return Poll::Ready(None);
        }
        if let Some(cancelled) = self.poll_cancellation() {
            return cancelled;
        }
        match self.open_if_needed() {
            Ok(true) => {}
            Ok(false) => return Poll::Ready(None),
            Err(error) => {
                if let Some(cancelled) = self.poll_cancellation() {
                    return cancelled;
                }
                self.finished = true;
                return Poll::Ready(Some(Err(error)));
            }
        }
        if let Some(filters) = &mut self.runtime_filters {
            match filters.refresh() {
                Ok(BatchFilterRefresh::Retain) => {}
                Ok(BatchFilterRefresh::Empty) => {
                    self.finished = true;
                    if let Some(Err(cleanup)) =
                        self.reader.as_mut().map(WorkerProviderStreamReader::close)
                    {
                        return Poll::Ready(Some(Err(DataFusionError::External(
                            Box::new(cleanup),
                        ))));
                    }
                    return Poll::Ready(None);
                }
                Err(error) => {
                    self.finished = true;
                    let error = self.close_reader_with_error(error);
                    return Poll::Ready(Some(Err(error)));
                }
            }
        }
        let next = self
            .reader
            .as_mut()
            .expect("an open parallel table scan has a provider reader")
            .next();
        if let Some(cancelled) = self.poll_cancellation() {
            return cancelled;
        }
        if let Some(Err(error)) = next {
            self.finished = true;
            let primary = DataFusionError::ArrowError(Box::new(error), None);
            let error = self.close_reader_with_error(primary);
            return Poll::Ready(Some(Err(error)));
        }
        match next {
            Some(Ok(batch)) => {
                if let Some(metrics) = &self.metrics {
                    metrics.record(&batch);
                }
                let Some(filters) = &self.runtime_filters else {
                    return Poll::Ready(Some(Ok(batch)));
                };
                let input_rows = batch.num_rows();
                match filters.apply(batch) {
                    Ok(filtered) => {
                        if let Some(metrics) = &self.metrics
                            && filters.has_batch_predicate()
                        {
                            metrics.record_dynamic_filter(
                                input_rows,
                                filtered.num_rows(),
                            );
                        }
                        Poll::Ready(Some(Ok(filtered)))
                    }
                    Err(error) => {
                        self.finished = true;
                        let error = self.close_reader_with_error(error);
                        Poll::Ready(Some(Err(error)))
                    }
                }
            }
            Some(Err(_)) => unreachable!("reader errors return above"),
            None => {
                self.finished = true;
                Poll::Ready(None)
            }
        }
    }
}

impl RecordBatchStream for ParallelTableScanStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}
