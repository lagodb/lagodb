//! What a parallel run's synchronous sources need from the participant that
//! executes them: its reactor's latch service.
//!
//! A table scan and a CTE scan produce every batch on the backend thread
//! without a Tokio resource, so neither ever returns `Pending` by itself. On a
//! participant's current-thread runtime such a task keeps the thread for as
//! long as its consumer polls it, and the transport tasks of the same process
//! (a broadcast send, a shuffle write, a dynamic-filter report) wait behind it.
//! DataFusion leaves the scheduling points of such a source to the source
//! (`datafusion::physical_plan::coop`).

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::RecordBatchStream;
use futures::{Stream, StreamExt};

use super::transport::ReactorService;

/// Installed in every task session of a participant once its run is attached
/// to the participant's reactor. A session can outlive the attachment: the
/// leader's run releases its transport, detaching the run, before its session.
/// Once detached, the waker set is inactive and `serve` does nothing.
pub(in crate::datafusion) struct ParallelSourceContext {
    service: ReactorService,
}

impl ParallelSourceContext {
    pub(super) const fn new(service: ReactorService) -> Self {
        Self { service }
    }

    /// The context of the run executing `context`'s task.
    pub(super) fn of(context: &TaskContext) -> Result<Arc<Self>> {
        context
            .session_config()
            .get_extension::<Self>()
            .ok_or_else(|| {
                DataFusionError::Internal(
                    "a parallel source executed outside an attached run".to_owned(),
                )
            })
    }

    /// `source` with one scheduling point after every batch it produces.
    pub(super) fn schedule<S>(&self, source: S) -> SendableRecordBatchStream
    where
        S: RecordBatchStream + Unpin + Send + 'static,
    {
        Box::pin(ServicedSourceStream {
            source,
            service: self.service.clone(),
            yield_next: false,
        })
    }
}

/// A synchronous source that gives the thread back after every batch.
///
/// The next poll first hands a latch peers set meanwhile to the run's wakers,
/// then returns `Pending` once with its own task rescheduled, which gives the
/// transport tasks the latch woke a chance to run. It is a chance, not an
/// order: the current-thread scheduler runs spawned tasks from its local
/// queue, while `RunWatch`, a branch of the `block_on` root future, is polled
/// only between batches of up to `event_interval` tasks. A later run only
/// delays a transport task or `RunWatch`, never changes a result. A yield per
/// batch rather than per Tokio budget: the budget lets a task produce 128
/// batches between two yields, which at the engine batch size keeps a
/// broadcast or filter report of the same process waiting for most of a scan.
struct ServicedSourceStream<S> {
    source: S,
    service: ReactorService,
    yield_next: bool,
}

impl<S> Stream for ServicedSourceStream<S>
where
    S: RecordBatchStream + Unpin,
{
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        if self.yield_next {
            self.yield_next = false;
            self.service.serve();
            context.waker().wake_by_ref();
            return Poll::Pending;
        }
        let next = ready!(self.source.poll_next_unpin(context));
        self.yield_next = matches!(next, Some(Ok(_)));
        Poll::Ready(next)
    }
}

impl<S> RecordBatchStream for ServicedSourceStream<S>
where
    S: RecordBatchStream + Unpin,
{
    fn schema(&self) -> SchemaRef {
        self.source.schema()
    }
}
