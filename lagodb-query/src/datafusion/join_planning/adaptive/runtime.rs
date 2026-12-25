//! Shared run-time `HashJoinExec`, `CollectLeft` staging, and `Partitioned`
//! dynamic-filter cancellation state machine.

use std::fmt::{self, Debug, Formatter};
use std::pin::Pin;
use std::result::Result as StdResult;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion::execution::{
    RecordBatchStream, SendableRecordBatchStream, SpillFile, TaskContext,
};
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, SpillMetrics};
use datafusion::physical_plan::{
    EmptyRecordBatchStream, ExecutionPlan, SpillManager,
};
use futures::future::{BoxFuture, Shared};
use futures::{FutureExt, Stream, TryStreamExt};

use super::super::probe_bound::ProbeBoundExec;
use super::super::staged_build::{StagedBuild, StagedInput};
use super::AdaptiveHashJoinExec;
use crate::datafusion::physical_plan::StagedInputExec;
use crate::datafusion::table_scan::{BuildKeys, PublishedBuildKeys};

type SharedError = Arc<DataFusionError>;
type SharedResult<T> = StdResult<T, SharedError>;
pub(super) type CollectLeftFuture =
    Shared<BoxFuture<'static, SharedResult<Arc<CollectLeftBuild>>>>;

/// Shared run-time state of one [`AdaptiveHashJoinExec`] execution.
pub(super) struct SharedJoinRuntime {
    planned_join: Arc<dyn ExecutionPlan>,
    shared_join: HashJoinExec,
    build_slots: Arc<StagedInputExec>,
    probe_slots: Arc<StagedInputExec>,
    collect_left: OnceLock<SharedResult<CollectLeftFuture>>,
}

impl Debug for SharedJoinRuntime {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("SharedJoinRuntime")
    }
}

impl SharedJoinRuntime {
    pub(super) fn try_new(planned_join: Arc<dyn ExecutionPlan>) -> Result<Arc<Self>> {
        let join = AdaptiveHashJoinExec::hash_join(&planned_join);
        let build_slots = Arc::new(StagedInputExec::partitioned(join.left()));
        let probe_slots = Arc::new(StagedInputExec::partitioned(join.right()));
        let shared_join = join
            .builder()
            .with_new_children(vec![
                Arc::clone(&build_slots) as Arc<dyn ExecutionPlan>,
                Arc::clone(&probe_slots) as Arc<dyn ExecutionPlan>,
            ])?
            .build()?;
        Ok(Arc::new(Self {
            planned_join,
            shared_join,
            build_slots,
            probe_slots,
            collect_left: OnceLock::new(),
        }))
    }

    fn planned_join(&self) -> &HashJoinExec {
        AdaptiveHashJoinExec::hash_join(&self.planned_join)
    }

    pub(super) fn partition_guard(
        self: &Arc<Self>,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> BuildReportGuard {
        BuildReportGuard {
            runtime: Arc::clone(self),
            partition,
            context,
            armed: true,
        }
    }

    /// Hand staged `Partitioned` inputs to the shared `HashJoinExec`, disarming
    /// `guard` once `HashJoinStream`'s own `BuildReportHandle` takes ownership.
    pub(super) fn execute_partitioned(
        &self,
        partition: usize,
        build: StagedBuild,
        probe: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
        mut guard: BuildReportGuard,
    ) -> Result<SendableRecordBatchStream> {
        // Before the shared join takes the build. A probe scan that starts before
        // the last partition reports reads unfiltered until then.
        ProbeBoundExec::report_build(self.planned_join(), &build)?;
        self.build_slots.put(partition, build.into_stream())?;
        self.probe_slots.put(partition, probe)?;
        guard.disarm();
        self.shared_join.execute(partition, Arc::clone(context))
    }

    /// Report `partition` of a `Partitioned` join as `CanceledUnknown` on the
    /// shared `SharedBuildAccumulator` by opening and immediately dropping an
    /// unpolled `HashJoinStream` over non-pollable placeholder streams.
    pub(super) fn cancel_partition(
        &self,
        partition: usize,
        context: &Arc<TaskContext>,
    ) -> Result<()> {
        debug_assert_eq!(
            self.shared_join.partition_mode(),
            &PartitionMode::Partitioned,
            "CollectLeft dynamic filters must never use partition cancellation",
        );
        ProbeBoundExec::report_unknown(self.planned_join());
        self.build_slots.put(
            partition,
            Box::pin(UnpolledPlaceholderStream::new(
                self.shared_join.left().schema(),
            )),
        )?;
        self.probe_slots.put(
            partition,
            Box::pin(UnpolledPlaceholderStream::new(
                self.shared_join.right().schema(),
            )),
        )?;
        let stream = self.shared_join.execute(partition, Arc::clone(context))?;
        drop(stream);
        Ok(())
    }

    /// Open `CollectLeft`'s single build stream once on the first partition call
    /// and return a cloneable shared future that stages (and, on multi-partition
    /// overflow, spills) that build input exactly once.
    pub(super) fn prepare_collect_left(
        &self,
        context: &Arc<TaskContext>,
        metrics: &ExecutionPlanMetricsSet,
        hash_memory_bytes: usize,
        output_partitions: usize,
    ) -> Result<CollectLeftFuture> {
        let initialized = self.collect_left.get_or_init(|| {
            let build = self
                .planned_join()
                .left()
                .execute(0, Arc::clone(context))
                .map_err(Arc::new)?;
            let staging = CollectLeftStaging {
                planned_join: Arc::clone(&self.planned_join),
                build_slots: Arc::clone(&self.build_slots),
                build_keys: PublishedBuildKeys::of(context).map_err(Arc::new)?,
            };
            let context = Arc::clone(context);
            let metrics = metrics.clone();
            let future = async move {
                staging
                    .stage(
                        build,
                        context,
                        metrics,
                        hash_memory_bytes,
                        output_partitions,
                    )
                    .await
                    .map(Arc::new)
                    .map_err(Arc::new)
            };
            Ok(future.boxed().shared())
        });
        initialized.clone().map_err(DataFusionError::Shared)
    }

    /// Probe the shared `HashJoinExec(CollectLeft)` after `CollectLeftBuild::Fits`
    /// deposited the staged build into `build_slots[0]`.
    pub(super) fn execute_collect_left_probe(
        &self,
        partition: usize,
        probe: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.probe_slots.put(partition, probe)?;
        self.shared_join.execute(partition, Arc::clone(context))
    }
}

/// What the shared `CollectLeft` future needs to stage the build.
///
/// The future owns these instead of the [`SharedJoinRuntime`]: the runtime
/// keeps the future in `collect_left`, so a future holding the runtime would
/// keep both, with the open build stream and its `TaskContext`, alive forever
/// whenever no partition drives it to completion, as when an enclosing join
/// with an empty build never polls this join's output.
struct CollectLeftStaging {
    planned_join: Arc<dyn ExecutionPlan>,
    build_slots: Arc<StagedInputExec>,
    build_keys: Arc<PublishedBuildKeys>,
}

/// The one build key column a join can publish, and the expression ID of the
/// dynamic filter that tests it.
struct FilteredKey {
    filter: u64,
    column: usize,
}

impl CollectLeftStaging {
    async fn stage(
        self,
        build: SendableRecordBatchStream,
        context: Arc<TaskContext>,
        metrics: ExecutionPlanMetricsSet,
        hash_memory_bytes: usize,
        output_partitions: usize,
    ) -> Result<CollectLeftBuild> {
        let reservation = MemoryConsumer::new("AdaptiveHashJoinBuild[0]")
            .register(context.memory_pool());
        let staged =
            match StagedBuild::stage(reservation, hash_memory_bytes, build).await {
                Ok(staged) => staged,
                Err(error) => {
                    self.mark_dynamic_filters_complete();
                    return Err(error);
                }
            };
        match staged {
            StagedInput::Fits(staged_build) => {
                // Before the shared join reads the build, and so before it
                // completes the filter the keys belong to.
                self.publish_build_keys(&staged_build, context.memory_pool())?;
                ProbeBoundExec::report_build(self.planned_join(), &staged_build)?;
                self.build_slots.put(0, staged_build.into_stream())?;
                Ok(CollectLeftBuild::Fits)
            }
            StagedInput::Overflows(mut full_build) => {
                self.mark_dynamic_filters_complete();
                if output_partitions == 1 {
                    return Ok(CollectLeftBuild::SinglePartitionOverflow(
                        Mutex::new(Some(full_build)),
                    ));
                }
                let spill_manager = SpillManager::new(
                    context.runtime_env(),
                    SpillMetrics::new(&metrics, 0),
                    full_build.schema(),
                )
                .with_compression_type(context.session_config().spill_compression());
                let mut writer = spill_manager
                    .create_in_progress_file("AdaptiveCollectLeftBuild")?;
                while let Some(batch) = full_build.try_next().await? {
                    writer.append_batch(&batch)?;
                }
                let file = writer.finish()?;
                Ok(CollectLeftBuild::Spilled {
                    spill_manager,
                    file,
                })
            }
        }
    }

    /// Publish the build's keys for the scans the join's filter reaches, when
    /// the limit has room for them beside the hash table.
    fn publish_build_keys(
        &self,
        build: &StagedBuild,
        memory_pool: &Arc<dyn MemoryPool>,
    ) -> Result<()> {
        let Some(FilteredKey { filter, column }) = self.filtered_key() else {
            return Ok(());
        };
        if let Some(keys) = BuildKeys::try_new(
            build.column(column).cloned().collect(),
            build.index_bytes()?,
            build.spare_bytes(),
            memory_pool,
        ) {
            self.build_keys.publish(filter, keys);
        }
        Ok(())
    }

    /// The join's key, if it is one pair of plain columns that a dynamic filter
    /// tests, of a type [`BuildKeys`] holds. A scan tests no bitmap of a
    /// computed probe key, and a computed build key would be evaluated here a
    /// second time.
    fn filtered_key(&self) -> Option<FilteredKey> {
        let join = self.planned_join();
        let [(build_key, probe_key)] = join.on() else {
            return None;
        };
        let column = build_key.downcast_ref::<Column>()?.index();
        probe_key.downcast_ref::<Column>()?;
        if !BuildKeys::supports(join.left().schema().field(column).data_type()) {
            return None;
        }
        let filter = join
            .dynamic_expressions_produced()
            .first()?
            .expression_id()?;
        Some(FilteredKey { filter, column })
    }

    fn planned_join(&self) -> &HashJoinExec {
        AdaptiveHashJoinExec::hash_join(&self.planned_join)
    }

    fn mark_dynamic_filters_complete(&self) {
        for expression in self.planned_join.dynamic_expressions_produced() {
            if let Some(filter) =
                expression.downcast_ref::<DynamicFilterPhysicalExpr>()
            {
                filter.mark_complete();
            }
        }
        ProbeBoundExec::report_unknown(self.planned_join());
    }
}

/// Shared outcome of staging a `CollectLeft` build input.
pub(super) enum CollectLeftBuild {
    /// Build fit in `hash_mem` and sits in `build_slots[0]` for the shared join.
    Fits,
    /// Single-partition `CollectLeft` overflowed; partition 0 reads directly.
    SinglePartitionOverflow(Mutex<Option<SendableRecordBatchStream>>),
    /// Multi-partition `CollectLeft` overflowed; every output partition opens an
    /// independent reader over the shared spill file.
    Spilled {
        spill_manager: SpillManager,
        file: Option<Arc<dyn SpillFile>>,
    },
}

impl CollectLeftBuild {
    pub(super) fn open_fallback_stream(&self) -> Result<SendableRecordBatchStream> {
        match self {
            Self::Fits => Err(DataFusionError::Internal(
                "in-memory CollectLeft build has no fallback stream".to_owned(),
            )),
            Self::SinglePartitionOverflow(stream) => stream
                .lock()
                .expect("no code panics while taking CollectLeft overflow stream")
                .take()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "single-partition CollectLeft overflow stream taken twice"
                            .to_owned(),
                    )
                }),
            Self::Spilled {
                spill_manager,
                file: Some(file),
            } => {
                spill_manager.read_spill_as_stream_unbuffered(Arc::clone(file), None)
            }
            Self::Spilled {
                spill_manager,
                file: None,
            } => Ok(Box::pin(EmptyRecordBatchStream::new(Arc::clone(
                spill_manager.schema(),
            )))),
        }
    }
}

/// Ensures a `Partitioned` partition either hands off to the shared
/// `HashJoinExec` or reports `CanceledUnknown` on error, early drop, or unpolled
/// stream cancellation.
pub(super) struct BuildReportGuard {
    runtime: Arc<SharedJoinRuntime>,
    partition: usize,
    context: Arc<TaskContext>,
    armed: bool,
}

impl BuildReportGuard {
    pub(super) fn cancel(mut self) -> Result<()> {
        if self.armed {
            self.armed = false;
            self.runtime
                .cancel_partition(self.partition, &self.context)?;
        }
        Ok(())
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for BuildReportGuard {
    fn drop(&mut self) {
        if self.armed {
            self.armed = false;
            let _ = self.runtime.cancel_partition(self.partition, &self.context);
        }
    }
}

/// Placeholder deposited only by [`SharedJoinRuntime::cancel_partition`].
/// Polling it would cause `HashJoinExec` to mistake a canceled partition for an
/// empty build and drop probe rows, so polling fails loudly instead.
struct UnpolledPlaceholderStream {
    schema: SchemaRef,
}

impl UnpolledPlaceholderStream {
    const fn new(schema: SchemaRef) -> Self {
        Self { schema }
    }
}

impl Stream for UnpolledPlaceholderStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        self: Pin<&mut Self>,
        _context: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        Poll::Ready(Some(Err(DataFusionError::Internal(
            "canceled hash-join placeholder stream must never be polled".to_owned(),
        ))))
    }
}

impl RecordBatchStream for UnpolledPlaceholderStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}
