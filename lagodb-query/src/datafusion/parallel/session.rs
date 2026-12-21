//! Session configuration for leader planning and per-task worker execution.
//!
//! The leader plans on one session per statement; a worker builds one per task.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::execution::context::SessionContext;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion_distributed::{
    DesiredTaskCountEvent, DistributedConfig, DistributedExt, SessionStateBuilderExt,
};

use super::codec::LagoPhysicalCodec;
use super::cte::CteScanExec;
use super::scan_exec::ParallelTableScanExec;
use super::source_context::ParallelSourceContext;
use super::transport::{
    ParallelChannelResolver, ParallelWorkerResolver, StreamContext,
};
use crate::datafusion::memory::QueryExecutionLimits;
use crate::datafusion::session_rules::QuerySessionRules;
use crate::plan::QueryFragment;

pub(in crate::datafusion) struct ParallelSession;

impl ParallelSession {
    /// The leader's session for one statement: distributed options, planning
    /// resolvers and the leader's codec.
    pub(in crate::datafusion) fn build(
        environment: Arc<RuntimeEnv>,
        limits: QueryExecutionLimits,
        worker_cap: usize,
        collect_metrics: bool,
        fragment: &QueryFragment,
    ) -> Result<SessionContext> {
        let mut config = limits.session_config(worker_cap);
        // Broadcast selection follows PostgreSQL's `hash_mem` byte budget; the
        // row threshold stays at zero so inputs without byte-width statistics
        // are not broadcast on a low row count alone.
        let optimizer = &mut config.options_mut().optimizer;
        optimizer.hash_join_single_partition_threshold = limits.hash_memory_bytes();
        optimizer.hash_join_single_partition_threshold_rows = 0;
        optimizer.enable_join_dynamic_filter_pushdown = true;
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(environment)
            .with_default_features()
            // The default static task count is required: only static planning
            // moves a parallel scan out of the head stage. A dynamic task count
            // can leave it there, and the leader would then execute its own
            // scan, which holds no source work.
            .with_distributed_option_extension(DistributedConfig::default())
            .with_distributed_worker_resolver(ParallelWorkerResolver::planning(
                worker_cap as u32,
            ))
            .with_distributed_desired_task_count_handler(
                ParallelTableScanExec::desired_task_count,
            )
            // Any other leaf, such as the PlaceholderRowExec of an empty
            // ungrouped aggregate, has no task variants: every task of its
            // stage would emit its rows, so it keeps upstream's single task.
            .with_distributed_desired_task_count_handler(
                move |event: DesiredTaskCountEvent<'_>| {
                    CteScanExec::desired_task_count(event, worker_cap)
                },
            )
            .with_distributed_scale_up_leaf_node_handler(
                ParallelTableScanExec::scale_up,
            )
            .with_distributed_scale_up_leaf_node_handler(CteScanExec::scale_up)
            .with_distributed_user_codec(LagoPhysicalCodec::leader())
            .with_distributed_metrics_collection(collect_metrics)?
            // Scan counters carry ScanId as a metric label, which DSD's
            // worker-side aggregate_by_name drops, so merge per-partition
            // metrics on the leader instead.
            .with_distributed_aggregate_metrics_on_workers_before_collection(false)?
            .with_distributed_broadcast_joins(true)?
            // The rings live in this machine's memory, so compression would only
            // burn CPU on both ends.
            .with_distributed_compression(None)?
            .with_distributed_remote_dynamic_filters(true)?
            .with_query_planner(QuerySessionRules::query_planner())
            .with_distributed_planner()
            .build();
        Ok(SessionContext::new_with_state(
            QuerySessionRules::new(fragment, limits).apply(state),
        ))
    }

    /// Installs the transport's resolvers for one run, so the router addresses
    /// only the workers PostgreSQL attached, and the run's source context for
    /// a CTE scan the head stage keeps on the leader.
    pub(in crate::datafusion) fn attach(
        session: SessionContext,
        streams: StreamContext,
        this_proc: u32,
        source_context: ParallelSourceContext,
    ) -> SessionContext {
        let mut state = session
            .state()
            .with_distributed_worker_resolver(ParallelWorkerResolver::attached(
                streams.region().workers(),
            ))
            .with_distributed_channel_resolver(ParallelChannelResolver::new(
                streams, this_proc,
            ));
        state.config_mut().set_extension(Arc::new(source_context));
        SessionContext::new_with_state(state)
    }
}
