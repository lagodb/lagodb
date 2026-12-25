//! Query participant memory and spill policy.

use std::sync::Arc;

use arrow_schema::DataType;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::context::SessionConfig;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryPool, PeakRecordingPool,
};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, SortMergeJoinExec,
};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::partitioned_topk::PartitionedTopKExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};

use crate::{ExecutionProfile, HashJoinFallback};

use super::error::QueryExecutionError;
use super::join_planning::{AdaptiveHashJoinExec, JoinMemoryPolicy};
use super::physical_plan::SerialCteExec;
use super::spill::PgTempFileFactory;
use admission_pool::{REPLAY_KEY_BYTES, SpillAdmissionPool};

mod admission_pool;
mod worker;

pub(in crate::datafusion) use worker::{ParticipantMemoryRecorder, TaskMemoryPool};

/// DataFusion's default merge reservation, kept as the ceiling for larger
/// `work_mem`.
const MAXIMUM_SORT_MERGE_RESERVATION: usize = 10 * 1024 * 1024;

pub(super) struct RuntimeResources {
    pub(super) environment: Arc<RuntimeEnv>,
    pub(super) memory: Arc<PeakRecordingPool>,
}

/// What one plan may reserve.
#[derive(Debug, Clone, Copy, Default)]
struct PlanMemoryBudget {
    pool_bytes: usize,
    /// What the string view group keys of an aggregate may hold beyond its share
    /// while it combines the groups it spilled: [`REPLAY_KEY_BYTES`] for each
    /// key of the aggregate with the most. The pool does not know which node a
    /// consumer belongs to, so the plan's other aggregates get as much.
    replay_key_bytes: usize,
}

impl PlanMemoryBudget {
    /// The budget for plans that run one after another.
    fn max(self, other: Self) -> Self {
        Self {
            pool_bytes: self.pool_bytes.max(other.pool_bytes),
            replay_key_bytes: self.replay_key_bytes.max(other.replay_key_bytes),
        }
    }
}

/// PostgreSQL operation budgets and scan batch shape for one query execution.
///
/// Every executable plan or worker fragment gets its own pool. With spilling
/// enabled it is a [`SpillAdmissionPool`] over `FairSpillPool`: the plan-wide
/// total is fixed, so an operator's share is not a hard per-operator limit, and
/// verified non-spilling consumers overflow into an isolated overdraft ledger
/// rather than starving sibling spillers. Without spilling the pool is a
/// `GreedyMemoryPool` limited to `usize::MAX`, because DataFusion picks a
/// different aggregate stream for a pool reporting `MemoryLimit::Infinite`.
#[derive(Debug, Clone, Copy)]
pub struct QueryExecutionLimits {
    work_mem_bytes: usize,
    hash_memory_bytes: usize,
    execution: ExecutionProfile,
    spill_enabled: bool,
    hash_join_fallback: HashJoinFallback,
}

impl QueryExecutionLimits {
    pub fn try_new(
        work_mem_bytes: usize,
        hash_memory_bytes: usize,
        execution: ExecutionProfile,
        spill_enabled: bool,
        hash_join_fallback: HashJoinFallback,
    ) -> Result<Self, QueryExecutionError> {
        if work_mem_bytes == 0 || hash_memory_bytes == 0 {
            return Err(QueryExecutionError::InvalidLimits);
        }
        Ok(Self::restore(
            work_mem_bytes,
            hash_memory_bytes,
            execution,
            spill_enabled,
            hash_join_fallback,
        ))
    }

    /// Rebuild limits from a validated instance, such as the leader limits
    /// carried to a parallel worker.
    pub(in crate::datafusion) const fn restore(
        work_mem_bytes: usize,
        hash_memory_bytes: usize,
        execution: ExecutionProfile,
        spill_enabled: bool,
        hash_join_fallback: HashJoinFallback,
    ) -> Self {
        Self {
            work_mem_bytes,
            hash_memory_bytes,
            execution,
            spill_enabled,
            hash_join_fallback,
        }
    }

    #[inline]
    pub(super) const fn maximum_batch_rows(self) -> usize {
        self.execution.maximum_batch_rows().get()
    }

    pub(super) const fn work_mem_bytes(self) -> usize {
        self.work_mem_bytes
    }

    pub(super) const fn hash_memory_bytes(self) -> usize {
        self.hash_memory_bytes
    }

    pub(super) const fn spill_enabled(self) -> bool {
        self.spill_enabled
    }

    pub(super) const fn hash_join_fallback(self) -> HashJoinFallback {
        self.hash_join_fallback
    }

    pub(super) const fn join_policy(self) -> JoinMemoryPolicy {
        JoinMemoryPolicy {
            hash_memory_bytes: self.hash_memory_bytes,
            work_mem_bytes: self.work_mem_bytes,
            fallback: self.hash_join_fallback,
        }
    }

    fn sort_merge_reservation_bytes(self) -> usize {
        (self.work_mem_bytes / 4).min(MAXIMUM_SORT_MERGE_RESERVATION)
    }

    /// Session settings shared by leader planning and worker tasks; Sort reads
    /// its merge reservation from the session.
    pub(super) fn session_config(self, target_partitions: usize) -> SessionConfig {
        self.apply_session_policy(SessionConfig::new(), target_partitions)
    }

    /// Applies PostgreSQL's execution policy to a config that already carries
    /// the session's own options.
    pub(super) fn apply_session_policy(
        self,
        config: SessionConfig,
        target_partitions: usize,
    ) -> SessionConfig {
        let mut config = config
            .with_target_partitions(target_partitions)
            .with_batch_size(self.maximum_batch_rows());
        if self.spill_enabled {
            // Spill files stay uncompressed, DataFusion's default, because
            // compression slows down most spills. DataFusion 56 charges a batch
            // of string views read back for the string bytes of its whole IPC
            // message (`get_sliced_size`), so an aggregate may merge fewer runs
            // at a time, and splitting a run need not make it smaller. A
            // compressed message mostly avoids this; `SpillAdmissionPool` admits
            // two runs of an aggregate's merge whatever they are charged. Recheck
            // on every DataFusion upgrade.
            config = config.with_sort_spill_reservation_bytes(
                self.sort_merge_reservation_bytes(),
            );
        }
        config
    }

    /// Bounded environment used only while constructing a physical plan.
    pub(super) fn planning_runtime_env(self) -> DataFusionResult<RuntimeResources> {
        self.runtime_env(PlanMemoryBudget {
            pool_bytes: self.work_mem_bytes,
            replay_key_bytes: 0,
        })
    }

    /// Environment of one executable leader plan; a worker computes the same
    /// budget when its decoded plan reaches the rewrite hook.
    pub(super) fn runtime_env_for_plan(
        self,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> DataFusionResult<RuntimeResources> {
        self.runtime_env_for_plans([plan])
    }

    /// One environment for plans that run one after another, such as a
    /// parallel run's CTE pre-stages and its main plan: the largest budget
    /// any of them needs.
    pub(super) fn runtime_env_for_plans<'a>(
        self,
        plans: impl IntoIterator<Item = &'a Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<RuntimeResources> {
        let mut budget = PlanMemoryBudget::default();
        for plan in plans {
            budget = budget.max(self.plan_budget(plan)?);
        }
        self.runtime_env(budget)
    }

    /// Spilling needs a real total: the pool share is what tells an operator
    /// when to spill.
    fn plan_budget(
        self,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> DataFusionResult<PlanMemoryBudget> {
        if !self.spill_enabled {
            return Ok(PlanMemoryBudget {
                pool_bytes: usize::MAX,
                replay_key_bytes: 0,
            });
        }
        let mut pool_bytes = 0usize;
        let mut view_keys = 0;
        plan.apply(|node| {
            pool_bytes = pool_bytes
                .checked_add(self.node_memory_bytes(node)?)
                .ok_or_else(Self::budget_overflow)?;
            if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
                view_keys = view_keys.max(Self::string_view_group_keys(aggregate)?);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(PlanMemoryBudget {
            pool_bytes: pool_bytes.max(self.work_mem_bytes),
            replay_key_bytes: view_keys * REPLAY_KEY_BYTES,
        })
    }

    /// The keys refer to the columns of the node's own input. `input_schema()`
    /// is another schema in a final aggregate: the partial one's input.
    fn string_view_group_keys(aggregate: &AggregateExec) -> DataFusionResult<usize> {
        let keys = aggregate
            .group_expr()
            .group_schema(&aggregate.input().schema())?;
        Ok(keys
            .fields()
            .iter()
            .filter(|key| *key.data_type() == DataType::Utf8View)
            .count())
    }

    /// Budget for one node of one task: `hash_mem` for hash tables, `work_mem`
    /// for the rest. A task's partitions share a backend, so these
    /// per-partition budgets are wider than PostgreSQL's per-process allowance.
    fn node_memory_bytes(
        self,
        node: &Arc<dyn ExecutionPlan>,
    ) -> DataFusionResult<usize> {
        let partitions = node.output_partitioning().partition_count();
        let (per_partition, partitions) = if node.is::<HashJoinExec>() {
            // CollectLeft builds one table every partition probes; other joins
            // run under `AdaptiveHashJoinExec`, whose wrapped `HashJoinExec`
            // child still visits here to contribute the task's `hash_mem`.
            (self.hash_memory_bytes, 1)
        } else if node.is::<AdaptiveHashJoinExec>() {
            // Every output partition that enters fallback sorts both inputs, or
            // holds one bucket run per input beside a group's hash table within
            // its `hash_mem` share; `CollectLeft` shares one build table, yet
            // still runs `partitions` concurrent fallback joins on overflow.
            (self.work_mem_bytes, 2 * partitions)
        } else if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
            if aggregate.group_expr().is_true_no_grouping() {
                (self.work_mem_bytes, partitions)
            } else {
                (self.hash_memory_bytes, partitions)
            }
        } else if let Some(cte) = node.downcast_ref::<SerialCteExec>() {
            // Each partition of the body buffers its rows for every scan,
            // spilling past its share, as PostgreSQL's CTE tuplestore does
            // past `work_mem`.
            (
                self.work_mem_bytes,
                cte.body().output_partitioning().partition_count(),
            )
        } else if node.is::<NestedLoopJoinExec>() || node.is::<CrossJoinExec>() {
            // Both buffer their whole left input once for every partition.
            (self.work_mem_bytes, 1)
        } else if node.is::<SortExec>()
            || node.is::<PartitionedTopKExec>()
            || node.is::<SortMergeJoinExec>()
            || node.is::<RepartitionExec>()
        {
            (self.work_mem_bytes, partitions)
        } else {
            // `BroadcastExec` and streaming merge cursors bypass `FairSpillPool`
            // directly into lock-free overdraft in `SpillAdmissionPool`, so they
            // neither inflate nor consume sibling spillers' fair pool budget.
            return Ok(0);
        };
        per_partition
            .checked_mul(partitions)
            .ok_or_else(Self::budget_overflow)
    }

    fn runtime_env(
        self,
        budget: PlanMemoryBudget,
    ) -> DataFusionResult<RuntimeResources> {
        let memory = Arc::new(PeakRecordingPool::new(self.memory_pool(budget)));
        let environment = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&memory) as Arc<dyn MemoryPool>)
            .with_disk_manager_builder(self.disk_manager())
            .build()?;
        Ok(RuntimeResources {
            environment: Arc::new(environment),
            memory,
        })
    }

    /// Memory admission policy for `budget`, shared by leader plans and worker
    /// tasks.
    fn memory_pool(self, budget: PlanMemoryBudget) -> Arc<dyn MemoryPool> {
        if self.spill_enabled {
            Arc::new(SpillAdmissionPool::new(
                budget,
                self.work_mem_bytes,
                self.hash_memory_bytes,
                self.sort_merge_reservation_bytes(),
            ))
        } else {
            Arc::new(GreedyMemoryPool::new(budget.pool_bytes))
        }
    }

    /// Disk policy shared by leader and worker runtime environments.
    fn disk_manager(self) -> DiskManagerBuilder {
        if self.spill_enabled {
            PgTempFileFactory::disk_manager(self.work_mem_bytes)
        } else {
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled)
        }
    }

    fn budget_overflow() -> DataFusionError {
        DataFusionError::Plan(
            "physical-plan memory budget exceeds the host address space".to_owned(),
        )
    }
}
