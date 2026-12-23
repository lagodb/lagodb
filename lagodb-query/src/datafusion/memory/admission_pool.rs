//! Spill-aware memory pool that preserves PostgreSQL's forward-progress
//! semantics without poisoning `FairSpillPool`'s spillable share.
//!
//! Recheck the consumer prefix tables below on every DataFusion or
//! `datafusion-distributed` upgrade alongside `AdaptiveHashJoinExec`.

use std::fmt::{self, Display, Formatter};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::common::{HashMap, Result as DataFusionResult};
use datafusion::execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};

const ADAPTIVE_BUILD_PREFIX: &str = "AdaptiveHashJoinBuild[";
/// Build side of a `HashJoinExec`. `JoinStrategyRule` puts every one under
/// `AdaptiveHashJoinExec` where this pool is used, so a build reaches it only
/// after `StagedBuild` admitted its estimated size. By then no fallback is left
/// and a refusal would fail the query, so memory the estimate missed is taken
/// beyond the limit. PostgreSQL's hash join exceeds its limit too, but only once
/// splitting into more batches no longer helps.
///
/// The fair cap is per build, while the partitions of one join share a single
/// `hash_mem` in the plan's budget. With `hash_mem` many times `work_mem`, their
/// excess can take fair share from other operators before it is overdrawn.
/// `HashJoinExec` also reserves its optional pruning bitmap, at most 128 KiB,
/// here, so that is always granted.
const ADMITTED_BUILD_PREFIX: &str = "HashJoinInput";
const EXTERNAL_SORTER_MERGE_PREFIX: &str = "ExternalSorterMerge[";
/// Serial CTE. Its body partitions can spill; the consumer that cannot holds the
/// memory the scans need to replay the spill files.
const SERIAL_CTE_PREFIX: &str = "SerialCte[";

const PROGRESS_FLOOR_SPILLERS: &[&str] = &[
    "ExternalSorter[",
    "GroupedHashAggregateStream[",
    "FinalHashAggregateStream[",
    "SingleHashAggregateStream[",
    "PartialHashAggregateStream[",
    "PartialReduceHashAggregateStream[",
    "ClusteredFinalAggregateStream[",
    "ClusteredSingleAggregateStream[",
    "ClusteredPartialAggregateStream[",
];

/// Non-spilling consumers that bypass `FairSpillPool` into a lock-free atomic
/// counter (still recorded by outer `PeakRecordingPool` and participant peaks):
/// - `BroadcastExec[` allocates a fresh `MemoryConsumer` ID per batch via
///   `clone_with_new_id()` and grows unconditionally; any per-ID fair cap would
///   let multi-batch broadcasts exhaust `FairSpillPool.unspillable` and starve
///   sibling spillers.
///   TODO(distributed-broadcast-backpressure): bounding the broadcast queue
///   itself requires backpressure support in `datafusion-distributed`.
/// - Streaming merge cursors (`SortPreservingMergeExec[`, `RepartitionExec[Merge `,
///   `NetworkShuffleExec[`) hold one fixed cursor/batch slot per input partition
///   and earn no `FairSpillPool` budget in `QueryExecutionLimits`.
/// - `BuildKeys` holds a join's optional build keys and their bitmap, which the
///   join bounds by what its admitted build leaves of `hash_mem`. The build may
///   itself outgrow its estimate, and in the fair pool the two together would
///   take the share of other operators for an optimization.
const BYPASS_FAIR_CONSUMERS: &[&str] = &[
    "BroadcastExec[",
    "SortPreservingMergeExec[",
    "RepartitionExec[Merge ",
    "NetworkShuffleExec[",
    "BuildKeys",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConsumerPolicy {
    /// Unmodified `FairSpillPool` behavior. Includes `AdaptiveHashJoinBuild`,
    /// whose refusal signals the join to switch to its fallback algorithm, and
    /// every consumer not explicitly verified below. An operator here needs its
    /// own fallback, or a refusal fails the query.
    DefaultFair,
    /// Lock-free atomic accounting outside `FairSpillPool` for `BroadcastExec`,
    /// fixed-overhead streaming merge cursors and a join's optional build keys.
    BypassFair,
    /// Operator that needs one grant while at or below `sort_floor_bytes` to
    /// sort, spill, or open its minimum merge workspace, and otherwise relies on
    /// `FairSpillPool` refusals to spill or bound merge fan-in.
    ProgressFloor,
    /// Verified non-spilling operator that has no disk fallback in DataFusion,
    /// or, for a hash join's build, none left once it is admitted.
    /// Usage up to `fair_cap` books into `FairSpillPool`; excess books into the
    /// overdraft ledger so sibling spillable operators keep their pool share.
    VerifiedUnspillable { fair_cap: usize },
    /// Operator that first answers refusals by releasing other memory, and then
    /// takes with `grow` the minimum it cannot run without. `try_grow` is
    /// `FairSpillPool`'s; what `grow` takes beyond the pool's room books into the
    /// overdraft ledger.
    RequiredMinimum,
}

impl ConsumerPolicy {
    #[inline]
    fn is_bypass_fair(consumer: &MemoryConsumer) -> bool {
        !consumer.can_spill()
            && BYPASS_FAIR_CONSUMERS
                .iter()
                .any(|prefix| consumer.name().starts_with(prefix))
    }

    fn classify(
        consumer: &MemoryConsumer,
        work_mem_bytes: usize,
        hash_memory_bytes: usize,
    ) -> Self {
        let name = consumer.name();
        if name.starts_with(ADAPTIVE_BUILD_PREFIX) {
            return Self::DefaultFair;
        }
        if consumer.can_spill() {
            if PROGRESS_FLOOR_SPILLERS
                .iter()
                .any(|prefix| name.starts_with(prefix))
            {
                return Self::ProgressFloor;
            }
            return Self::DefaultFair;
        }
        if Self::is_bypass_fair(consumer) {
            return Self::BypassFair;
        }
        if name.starts_with(EXTERNAL_SORTER_MERGE_PREFIX) {
            return Self::ProgressFloor;
        }
        if name.starts_with("GroupedHashAggregateStream[")
            || name.starts_with(ADMITTED_BUILD_PREFIX)
        {
            return Self::VerifiedUnspillable {
                fair_cap: hash_memory_bytes,
            };
        }
        if name.starts_with(SERIAL_CTE_PREFIX) {
            return Self::RequiredMinimum;
        }
        // `CrossJoinExec` buffers its whole left input, as the others do their
        // state, and returns a refusal as the query's error.
        //
        // TODO(cross-join-spill): nothing bounds that input. It can exceed
        // `work_mem` even when estimated correctly, and by far more when
        // underestimated. If a query is hurt by this, stage the input under
        // `work_mem` as `AdaptiveHashJoinExec` does and hand it to a
        // `NestedLoopJoinExec`, which spills, only once it overflows. Planning
        // that join for every cross join would copy each output batch, read the
        // right input even when the left one is empty, and multiply wide rows up
        // to a whole batch of rows.
        if name.starts_with("AggregateStream[")
            || name.starts_with("TopK[")
            || name.starts_with("PartitionedTopK[")
            || name.starts_with("PartitionedTopKRank[")
            || name == "CrossJoinExec"
        {
            return Self::VerifiedUnspillable {
                fair_cap: work_mem_bytes,
            };
        }
        Self::DefaultFair
    }
}

#[derive(Debug)]
struct ConsumerAccount {
    policy: ConsumerPolicy,
    fair_bytes: usize,
    overdraft_bytes: usize,
}

#[derive(Debug, Default)]
struct AdmissionState {
    accounts: HashMap<usize, ConsumerAccount>,
    total_overdraft: usize,
}

/// `FairSpillPool` paired with an isolated overdraft ledger for verified
/// progress-floor and non-spilling consumers.
#[derive(Debug)]
pub(super) struct SpillAdmissionPool {
    fair: FairSpillPool,
    work_mem_bytes: usize,
    hash_memory_bytes: usize,
    sort_floor_bytes: usize,
    bypass_bytes: AtomicUsize,
    state: Mutex<AdmissionState>,
}

impl SpillAdmissionPool {
    pub(super) fn new(
        pool_bytes: usize,
        work_mem_bytes: usize,
        hash_memory_bytes: usize,
        sort_floor_bytes: usize,
    ) -> Self {
        Self {
            fair: FairSpillPool::new(pool_bytes),
            work_mem_bytes,
            hash_memory_bytes,
            sort_floor_bytes,
            bypass_bytes: AtomicUsize::new(0),
            state: Mutex::new(AdmissionState::default()),
        }
    }

    fn admit_unspillable(
        &self,
        state: &mut AdmissionState,
        consumer_id: usize,
        fair_cap: usize,
        reservation: &MemoryReservation,
        additional: usize,
    ) {
        let account = state
            .accounts
            .get_mut(&consumer_id)
            .expect("verified consumer is registered");
        let fair_room = fair_cap.saturating_sub(account.fair_bytes);
        let try_fair = additional.min(fair_room);
        let booked_fair =
            if try_fair > 0 && self.fair.try_grow(reservation, try_fair).is_ok() {
                account.fair_bytes += try_fair;
                try_fair
            } else {
                0
            };
        let overdraft = additional - booked_fair;
        account.overdraft_bytes += overdraft;
        state.total_overdraft += overdraft;
    }
}

impl Display for SpillAdmissionPool {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(&self.fair, formatter)
    }
}

impl MemoryPool for SpillAdmissionPool {
    fn name(&self) -> &str {
        self.fair.name()
    }

    fn register(&self, consumer: &MemoryConsumer) {
        let policy = ConsumerPolicy::classify(
            consumer,
            self.work_mem_bytes,
            self.hash_memory_bytes,
        );
        if policy == ConsumerPolicy::BypassFair {
            return;
        }
        let mut state = self.state.lock().expect("memory pool mutex poisoned");
        self.fair.register(consumer);
        if policy != ConsumerPolicy::DefaultFair {
            state.accounts.insert(
                consumer.id(),
                ConsumerAccount {
                    policy,
                    fair_bytes: 0,
                    overdraft_bytes: 0,
                },
            );
        }
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        if ConsumerPolicy::is_bypass_fair(consumer) {
            return;
        }
        let mut state = self.state.lock().expect("memory pool mutex poisoned");
        if let Some(removed) = state.accounts.remove(&consumer.id()) {
            debug_assert_eq!(removed.fair_bytes, 0);
            debug_assert_eq!(removed.overdraft_bytes, 0);
        }
        self.fair.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        if additional == 0 {
            return;
        }
        let consumer = reservation.consumer();
        if ConsumerPolicy::is_bypass_fair(consumer) {
            self.bypass_bytes.fetch_add(additional, Ordering::Relaxed);
            return;
        }
        let consumer_id = consumer.id();
        let mut state = self.state.lock().expect("memory pool mutex poisoned");
        let Some(policy) = state
            .accounts
            .get(&consumer_id)
            .map(|account| account.policy)
        else {
            drop(state);
            self.fair.grow(reservation, additional);
            return;
        };
        match policy {
            ConsumerPolicy::VerifiedUnspillable { fair_cap } => {
                self.admit_unspillable(
                    &mut state,
                    consumer_id,
                    fair_cap,
                    reservation,
                    additional,
                );
            }
            ConsumerPolicy::RequiredMinimum => {
                self.admit_unspillable(
                    &mut state,
                    consumer_id,
                    usize::MAX,
                    reservation,
                    additional,
                );
            }
            ConsumerPolicy::ProgressFloor => {
                let account = state
                    .accounts
                    .get_mut(&consumer_id)
                    .expect("progress-floor consumer is registered");
                self.fair.grow(reservation, additional);
                account.fair_bytes += additional;
            }
            ConsumerPolicy::DefaultFair | ConsumerPolicy::BypassFair => {
                unreachable!()
            }
        }
    }

    fn shrink(&self, reservation: &MemoryReservation, returned: usize) {
        if returned == 0 {
            return;
        }
        let consumer = reservation.consumer();
        if ConsumerPolicy::is_bypass_fair(consumer) {
            self.bypass_bytes.fetch_sub(returned, Ordering::Relaxed);
            return;
        }
        let consumer_id = consumer.id();
        let mut state = self.state.lock().expect("memory pool mutex poisoned");
        let (from_overdraft, from_fair) = {
            let Some(account) = state.accounts.get_mut(&consumer_id) else {
                drop(state);
                self.fair.shrink(reservation, returned);
                return;
            };
            let from_overdraft = returned.min(account.overdraft_bytes);
            account.overdraft_bytes -= from_overdraft;
            let from_fair = returned - from_overdraft;
            account.fair_bytes -= from_fair;
            (from_overdraft, from_fair)
        };
        state.total_overdraft -= from_overdraft;
        if from_fair > 0 {
            self.fair.shrink(reservation, from_fair);
        }
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> DataFusionResult<()> {
        if additional == 0 {
            return Ok(());
        }
        let consumer = reservation.consumer();
        if ConsumerPolicy::is_bypass_fair(consumer) {
            self.bypass_bytes.fetch_add(additional, Ordering::Relaxed);
            return Ok(());
        }
        let consumer_id = consumer.id();
        let mut state = self.state.lock().expect("memory pool mutex poisoned");
        let Some(policy) = state
            .accounts
            .get(&consumer_id)
            .map(|account| account.policy)
        else {
            drop(state);
            return self.fair.try_grow(reservation, additional);
        };
        match policy {
            ConsumerPolicy::ProgressFloor | ConsumerPolicy::RequiredMinimum => {
                match self.fair.try_grow(reservation, additional) {
                    Ok(()) => {
                        let account = state
                            .accounts
                            .get_mut(&consumer_id)
                            .expect("accounted consumer is registered");
                        account.fair_bytes += additional;
                        Ok(())
                    }
                    Err(_)
                        if policy == ConsumerPolicy::ProgressFloor
                            && reservation.size() <= self.sort_floor_bytes =>
                    {
                        let account = state
                            .accounts
                            .get_mut(&consumer_id)
                            .expect("progress-floor consumer is registered");
                        account.overdraft_bytes += additional;
                        state.total_overdraft += additional;
                        Ok(())
                    }
                    Err(error) => Err(error),
                }
            }
            ConsumerPolicy::VerifiedUnspillable { fair_cap } => {
                self.admit_unspillable(
                    &mut state,
                    consumer_id,
                    fair_cap,
                    reservation,
                    additional,
                );
                Ok(())
            }
            ConsumerPolicy::DefaultFair | ConsumerPolicy::BypassFair => {
                unreachable!()
            }
        }
    }

    fn reserved(&self) -> usize {
        let state = self.state.lock().expect("memory pool mutex poisoned");
        self.fair.reserved()
            + state.total_overdraft
            + self.bypass_bytes.load(Ordering::Relaxed)
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.fair.memory_limit()
    }
}
