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

use super::PlanMemoryBudget;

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

/// Aggregates that merge the groups they spilled and combine them again
/// (`AggregateSpill::into_replay_stream`), under the consumer that filled the
/// hash table. Each returns everything it reserved right before.
/// `GroupedHashAggregateStream` does the same under a pool of its own, but runs
/// only with `enable_migration_aggregate` off.
const REPLAYING_AGGREGATES: &[&str] = &[
    "FinalHashAggregateStream[",
    "SingleHashAggregateStream[",
    "ClusteredFinalAggregateStream[",
    "ClusteredSingleAggregateStream[",
];

/// What one string view group key may add to the floor of an aggregate that
/// combines its spilled groups.
///
/// DataFusion 56 keeps the bytes of the groups it has emitted until their block
/// is full (`ByteViewGroupValueBuilder::take_n`, fixed by
/// apache/datafusion#27360 in 57): a first block grown by doubling to under
/// 4 MiB, and the 2 MiB of the next. Refusing them makes the aggregate emit its
/// completed groups and shrink, which frees no such block, so the query would
/// fail with memory it cannot return. Recheck on every DataFusion upgrade.
pub(super) const REPLAY_KEY_BYTES: usize = 6 * 1024 * 1024;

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
    /// Operator that needs one grant while at or below its floor to sort, spill,
    /// or open its minimum merge workspace, and otherwise relies on
    /// `FairSpillPool` refusals to spill or bound merge fan-in. The floor is
    /// `sort_floor_bytes`, and [`RunMerge`] says what an aggregate's merge adds.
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

/// Whether an aggregate merges the sorted runs it spilled now.
///
/// A merge must be able to read two runs; PostgreSQL's reads at least `MINORDER`
/// whatever its memory (`tuplesort.c`). Refused the second, DataFusion halves
/// the batches of a run and fails once that stops making them smaller. For a
/// string view column it may never do: a batch read back is charged for the
/// string bytes of its whole IPC message (`get_sliced_size`). The runs of a sort
/// hold no views (`PlainStringSortExec`), so its merge needs only the floor.
///
/// The pool sees requests, not runs, so it guarantees a merge the request after
/// the one that seated its first run, whatever its size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunMerge {
    /// The consumer is not an aggregate that merges runs.
    No,
    /// Once the aggregate has returned everything its hash table held.
    AfterRelease,
    /// The merge of an aggregate's runs and the table that combines their
    /// groups: two reservations of one consumer, each held to the floor on its
    /// own, because the merge starts first and would use up a shared one.
    ///
    /// The merge reserves nothing before its first run, which is therefore the
    /// request of an empty reservation. The table makes such a request only
    /// when it is created, before the merge is polled, so the guarantee is the
    /// merge's.
    Replay,
}

impl RunMerge {
    fn classify(consumer: &MemoryConsumer) -> Self {
        let name = consumer.name();
        if REPLAYING_AGGREGATES
            .iter()
            .any(|prefix| name.starts_with(prefix))
        {
            Self::AfterRelease
        } else {
            Self::No
        }
    }
}

#[derive(Debug)]
struct ConsumerAccount {
    policy: ConsumerPolicy,
    fair_bytes: usize,
    overdraft_bytes: usize,
    run_merge: RunMerge,
    /// Size of the merge's reservation once its first run was seated, until the
    /// next request.
    first_run_bytes: Option<usize>,
}

impl ConsumerAccount {
    fn new(consumer: &MemoryConsumer, policy: ConsumerPolicy) -> Self {
        Self {
            policy,
            fair_bytes: 0,
            overdraft_bytes: 0,
            run_merge: RunMerge::classify(consumer),
            first_run_bytes: None,
        }
    }

    /// Book the return of `returned` bytes, overdraft first, and return the
    /// bytes that came from it.
    fn release(&mut self, returned: usize) -> usize {
        let from_overdraft = returned.min(self.overdraft_bytes);
        self.overdraft_bytes -= from_overdraft;
        self.fair_bytes -= returned - from_overdraft;
        if self.run_merge == RunMerge::AfterRelease
            && self.fair_bytes == 0
            && self.overdraft_bytes == 0
        {
            self.run_merge = RunMerge::Replay;
        }
        from_overdraft
    }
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
    /// Added to the floor of an aggregate that combines its spilled groups. Like
    /// the floor it is compared with what a reservation holds before a request:
    /// it bounds neither the request nor the total.
    replay_key_bytes: usize,
    bypass_bytes: AtomicUsize,
    state: Mutex<AdmissionState>,
}

impl SpillAdmissionPool {
    pub(super) fn new(
        budget: PlanMemoryBudget,
        work_mem_bytes: usize,
        hash_memory_bytes: usize,
        sort_floor_bytes: usize,
    ) -> Self {
        Self {
            fair: FairSpillPool::new(budget.pool_bytes),
            work_mem_bytes,
            hash_memory_bytes,
            sort_floor_bytes,
            replay_key_bytes: budget.replay_key_bytes,
            bypass_bytes: AtomicUsize::new(0),
            state: Mutex::new(AdmissionState::default()),
        }
    }

    /// `FairSpillPool` first. What it refuses is an overdraft when the
    /// reservation is within its floor, or when a merge holds only the grant
    /// that seated its first run. The guarantee is for the next request alone:
    /// a merge can shrink back to that size later.
    fn try_grow_to_progress(
        &self,
        state: &mut AdmissionState,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> DataFusionResult<()> {
        let account = state
            .accounts
            .get_mut(&reservation.consumer().id())
            .expect("progress-floor consumer is registered");
        let held = reservation.size();
        let floor = match account.run_merge {
            RunMerge::Replay => self.sort_floor_bytes + self.replay_key_bytes,
            _ => self.sort_floor_bytes,
        };
        let within_floor = held <= floor;
        let after_first_run = account.first_run_bytes.take() == Some(held);
        match self.fair.try_grow(reservation, additional) {
            Ok(()) => account.fair_bytes += additional,
            Err(_) if within_floor || after_first_run => {
                account.overdraft_bytes += additional;
                state.total_overdraft += additional;
            }
            Err(error) => return Err(error),
        }
        if account.run_merge == RunMerge::Replay && held == 0 {
            account.first_run_bytes = Some(held + additional);
        }
        Ok(())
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
            state
                .accounts
                .insert(consumer.id(), ConsumerAccount::new(consumer, policy));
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
        let Some(account) = state.accounts.get_mut(&consumer_id) else {
            drop(state);
            self.fair.shrink(reservation, returned);
            return;
        };
        let from_overdraft = account.release(returned);
        let from_fair = returned - from_overdraft;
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
            ConsumerPolicy::ProgressFloor => {
                self.try_grow_to_progress(&mut state, reservation, additional)
            }
            ConsumerPolicy::RequiredMinimum => {
                self.fair.try_grow(reservation, additional)?;
                let account = state
                    .accounts
                    .get_mut(&consumer_id)
                    .expect("accounted consumer is registered");
                account.fair_bytes += additional;
                Ok(())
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
