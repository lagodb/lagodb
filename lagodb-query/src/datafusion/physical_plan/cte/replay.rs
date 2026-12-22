//! The memory the scans of a serial CTE reserve to replay its spill files,
//! and the moves to spill files that make it fit the pool.
//!
//! A scan reads a spill file one batch at a time and reserves memory for the
//! largest batch it decodes ([`ReplayBudget`]). Moving batches from memory to
//! disk releases their reservation but can add replay memory, so the pieces
//! of a move are sized by what the move can afford to add.
//!
//! A step chooses suffixes of the in-memory batches of the body partitions
//! to write, so that what they release, less the replay memory their largest
//! piece adds, covers what the pool lacks. It makes the move of one partition
//! that covers the lack and writes the least; if none does, it makes moves of
//! several partitions and leaves out every selected batch the lack does not
//! need. Neither is the least that any choice of suffixes could write. If no
//! choice gains any memory, the replay takes what it lacks beyond the pool.

use datafusion::common::Result;
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::physical_plan::spill::SpillManager;

use super::buffer::{BufferedPartition, SpillPlan, SuffixStep};

/// The replay memory of the body partitions as they stand.
///
/// Only a serial plan has a `MaterializedCte` (`compiler/cte.rs`), and
/// DataFusion gives each of its scans `target_partitions` partitions, one in
/// a serial session. That partition reads every body partition one after the
/// other with at most one decoded batch in memory, and all scans read at the
/// same time, so each reader needs the largest spilled batch of any body
/// partition. A scan with more partitions would read fewer body partitions
/// per partition: this would reserve more than it reads, never less.
pub(super) struct ReplayBudget {
    /// The partitions of all scans together.
    readers: usize,
    /// The largest spilled batch of any body partition, decoded.
    max_spilled: usize,
    /// The largest piece size a spill may choose (`work_mem` divided among
    /// the readers).
    piece_limit: usize,
}

impl ReplayBudget {
    fn new(
        partitions: &[BufferedPartition],
        readers: usize,
        piece_limit: usize,
    ) -> Self {
        Self {
            readers,
            max_spilled: partitions
                .iter()
                .map(BufferedPartition::max_spilled_batch_size)
                .max()
                .unwrap_or(0),
            piece_limit,
        }
    }

    /// The memory the scans need to read the spill files.
    const fn required(&self) -> usize {
        self.readers.saturating_mul(self.max_spilled)
    }

    /// The replay memory added when the largest spilled batch becomes `size`.
    pub(super) const fn added(&self, size: usize) -> usize {
        self.readers
            .saturating_mul(size.saturating_sub(self.max_spilled))
    }

    /// The piece size of a move whose largest piece may reach `cap`: `cap`
    /// within the piece limit, so a larger piece is a single row.
    fn cut_size(&self, cap: usize) -> usize {
        cap.min(self.piece_limit).max(1)
    }

    /// The largest piece size, at most the piece limit, whose pieces add no
    /// more than `room` to the replay memory. With no room it is the largest
    /// spilled batch, however small, or one byte.
    pub(super) fn piece_size(&self, room: usize) -> usize {
        match room.checked_div(self.readers) {
            Some(share) => self.cut_size(self.max_spilled.saturating_add(share)),
            None => self.cut_size(self.piece_limit),
        }
    }
}

/// Grow `reservation` to the memory the scans need to replay `partitions`.
/// If the pool cannot grant it, move in-memory batches to spill files until
/// it can.
///
/// A step aims to gain what the pool lacks. The pool's reserved bytes
/// include overdrafts and consumers outside its fair share, so the lack is
/// not read from them: `reservation` first takes all the pool grants it
/// ([`grow_toward`]), and the lack is the rest. Of the moves of one partition
/// that cover the lack ([`BufferedPartition::plan_covering`]), the step makes
/// the one that writes the least. If none covers it, moves of several
/// partitions can: their releases add up, while the replay memory they add
/// is set by the largest piece of all ([`plan_joint`]).
///
/// If no moves gain memory, the reservation grows by the lack regardless of
/// the pool, which books it as overdraft (`SpillAdmissionPool`): the scans
/// cannot read with less, and refusing would fail a query whose CTE is already
/// on disk. This happens when a single row is larger than the piece limit, or
/// when other operators hold the pool. Pieces within the limit keep the replay
/// within the CTE's own budget even then.
///
/// Memory is released a whole batch at a time, the batch that first holds
/// its buffers, and the replay memory a move adds only grows with its suffix,
/// so the shortest suffix that covers the lack gains more than it by less
/// than the reservation of the last batch it moves. That bounds the gain
/// only: neither the memory the move releases before the added replay memory
/// is deducted nor the bytes it writes.
pub(super) fn reserve_replay_memory(
    partitions: &mut [BufferedPartition],
    readers: usize,
    piece_limit: usize,
    spill_manager: &SpillManager,
    reservation: &mut MemoryReservation,
) -> Result<()> {
    loop {
        let budget = ReplayBudget::new(partitions, readers, piece_limit);
        let required = budget.required();
        if reservation.try_resize(required).is_ok() {
            return Ok(());
        }
        grow_toward(reservation, required);
        let lacking = required.saturating_sub(reservation.size());
        if lacking == 0 {
            // Another consumer released memory meanwhile.
            return Ok(());
        }
        // The first partition on a tie.
        let mut best: Option<(usize, SpillPlan)> = None;
        for (index, partition) in partitions.iter().enumerate() {
            if let Some(plan) = partition.plan_covering(lacking, &budget)?
                && best
                    .as_ref()
                    .is_none_or(|(_, best)| plan.writes_less_than(best))
            {
                best = Some((index, plan));
            }
        }
        let moves = match best {
            Some(best) => vec![best],
            None => plan_joint(partitions, lacking, &budget)?,
        };
        if moves.is_empty() {
            reservation.grow(lacking);
            return Ok(());
        }
        // All moves are made before the replay memory is reserved again: the
        // gain is the joint one, which no single move may reach.
        for (index, plan) in moves {
            partitions[index].spill(&plan, spill_manager)?;
        }
    }
}

/// Plan moves of several partitions, when no partition covers the lack
/// alone.
///
/// Every move raises the largest spilled batch to its largest piece at
/// least. For a cap on that batch, each partition can move the suffixes
/// whose largest piece, cut at the size every reader already decodes, fits
/// it ([`BufferedPartition::spill_profile`]); their releases add up, and the
/// replay memory they add is the cap's. Between two caps where some suffix
/// starts to fit, the releases stay and the added memory grows, so the caps
/// worth trying are the largest spilled batch and those largest pieces. Of
/// the caps whose fitting suffixes cover the lack, the one whose selection
/// ([`select`]) writes the least is chosen; otherwise the cap that gains the
/// most, taking the longest fitting suffix of each. Any choice of suffixes
/// gains no more than the best cap does, so an empty plan means no choice
/// gains memory.
fn plan_joint(
    partitions: &[BufferedPartition],
    lacking: usize,
    budget: &ReplayBudget,
) -> Result<Vec<(usize, SpillPlan)>> {
    let profiles = partitions
        .iter()
        .map(|partition| partition.spill_profile(budget.piece_size(0)))
        .collect::<Result<Vec<_>>>()?;
    let mut caps: Vec<_> = profiles
        .iter()
        .flatten()
        .map(|step| step.largest.max(budget.max_spilled))
        .collect();
    caps.push(budget.max_spilled);
    caps.sort_unstable();
    caps.dedup();

    let mut covering: Option<(usize, usize)> = None;
    let mut gaining: Option<(usize, usize)> = None;
    for &cap in &caps {
        let added = budget.added(cap);
        let released: usize = profiles
            .iter()
            .filter_map(|profile| fitting(profile, cap).last())
            .map(|step| step.released)
            .sum();
        let need = lacking.saturating_add(added);
        if released >= need {
            let bytes = select(&profiles, cap, need)
                .iter()
                .map(|(_, step)| step.spill_bytes)
                .sum();
            if covering.is_none_or(|(least, _)| bytes < least) {
                covering = Some((bytes, cap));
            }
        } else if let Some(gain) =
            released.checked_sub(added).filter(|&gain| gain > 0)
            && gaining.is_none_or(|(most, _)| gain > most)
        {
            gaining = Some((gain, cap));
        }
    }
    let (cap, need) = match (covering, gaining) {
        (Some((_, cap)), _) => (cap, lacking.saturating_add(budget.added(cap))),
        (None, Some((_, cap))) => (cap, usize::MAX),
        (None, None) => return Ok(Vec::new()),
    };
    let piece_size = budget.cut_size(cap);
    Ok(select(&profiles, cap, need)
        .into_iter()
        .map(|(index, step)| {
            (
                index,
                SpillPlan::new(step.split, piece_size, step.spill_bytes),
            )
        })
        .collect())
}

/// The suffixes of `profile` whose largest piece fits `cap`, shortest first.
fn fitting(profile: &[SuffixStep], cap: usize) -> &[SuffixStep] {
    &profile[..profile.partition_point(|step| step.largest <= cap)]
}

/// The suffixes moved under `cap` to release `need`: from each partition in
/// turn, the shortest fitting suffix that releases the rest, or else the
/// longest, until the rest is released.
///
/// A partition that took its longest suffix may need less once later ones
/// add theirs, so the selection is then shortened by what it releases beyond
/// `need`: each suffix in turn to the shortest that keeps `need` covered, or
/// dropped. The excess only shrinks as it goes, so a suffix that could not
/// shrink when its turn came cannot later: no selected batch can be left out
/// with `need` still covered. That is not the least the cap could write,
/// which would mean weighing every combination of suffixes.
fn select(
    profiles: &[Vec<SuffixStep>],
    cap: usize,
    need: usize,
) -> Vec<(usize, SuffixStep)> {
    let mut selected = Vec::new();
    let mut rest = need;
    for (index, profile) in profiles.iter().enumerate() {
        if rest == 0 {
            break;
        }
        let fitting = fitting(profile, cap);
        let shortest = fitting.partition_point(|step| step.released < rest);
        if let Some(&step) = fitting.get(shortest).or(fitting.last())
            && step.released > 0
        {
            rest = rest.saturating_sub(step.released);
            selected.push((index, step));
        }
    }
    let released: usize = selected.iter().map(|(_, step)| step.released).sum();
    let mut excess = released.saturating_sub(need);
    selected.retain_mut(|(index, step)| {
        if excess == 0 {
            return true;
        }
        if step.released <= excess {
            excess -= step.released;
            return false;
        }
        // The suffix itself fits and releases enough, so one is found.
        let fitting = fitting(&profiles[*index], cap);
        let target = step.released - excess;
        let shorter = fitting[fitting.partition_point(|step| step.released < target)];
        excess -= step.released - shorter.released;
        *step = shorter;
        true
    });
    selected
}

/// Grow `reservation` toward `target` by as much as the pool grants. The pool
/// admits a reservation that cannot spill while what it has left covers the
/// request (`FairSpillPool`), so a refused request is halved and retried
/// until the target is reached or nothing more is granted.
fn grow_toward(reservation: &mut MemoryReservation, target: usize) {
    let mut step = target.saturating_sub(reservation.size());
    while step > 0 {
        let missing = target.saturating_sub(reservation.size());
        if missing == 0 {
            return;
        }
        if reservation.try_grow(step.min(missing)).is_err() {
            step /= 2;
        }
    }
}
