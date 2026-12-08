//! Per-generation tracking of active, unpublished Iceberg write sessions.
//!
//! While a modify or COPY session holds buffered rows or row-delete claims that
//! have not yet been finalized into a [`super::StagedWrite`], nested MVCC reads
//! whose snapshot `curcid` is strictly greater than the writer's command ID
//! would under PostgreSQL MVCC rules be required to observe those unfinished
//! writes. Because Iceberg writers publish at session completion rather than per
//! row, this tracker rejects those reads at the read-view admission boundary
//! instead of silently returning incomplete results.

use std::cell::RefCell;
use std::rc::Rc;

use pgrx::pg_sys;

use crate::error::{IcebergError, IcebergResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ActiveModifyStateId(usize);

#[derive(Debug, Clone, Copy)]
struct ActiveUnpublishedWrite {
    modify_state_id: ActiveModifyStateId,
    write_command_id: pg_sys::CommandId,
    nest_level: i32,
    dirty: bool,
}

#[derive(Debug, Default)]
struct ActiveWriteTrackerInner {
    entries: Vec<ActiveUnpublishedWrite>,
    next_id: usize,
}

impl ActiveWriteTrackerInner {
    fn register(
        &mut self,
        write_command_id: pg_sys::CommandId,
        nest_level: i32,
    ) -> ActiveModifyStateId {
        let modify_state_id = ActiveModifyStateId(self.next_id);
        self.next_id = self
            .next_id
            .checked_add(1)
            .expect("ActiveModifyStateId space exhausted");
        self.entries.push(ActiveUnpublishedWrite {
            modify_state_id,
            write_command_id,
            nest_level,
            dirty: false,
        });
        modify_state_id
    }

    fn has_visible_unpublished(&self, read_cid: pg_sys::CommandId) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.dirty && entry.write_command_id < read_cid)
    }

    fn mark_dirty(
        &mut self,
        modify_state_id: ActiveModifyStateId,
    ) -> IcebergResult<()> {
        let entry = self
            .entries
            .iter_mut()
            .find(|entry| entry.modify_state_id == modify_state_id)
            .ok_or(IcebergError::InvariantViolated(
                "active unpublished-write session entry is missing",
            ))?;
        entry.dirty = true;
        Ok(())
    }

    /// Remove `modify_state_id` if still present.
    ///
    /// Removal and [`Self::rollback_to_level`] are order-independent, mutually
    /// idempotent cleanup anchors: during PostgreSQL `AbortSubTransaction`,
    /// `AtSubAbort_Portals` can delete a portal's executor child contexts
    /// before `SUBXACT_EVENT_ABORT_SUB`, whereas `ResourceOwnerRelease` and
    /// `CurTransactionContext` deletion run after `SUBXACT_EVENT_ABORT_SUB`.
    fn unregister(&mut self, modify_state_id: ActiveModifyStateId) {
        self.entries
            .retain(|entry| entry.modify_state_id != modify_state_id);
    }

    fn rollback_to_level(&mut self, target_level: i32) {
        self.entries.retain(|entry| entry.nest_level < target_level);
    }

    fn promote_to_level(&mut self, from_level: i32) {
        for entry in &mut self.entries {
            if entry.nest_level >= from_level {
                entry.nest_level = from_level - 1;
            }
        }
    }
}

/// Generation-scoped registry of active modify/COPY sessions on one Iceberg table.
#[derive(Debug, Clone, Default)]
pub(super) struct ActiveWriteTracker {
    inner: Rc<RefCell<ActiveWriteTrackerInner>>,
}

impl ActiveWriteTracker {
    /// Register a newly opened modify or COPY session with `dirty = false`.
    ///
    /// Reads are permitted until the first row actually enters the mutation
    /// pipeline and calls [`ActiveWriteGuard::mark_dirty`].
    pub(super) fn begin_write(
        &self,
        write_command_id: pg_sys::CommandId,
        nest_level: i32,
    ) -> ActiveWriteGuard {
        let modify_state_id = self
            .inner
            .borrow_mut()
            .register(write_command_id, nest_level);
        ActiveWriteGuard {
            tracker: Rc::clone(&self.inner),
            modify_state_id,
            dirty: false,
            released: false,
        }
    }

    /// Reject an MVCC read when any dirty active write on this table generation
    /// has `write_command_id < read_cid`.
    ///
    /// Non-MVCC / special snapshots pass `None` and do not impose an ordinary
    /// CID visibility boundary.
    pub(super) fn ensure_readable_at(
        &self,
        read_command_id: Option<pg_sys::CommandId>,
    ) -> IcebergResult<()> {
        let Some(read_cid) = read_command_id else {
            return Ok(());
        };
        let has_visible_unpublished = self
            .inner
            .try_borrow()
            .map_err(|_| {
                IcebergError::InvariantViolated(
                    "active unpublished-write tracker is mutably borrowed",
                )
            })?
            .has_visible_unpublished(read_cid);
        if has_visible_unpublished {
            return Err(IcebergError::UnpublishedWriteReadUnsupported);
        }
        Ok(())
    }

    pub(super) fn rollback_to_level(&self, target_level: i32) {
        self.inner.borrow_mut().rollback_to_level(target_level);
    }

    pub(super) fn promote_to_level(&self, from_level: i32) {
        self.inner.borrow_mut().promote_to_level(from_level);
    }
}

/// RAII token owned by one active modify or COPY session.
///
/// Unregisters the session on explicit [`Self::release`] or `Drop`.
#[derive(Debug)]
pub(crate) struct ActiveWriteGuard {
    tracker: Rc<RefCell<ActiveWriteTrackerInner>>,
    modify_state_id: ActiveModifyStateId,
    dirty: bool,
    released: bool,
}

impl ActiveWriteGuard {
    /// Record that at least one row mutation has entered the session's sinks.
    ///
    /// Subsequent calls on the same active session hit the cached flag without
    /// borrowing the shared tracker on the per-row hot path.
    #[inline]
    pub(in crate::write) fn mark_dirty(&mut self) -> IcebergResult<()> {
        if !self.dirty {
            self.mark_dirty_slow()?;
        }
        Ok(())
    }

    #[cold]
    fn mark_dirty_slow(&mut self) -> IcebergResult<()> {
        if self.released {
            return Err(IcebergError::InvariantViolated(
                "active unpublished-write guard was already released",
            ));
        }
        self.tracker
            .try_borrow_mut()
            .map_err(|_| {
                IcebergError::InvariantViolated(
                    "active unpublished-write tracker is already borrowed",
                )
            })?
            .mark_dirty(self.modify_state_id)?;
        self.dirty = true;
        Ok(())
    }

    /// Unregister this session immediately. Safe to call multiple times and
    /// before `Drop`.
    pub(in crate::write) fn release(&mut self) {
        if !self.released {
            self.released = true;
            self.dirty = false;
            self.tracker.borrow_mut().unregister(self.modify_state_id);
        }
    }
}

impl Drop for ActiveWriteGuard {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_active_writer_does_not_block_reads() {
        let tracker = ActiveWriteTracker::default();
        let _guard = tracker.begin_write(10, 1);

        assert!(tracker.ensure_readable_at(Some(10)).is_ok());
        assert!(tracker.ensure_readable_at(Some(11)).is_ok());
    }

    #[test]
    fn dirty_writer_rejects_strictly_newer_mvcc_cid_only() {
        let tracker = ActiveWriteTracker::default();
        let mut guard = tracker.begin_write(10, 1);
        guard.mark_dirty().unwrap();

        // Same or older CID would not see the write in PostgreSQL MVCC anyway.
        assert!(tracker.ensure_readable_at(Some(9)).is_ok());
        assert!(tracker.ensure_readable_at(Some(10)).is_ok());
        // Non-MVCC / special snapshot carries no CID visibility boundary.
        assert!(tracker.ensure_readable_at(None).is_ok());
        // Newer MVCC CID requires seeing CID 10's unpublished rows -> rejected.
        assert!(matches!(
            tracker.ensure_readable_at(Some(11)),
            Err(IcebergError::UnpublishedWriteReadUnsupported)
        ));

        drop(guard);
        assert!(tracker.ensure_readable_at(Some(11)).is_ok());
    }

    #[test]
    fn multiple_active_writers_and_savepoint_lifecycle() {
        let tracker = ActiveWriteTracker::default();
        let mut promoted = tracker.begin_write(10, 2);
        promoted.mark_dirty().unwrap();
        tracker.promote_to_level(2);

        let mut aborted = tracker.begin_write(12, 2);
        aborted.mark_dirty().unwrap();
        tracker.rollback_to_level(2);

        // `aborted` (cid 12) was rolled back, so cid 11/13 still see `promoted` (cid 10).
        assert!(matches!(
            tracker.ensure_readable_at(Some(11)),
            Err(IcebergError::UnpublishedWriteReadUnsupported)
        ));

        drop(promoted);
        // `aborted` was already removed by `rollback_to_level(2)`; dropping
        // the guard after `SUBXACT_EVENT_ABORT_SUB` (non-portal / ResourceOwner
        // cleanup order) remains idempotent, just as `rollback_to_level` is a
        // no-op when portal cleanup drops the guard first.
        assert!(tracker.ensure_readable_at(Some(13)).is_ok());
        drop(aborted);
    }

    #[test]
    fn mark_dirty_surfaces_borrow_or_missing_entry_invariants() {
        let tracker = ActiveWriteTracker::default();
        let mut guard = tracker.begin_write(10, 2);

        {
            let _held = tracker.inner.borrow();
            assert!(matches!(
                guard.mark_dirty(),
                Err(IcebergError::InvariantViolated(_))
            ));
        }
        // Failed `mark_dirty` must not cache `dirty = true` locally.
        assert!(!guard.dirty);
        guard.mark_dirty().unwrap();
        assert!(guard.dirty);

        let mut rolled_back = tracker.begin_write(11, 2);
        tracker.rollback_to_level(2);
        assert!(matches!(
            rolled_back.mark_dirty(),
            Err(IcebergError::InvariantViolated(_))
        ));
    }

    #[test]
    fn explicit_release_unregisters_once_and_rejects_later_dirty_marks() {
        let tracker = ActiveWriteTracker::default();
        let mut guard = tracker.begin_write(10, 1);
        guard.mark_dirty().unwrap();
        assert!(tracker.ensure_readable_at(Some(11)).is_err());

        guard.release();
        guard.release();
        assert!(tracker.ensure_readable_at(Some(11)).is_ok());
        assert!(matches!(
            guard.mark_dirty(),
            Err(IcebergError::InvariantViolated(_))
        ));
    }
}
