//! Per-table recoverable action state and savepoint history.

use std::fmt::Debug;
use std::rc::Rc;

use iceberg_lite::transaction::PreparedSchemaUpdate;
use pgrx::pg_sys;

use super::action_log::{
    ExclusiveTransactionAction, TableActionLog, TableActionLogMarker,
};
use super::active_writes::{ActiveWriteGuard, ActiveWriteTracker};
use super::{StagedWrite, TablePropertyUpdate};
use crate::error::IcebergResult;

/// One savepoint baseline on a table's history stack.
///
/// Captures the state BEFORE the first write to this table at `nest_level`, so
/// a later `ROLLBACK TO SAVEPOINT` can restore it in a single rewind.
#[derive(Debug, Clone, Copy)]
struct HistoryFrame {
    nest_level: i32,
    marker: TableActionLogMarker,
}

/// Catalog-independent action state for one Iceberg table generation.
///
/// Catalog adapters retain this state when a storage generation must be
/// restored on rollback. Transaction-scoped tuple identities belong to the
/// enclosing table state and survive generation changes.
#[derive(Debug)]
pub(crate) struct TableTransactionState<E, G> {
    /// Ordered transaction-local schema/data actions.
    pub(crate) actions: Rc<TableActionLog<E, G>>,

    /// Savepoint history stack. At most one baseline frame is kept per active
    /// `nest_level > 1`: PostgreSQL aborts a savepoint level as a unit, so
    /// subsequent mutations at the same level share the initial baseline.
    ///
    /// Top-level writes (`nest_level <= 1`) do not need frames: top-level abort
    /// drops the whole tracker, and top-level commit never rolls back here.
    level_history: Vec<HistoryFrame>,

    /// Active modify/COPY sessions on this table generation whose writes have
    /// not yet been staged into `actions`.
    active_writes: ActiveWriteTracker,
}

impl<E, G> TableTransactionState<E, G>
where
    E: ExclusiveTransactionAction,
    G: Clone + Debug,
{
    pub(crate) fn new() -> Self {
        Self {
            actions: Rc::new(TableActionLog::default()),
            level_history: Vec::new(),
            active_writes: ActiveWriteTracker::default(),
        }
    }

    pub(crate) fn begin_active_write(
        &self,
        write_command_id: pg_sys::CommandId,
        nest_level: i32,
    ) -> ActiveWriteGuard {
        self.active_writes.begin_write(write_command_id, nest_level)
    }

    pub(crate) fn ensure_readable_at(
        &self,
        read_command_id: Option<pg_sys::CommandId>,
    ) -> IcebergResult<()> {
        self.active_writes.ensure_readable_at(read_command_id)
    }

    fn record_history(&mut self, nest_level: i32) {
        if nest_level > 1
            && !self
                .level_history
                .last()
                .is_some_and(|frame| frame.nest_level == nest_level)
        {
            let marker = self.actions.mark();
            self.level_history.push(HistoryFrame { nest_level, marker });
        }
    }

    fn stage_action<F>(
        &mut self,
        nest_level: i32,
        mutation: F,
    ) -> Result<(), E::Error>
    where
        F: FnOnce(&mut TableActionLog<E, G>),
    {
        if let Some(error) = self.actions.exclusive_conflict_error() {
            return Err(error);
        }
        self.record_history(nest_level);
        mutation(Rc::make_mut(&mut self.actions));
        Ok(())
    }

    pub(crate) fn stage_write(
        &mut self,
        nest_level: i32,
        write: StagedWrite,
    ) -> Result<(), E::Error> {
        if write.is_empty() {
            return Ok(());
        }
        self.stage_action(nest_level, |actions| {
            actions.stage_write(write);
        })
    }

    pub(crate) fn stage_schema_update(
        &mut self,
        nest_level: i32,
        update: PreparedSchemaUpdate,
    ) -> Result<(), E::Error> {
        if update.is_empty() {
            return Ok(());
        }
        self.stage_action(nest_level, |actions| {
            actions.stage_schema(update);
        })
    }

    pub(crate) fn stage_property_update(
        &mut self,
        nest_level: i32,
        update: TablePropertyUpdate,
    ) -> Result<(), E::Error> {
        self.stage_action(nest_level, |actions| {
            actions.stage_properties(update);
        })
    }

    pub(crate) fn stage_exclusive_action(
        &mut self,
        nest_level: i32,
        action: E,
    ) -> Result<(), E::Error> {
        if !self.actions.is_empty() {
            return Err(action.conflict_error());
        }
        self.record_history(nest_level);
        Rc::make_mut(&mut self.actions).stage_exclusive(action)
    }

    pub(crate) fn stage_truncate(
        &mut self,
        nest_level: i32,
        command_id: pg_sys::CommandId,
        guard: G,
    ) -> Result<(), E::Error> {
        self.stage_action(nest_level, |actions| {
            actions.stage_truncate(guard, command_id);
        })
    }

    pub(crate) fn stage_drop(&mut self, nest_level: i32) -> Result<(), E::Error> {
        self.stage_action(nest_level, |actions| {
            actions.stage_drop();
        })
    }

    /// Roll back every history frame whose `nest_level >= target_level`.
    ///
    /// Matches PostgreSQL's `ROLLBACK TO SAVEPOINT` semantics: the target
    /// savepoint's own subtransaction is aborted (and recreated under the
    /// same name), so writes performed *at* `target_level` are discarded
    /// along with anything deeper.
    pub(crate) fn rollback_to_level(&mut self, target_level: i32) {
        self.active_writes.rollback_to_level(target_level);
        let mut restore_marker = None;
        while self
            .level_history
            .last()
            .is_some_and(|frame| frame.nest_level >= target_level)
        {
            let frame = self.level_history.pop().expect("history frame exists");
            restore_marker = Some(frame.marker);
        }
        if let Some(marker) = restore_marker {
            Rc::make_mut(&mut self.actions).rewind_to(marker);
        }
    }

    /// Promote every nest level `>= from_level` down to `from_level - 1`.
    ///
    /// Mirrors storage transaction resource promotion: when
    /// `RELEASE SAVEPOINT` fires for `from_level`, every state owned by
    /// that subtransaction (and any lingering deeper frames) belongs to
    /// the parent now, so its recorded nest level must drop accordingly.
    pub(crate) fn promote_to_level(&mut self, from_level: i32) {
        self.active_writes.promote_to_level(from_level);
        for frame in &mut self.level_history {
            if frame.nest_level >= from_level {
                frame.nest_level = from_level - 1;
            }
        }
        self.level_history.retain(|frame| frame.nest_level > 1);
        // Releasing a child savepoint can merge its baseline into a parent
        // that already recorded an earlier baseline; keep the oldest marker.
        self.level_history.dedup_by_key(|frame| frame.nest_level);
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use iceberg_lite::spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, Struct,
    };

    use super::*;
    use crate::error::IcebergError;

    #[derive(Debug, Clone)]
    struct DummyExclusive;

    impl ExclusiveTransactionAction for DummyExclusive {
        type Error = IcebergError;

        fn conflict_error(&self) -> IcebergError {
            IcebergError::NotImplemented("exclusive conflict")
        }
    }

    fn data_file(path: &str) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_owned())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .record_count(1)
            .file_size_in_bytes(100)
            .build()
            .unwrap()
    }

    fn staged_write(cid: u32, path: &str) -> StagedWrite {
        StagedWrite::new(cid, vec![data_file(path)], Vec::new(), None).unwrap()
    }

    #[test]
    fn savepoint_records_one_baseline_per_level_and_deduplicates_on_promote() {
        let mut state = TableTransactionState::<Infallible, &str>::new();
        state.stage_write(1, staged_write(1, "l1.parquet")).unwrap();
        assert!(state.level_history.is_empty());

        state
            .stage_write(2, staged_write(2, "l2-a.parquet"))
            .unwrap();
        state
            .stage_write(2, staged_write(3, "l2-b.parquet"))
            .unwrap();
        state.stage_truncate(2, 4, "meta-v1.json").unwrap();
        state
            .stage_write(2, staged_write(5, "l2-c.parquet"))
            .unwrap();
        assert_eq!(state.level_history.len(), 1);

        state
            .stage_write(3, staged_write(6, "l3-a.parquet"))
            .unwrap();
        assert_eq!(state.level_history.len(), 2);

        // Promote level 3 into level 2: must collapse back to the original level-2 baseline.
        state.promote_to_level(3);
        assert_eq!(state.level_history.len(), 1);
        assert_eq!(state.level_history[0].nest_level, 2);

        // Rolling back level 2 restores the pre-level-2 state (`l1.parquet` only).
        state.rollback_to_level(2);
        assert!(state.level_history.is_empty());
        let delta = state.actions.combined_delta().unwrap().unwrap();
        assert!(!delta.truncates_base());
        assert!(delta.has_live_added_data_file_path("l1.parquet"));
        assert!(!delta.has_live_added_data_file_path("l2-c.parquet"));
        assert!(!delta.has_live_added_data_file_path("l3-a.parquet"));
    }

    #[test]
    fn exclusive_conflict_does_not_detach_shared_action_log() {
        let mut state = TableTransactionState::<DummyExclusive, ()>::new();
        state.stage_write(2, staged_write(1, "a.parquet")).unwrap();
        let snapshot = Rc::clone(&state.actions);
        let history_len = state.level_history.len();

        assert!(state.stage_exclusive_action(2, DummyExclusive).is_err());
        assert!(Rc::ptr_eq(&state.actions, &snapshot));
        assert_eq!(state.level_history.len(), history_len);
    }
}
