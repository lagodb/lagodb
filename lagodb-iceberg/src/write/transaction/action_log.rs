//! Ordered transaction-local Iceberg table actions and commit planning.

use std::borrow::Cow;
use std::cell::{OnceCell, RefCell};
use std::collections::HashSet;
use std::convert::Infallible;
use std::fmt::Debug;
use std::sync::Arc;

use iceberg_lite::overlay::SnapshotDelta;
use iceberg_lite::spec::{SchemaRef, TableMetadata, TableMetadataRef};
use iceberg_lite::transaction::{
    ApplyTransactionAction, PreparedSchemaUpdate, Transaction,
};
use pgrx::pg_sys;

use super::TablePropertyUpdate;
use super::staged_write::{DataEpoch, StagedWrite};
use crate::error::{IcebergError, IcebergResult};

/// Provider-owned operation that must be exclusive with ordinary Iceberg
/// mutations in one PostgreSQL transaction.
///
/// The shared tracker controls ordering and savepoint lifetime, while the
/// provider retains the operation's policy and exact error contract.
pub(crate) trait ExclusiveTransactionAction: Clone + Debug {
    /// Provider error returned by staging methods. Shared action-log
    /// failures convert into it unchanged.
    type Error: From<IcebergError>;

    fn conflict_error(&self) -> Self::Error;
}

/// A provider without an exclusive action: no value exists, so its action
/// log can never hold one.
impl ExclusiveTransactionAction for Infallible {
    type Error = IcebergError;

    fn conflict_error(&self) -> IcebergError {
        match *self {}
    }
}

#[derive(Debug, Clone)]
pub(crate) struct TableActionLog<E, G> {
    actions: Vec<TableAction<E, G>>,
    /// Cached transaction-local file overlay. It depends only on Data,
    /// Truncate, and Drop actions; schema actions are replayed separately onto
    /// the latest committed metadata and do not invalidate this value.
    combined_delta_cache: OnceCell<Option<Arc<SnapshotDelta>>>,
    visible_delta_cache: RefCell<Option<VisibleDelta>>,
    /// Maximum CID across Data writes and Truncate actions; None means no CIDs.
    max_write_command_id_cache: OnceCell<Option<pg_sys::CommandId>>,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct TableActionLogMarker {
    action_len: usize,
    current_data_epoch: Option<usize>,
}

#[derive(Debug, Clone)]
enum TableAction<E, G> {
    Schema(PreparedSchemaUpdate),
    Properties(TablePropertyUpdate),
    Data(DataEpoch),
    Truncate(TruncateAction<G>),
    Exclusive(Box<E>),
    Drop,
}

#[derive(Debug, Clone)]
pub(super) struct TruncateAction<G> {
    pub(super) guard: G,
    command_id: pg_sys::CommandId,
}

#[derive(Debug, Clone)]
struct VisibleDelta {
    read_command_id: pg_sys::CommandId,
    delta: Option<Arc<SnapshotDelta>>,
}

pub(crate) struct TableCommitPlan<'a, E, G> {
    pub(super) actions: Vec<CommitAction<'a>>,
    pub(crate) exclusive_action: Option<&'a E>,
    pub(crate) truncate_guard: Option<&'a G>,
    pub(crate) canceled_created_paths: Vec<String>,
}

pub(super) enum CommitAction<'a> {
    Schema(&'a PreparedSchemaUpdate),
    Properties(&'a TablePropertyUpdate),
    Data {
        epoch: &'a DataEpoch,
        truncate_base: bool,
    },
    TruncateOnly,
}

impl<E, G> TableCommitPlan<'_, E, G> {
    pub(crate) fn has_data_change(&self) -> bool {
        self.actions.iter().any(|action| {
            matches!(
                action,
                CommitAction::Data { .. } | CommitAction::TruncateOnly
            )
        })
    }

    /// Apply provider-independent Iceberg actions to a transaction rebased on
    /// `base_metadata`. Catalog publication is deliberately left to the AM or
    /// FDW adapter.
    pub(crate) fn apply_to_transaction(
        &self,
        mut transaction: Transaction,
        base_metadata: &TableMetadata,
    ) -> IcebergResult<Transaction> {
        let mut schema_metadata = Cow::Borrowed(base_metadata);
        for action in &self.actions {
            match action {
                CommitAction::Schema(schema_update) => {
                    schema_update
                        .validate_base_metadata(&schema_metadata)
                        .map_err(IcebergError::schema_evolution_conflict)?;
                    schema_metadata = Cow::Owned(
                        schema_update
                            .apply_to_metadata(&schema_metadata)
                            .map_err(IcebergError::from)?,
                    );
                    transaction = (**schema_update).clone().apply(transaction)?;
                }
                CommitAction::Properties(update) => {
                    update.validate_base_metadata(&schema_metadata)?;
                    schema_metadata =
                        Cow::Owned(update.apply_to_metadata(&schema_metadata)?);
                    transaction = update.apply_to_transaction(transaction)?;
                }
                CommitAction::Data {
                    epoch,
                    truncate_base,
                } => {
                    let delta = epoch.delta()?;
                    let validations = epoch.validations();
                    // Every staged file in LagoDB is newly written under a fresh
                    // UUIDv7 name by controlled writers (per-delta duplicates are
                    // rejected by SnapshotDelta, cross-epoch uniqueness comes from
                    // fresh UUIDv7 paths, managed retries only replay after CAS
                    // rejection, and foreign publications never replay), so
                    // scanning all committed manifests for duplicate paths is
                    // redundant. Any future path that registers pre-existing
                    // external files must keep duplicate checks enabled.
                    transaction = if validations.is_empty() {
                        let mut action = transaction
                            .snapshot_delta(Arc::clone(delta))
                            .with_check_duplicate(false);
                        if *truncate_base {
                            action = action.truncate_base();
                        }
                        action.apply(transaction)?
                    } else {
                        let mut action = transaction
                            .row_delta(Arc::clone(delta))
                            .with_check_duplicate(false)
                            .add_validations(validations);
                        if *truncate_base {
                            action = action.truncate_base();
                        }
                        action.apply(transaction)?
                    };
                }
                CommitAction::TruncateOnly => {
                    transaction = transaction
                        .snapshot_delta(Arc::new(SnapshotDelta::new()))
                        .truncate_base()
                        .apply(transaction)?;
                }
            }
        }
        Ok(transaction)
    }
}

impl<E, G> Default for TableActionLog<E, G> {
    fn default() -> Self {
        Self {
            actions: Vec::new(),
            combined_delta_cache: OnceCell::new(),
            visible_delta_cache: RefCell::new(None),
            max_write_command_id_cache: OnceCell::new(),
        }
    }
}

impl<E, G> TableActionLog<E, G>
where
    E: ExclusiveTransactionAction,
    G: Clone + Debug,
{
    pub(crate) fn exclusive_conflict_error(&self) -> Option<E::Error> {
        self.actions.iter().find_map(|action| match action {
            TableAction::Exclusive(exclusive) => Some(exclusive.conflict_error()),
            _ => None,
        })
    }

    fn invalidate_read_caches(&mut self) {
        self.combined_delta_cache.take();
        self.visible_delta_cache.get_mut().take();
        self.max_write_command_id_cache.take();
    }

    pub(super) fn last_truncate(&self) -> Option<(usize, &TruncateAction<G>)> {
        self.actions
            .iter()
            .enumerate()
            .rev()
            .find_map(|(index, action)| match action {
                TableAction::Truncate(truncate) => Some((index, truncate)),
                TableAction::Schema(_)
                | TableAction::Properties(_)
                | TableAction::Data(_)
                | TableAction::Exclusive(_)
                | TableAction::Drop => None,
            })
    }

    pub(crate) fn commit_plan(&self) -> IcebergResult<TableCommitPlan<'_, E, G>> {
        if let Some(TableAction::Exclusive(exclusive)) = self.actions.first() {
            if self.actions.len() != 1 {
                return Err(IcebergError::InvariantViolated(
                    "exclusive transaction action shares its action log",
                ));
            }
            return Ok(TableCommitPlan {
                actions: Vec::new(),
                exclusive_action: Some(exclusive.as_ref()),
                truncate_guard: None,
                canceled_created_paths: Vec::new(),
            });
        }
        let last_truncate = self.last_truncate();
        let last_truncate_index = last_truncate.map(|(index, _)| index);
        let truncate_guard = last_truncate.map(|(_, truncate)| &truncate.guard);
        let mut effective_actions = Vec::with_capacity(self.actions.len());
        let mut paths = HashSet::new();
        let mut pending_truncate = last_truncate.is_some();

        for (index, action) in self.actions.iter().enumerate() {
            match action {
                TableAction::Schema(update) => {
                    effective_actions.push(CommitAction::Schema(update));
                }
                TableAction::Properties(update) => {
                    effective_actions.push(CommitAction::Properties(update));
                }
                TableAction::Data(epoch) => {
                    if epoch.is_empty() {
                        continue;
                    }
                    if last_truncate_index
                        .is_some_and(|truncate_index| index < truncate_index)
                    {
                        paths.extend(epoch.delta()?.created_file_paths());
                        continue;
                    }
                    paths.extend(epoch.delta()?.canceled_created_file_paths());
                    effective_actions.push(CommitAction::Data {
                        epoch,
                        truncate_base: pending_truncate,
                    });
                    pending_truncate = false;
                }
                TableAction::Truncate(_) => {}
                TableAction::Exclusive(_) => {
                    return Err(IcebergError::InvariantViolated(
                        "exclusive transaction action follows other actions",
                    ));
                }
                TableAction::Drop => {
                    return Err(IcebergError::InvariantViolated(
                        "dropped table reached Iceberg commit planning",
                    ));
                }
            }
        }
        if pending_truncate {
            effective_actions.push(CommitAction::TruncateOnly);
        }

        let mut canceled_created_paths: Vec<String> = paths.into_iter().collect();
        canceled_created_paths.sort_unstable();
        Ok(TableCommitPlan {
            actions: effective_actions,
            exclusive_action: None,
            truncate_guard,
            canceled_created_paths,
        })
    }

    pub(super) fn mark(&self) -> TableActionLogMarker {
        let current_data_epoch = match self.actions.last() {
            Some(TableAction::Data(epoch)) => Some(epoch.mark()),
            _ => None,
        };

        TableActionLogMarker {
            action_len: self.actions.len(),
            current_data_epoch,
        }
    }

    pub(super) fn rewind_to(&mut self, marker: TableActionLogMarker) {
        self.invalidate_read_caches();
        self.actions.truncate(marker.action_len);
        if let Some(epoch_marker) = marker.current_data_epoch
            && let Some(TableAction::Data(epoch)) = self.actions.last_mut()
        {
            epoch.rewind_to(epoch_marker);
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.actions.iter().all(|action| match action {
            TableAction::Schema(update) => update.is_empty(),
            TableAction::Properties(_) => false,
            TableAction::Data(epoch) => epoch.is_empty(),
            TableAction::Truncate(_) => false,
            TableAction::Exclusive(_) => false,
            TableAction::Drop => false,
        })
    }

    pub(super) fn stage_schema(&mut self, update: PreparedSchemaUpdate) {
        if !update.is_empty() {
            self.actions.push(TableAction::Schema(update));
        }
    }

    pub(super) fn stage_properties(&mut self, update: TablePropertyUpdate) {
        self.actions.push(TableAction::Properties(update));
    }

    pub(super) fn stage_exclusive(&mut self, action: E) -> Result<(), E::Error> {
        if !self.actions.is_empty() {
            return Err(action.conflict_error());
        }
        self.invalidate_read_caches();
        self.actions.push(TableAction::Exclusive(Box::new(action)));
        Ok(())
    }

    fn current_data_epoch_mut(&mut self) -> &mut DataEpoch {
        self.invalidate_read_caches();
        let needs_new_epoch =
            !matches!(self.actions.last(), Some(TableAction::Data(_)));
        if needs_new_epoch {
            self.actions.push(TableAction::Data(DataEpoch::default()));
        }
        match self.actions.last_mut() {
            Some(TableAction::Data(epoch)) => epoch,
            _ => unreachable!("last action must be a data epoch"),
        }
    }

    pub(super) fn stage_truncate(&mut self, guard: G, command_id: pg_sys::CommandId) {
        self.invalidate_read_caches();
        self.actions
            .push(TableAction::Truncate(TruncateAction { guard, command_id }));
    }

    pub(super) fn stage_drop(&mut self) {
        self.invalidate_read_caches();
        self.actions.push(TableAction::Drop);
    }

    pub(crate) fn is_dropped(&self) -> bool {
        matches!(self.actions.last(), Some(TableAction::Drop))
    }

    pub(crate) fn created_file_paths(&self) -> IcebergResult<Vec<String>> {
        let mut paths = HashSet::new();
        for action in &self.actions {
            if let TableAction::Data(epoch) = action {
                paths.extend(epoch.delta()?.created_file_paths());
            }
        }
        let mut paths = paths.into_iter().collect::<Vec<_>>();
        paths.sort_unstable();
        Ok(paths)
    }

    pub(super) fn stage_write(&mut self, write: StagedWrite) {
        if !write.is_empty() {
            self.current_data_epoch_mut().push(write);
        }
    }

    /// Replay staged schema and property updates onto committed metadata.
    /// Without such updates the committed metadata is returned unchanged.
    pub(crate) fn overlay_metadata(
        &self,
        mut metadata: TableMetadataRef,
    ) -> IcebergResult<TableMetadataRef> {
        for action in &self.actions {
            match action {
                TableAction::Schema(update) => {
                    update
                        .validate_base_metadata(&metadata)
                        .map_err(IcebergError::schema_evolution_conflict)?;
                    metadata = Arc::new(
                        update
                            .apply_to_metadata(&metadata)
                            .map_err(IcebergError::from)?,
                    );
                }
                TableAction::Properties(update) => {
                    metadata = Arc::new(update.apply_to_metadata(&metadata)?);
                }
                TableAction::Data(_)
                | TableAction::Truncate(_)
                | TableAction::Exclusive(_)
                | TableAction::Drop => {}
            }
        }
        Ok(metadata)
    }

    /// Data-only writes need no metadata copy to obtain the current schema.
    /// Replay definition actions only when a local schema update exists.
    pub(crate) fn read_schema(
        &self,
        metadata: &TableMetadataRef,
    ) -> IcebergResult<SchemaRef> {
        if !self
            .actions
            .iter()
            .any(|action| matches!(action, TableAction::Schema(_)))
        {
            return Ok(Arc::clone(metadata.current_schema()));
        }
        let definition = self.overlay_metadata(Arc::clone(metadata))?;
        Ok(Arc::clone(definition.current_schema()))
    }

    pub(crate) fn combined_delta(&self) -> IcebergResult<Option<Arc<SnapshotDelta>>> {
        self.visible_delta(None)
    }

    /// Build only the file overlay, independently of current schema/property
    /// replay. The bounded cache is invalidated by every file-log mutation.
    pub(crate) fn visible_delta(
        &self,
        read_command_id: Option<pg_sys::CommandId>,
    ) -> IcebergResult<Option<Arc<SnapshotDelta>>> {
        if let Some(cid) = read_command_id {
            // Later commands normally see all writes. Reuse the full overlay
            // across different reader CIDs until the log changes.
            // Completion order need not follow CID order. Cache the maximum
            // so repeated reads do not revisit every write before a cache hit.
            let max_write_command_id =
                self.max_write_command_id_cache.get_or_init(|| {
                    self.actions
                        .iter()
                        .filter_map(|action| match action {
                            TableAction::Data(epoch) => epoch.max_write_command_id(),
                            TableAction::Truncate(truncate) => {
                                Some(truncate.command_id)
                            }
                            TableAction::Schema(_)
                            | TableAction::Properties(_)
                            | TableAction::Exclusive(_)
                            | TableAction::Drop => None,
                        })
                        .max()
                });
            if max_write_command_id.is_none_or(|max| max < cid) {
                return self.combined_delta();
            }
            if let Some(cached) = self.visible_delta_cache.borrow().as_ref()
                && cached.read_command_id == cid
            {
                return Ok(cached.delta.clone());
            }
        } else if let Some(delta) = self.combined_delta_cache.get() {
            return Ok(delta.clone());
        }

        // Share the first complete epoch. Only a second file component or a
        // TRUNCATE needs its own aggregate; the epoch cache stays immutable for
        // commit planning and already-bound readers.
        let mut combined: Option<Arc<SnapshotDelta>> = None;
        for action in &self.actions {
            match action {
                TableAction::Data(epoch) => {
                    if read_command_id.is_none() {
                        let delta = epoch.delta()?;
                        if !delta.is_empty() {
                            match &mut combined {
                                Some(combined) => {
                                    Arc::make_mut(combined).append_delta(delta)?;
                                }
                                None => combined = Some(Arc::clone(delta)),
                            }
                        }
                    } else {
                        let combined = combined
                            .get_or_insert_with(|| Arc::new(SnapshotDelta::new()));
                        epoch.append_visible(
                            Arc::make_mut(combined),
                            read_command_id,
                        )?;
                    }
                }
                TableAction::Truncate(truncate) => {
                    if read_command_id.is_none_or(|cid| truncate.command_id < cid) {
                        let combined = combined
                            .get_or_insert_with(|| Arc::new(SnapshotDelta::new()));
                        Arc::make_mut(combined).truncate_table()?;
                    }
                }
                TableAction::Drop | TableAction::Exclusive(_) => return Ok(None),
                TableAction::Schema(_) | TableAction::Properties(_) => {}
            }
        }
        let delta = combined.filter(|delta| !delta.is_empty());
        if let Some(read_command_id) = read_command_id {
            *self.visible_delta_cache.borrow_mut() = Some(VisibleDelta {
                read_command_id,
                delta: delta.clone(),
            });
            Ok(delta)
        } else {
            Ok(self.combined_delta_cache.get_or_init(|| delta).clone())
        }
    }
}
