//! Runtime state for one relation-local mutation session.

use iceberg_lite::io::FileIO;
use iceberg_lite::spec::FormatVersion;
use lagodb_core::handles::RelationHandle;
use lagodb_core::prelude::*;
use lagodb_core::transaction::current_nest_level;
use pgrx::pg_sys;

use super::row_identity::{IcebergModifyQueryState, IcebergModifyScanContext};
use super::validation::{ModifyCommand, PreparedMutationValidation};
use crate::config::mutation_buffer_flush_bytes;
use crate::error::IcebergError;
use crate::isolation::PgTransactionIsolation;
use crate::managed_table::ManagedResult;
use crate::managed_table::options::IcebergTableOptions;
use crate::managed_table::storage::StorageContext;
use crate::managed_table::transaction::ManagedTransaction;
use crate::schema::{IcebergTableKind, RelationLayout};
use crate::write::{
    DataFileSink, DeleteSink, MutationClaim, MutationSession, MutationSinks,
    SyntheticTid,
};

/// Iceberg mutation state for INSERT/UPDATE/DELETE/MERGE/COPY operations.
///
/// Constructed eagerly: storage context, schemas, and writer are all wired up
/// by the time this struct exists. `MutationSession` owns the active sinks and
/// unpublished-write guard directly without per-row `Option` checks and
/// finalizes them once, while `PreparedMutationValidation` retains the
/// command/dependency decisions needed after writers finish.
pub struct IcebergModifyState {
    rel_oid: pg_sys::Oid,
    command_id: pg_sys::CommandId,
    file_io: FileIO,
    validation: PreparedMutationValidation,
    session: MutationSession,
}

impl AmModifyState for IcebergModifyState {
    type QueryState = IcebergModifyQueryState;
    type ScanContext = IcebergModifyScanContext;

    fn begin_modify(
        rel: &RelationHandle,
        context: ModifyStateContext<Self::QueryState, Self::ScanContext>,
    ) -> AmResult<Self> {
        Self::open(rel, context)
    }

    fn insert_slot(
        &mut self,
        new: TupleSlotRow<'_>,
        _context: MutationWriteContext,
    ) -> AmResult<()> {
        // SAFETY: `new` comes from the relation bound during `Self::open`.
        unsafe { self.session.insert(new)? };
        Ok(())
    }

    fn update_slot(
        &mut self,
        row_id: ItemPointer,
        _old: TupleSlotRow<'_>,
        new: TupleSlotRow<'_>,
        _context: MutationUpdateContext<'_>,
    ) -> AmResult<MutationOutcome> {
        let tid = SyntheticTid::decode(&row_id)?;
        // SAFETY: `new` comes from the relation bound during `Self::open`.
        let claim = unsafe { self.session.update(tid, new)? };
        Ok(match claim {
            MutationClaim::FirstTouch => MutationOutcome::Applied,
            MutationClaim::PreviouslyModified {
                modifying_command_id,
            } => MutationOutcome::AlreadyModifiedInCurrentTransaction {
                modifying_command_id,
            },
        })
    }

    fn delete_slot(
        &mut self,
        row_id: ItemPointer,
        _context: MutationDeleteContext<'_>,
    ) -> AmResult<MutationOutcome> {
        let tid = SyntheticTid::decode(&row_id)?;
        let claim = self.session.delete(tid)?;
        Ok(match claim {
            MutationClaim::FirstTouch => MutationOutcome::Applied,
            MutationClaim::PreviouslyModified {
                modifying_command_id,
            } => MutationOutcome::AlreadyModifiedInCurrentTransaction {
                modifying_command_id,
            },
        })
    }

    fn abort_modify(&mut self) {
        // Best-effort in-memory cleanup; persistent artifacts are unwound by
        // ResourceOwner cleanup (see the orphan-file note in `end_modify`).
        self.session.abort();
    }

    fn end_modify(&mut self) -> AmResult<()> {
        // Orphan-file note: data files already uploaded before a later flush
        // failure are NOT leaked. Every produced file is registered via
        // `register_object_file_staged()` / `mark_object_file_uploaded()`, and
        // `StorageTransactionResource::on_abort` unlinks staging files or
        // issues remote deletes on abort.
        self.finish_and_stage()?;
        Ok(())
    }
}

impl AmCopySession for IcebergModifyState {
    fn begin_copy(
        rel: &RelationHandle,
        command_id: pg_sys::CommandId,
    ) -> AmResult<Self> {
        let query_state = ModifyQueryState::<IcebergModifyQueryState>::new()?;
        Self::open(
            rel,
            ModifyStateContext::<
                IcebergModifyQueryState,
                IcebergModifyScanContext,
            >::independent(
                query_state,
                pg_sys::CmdType::CMD_INSERT,
                ModifyActions::INSERT,
                command_id,
            ),
        )
    }

    fn end_copy(&mut self) -> AmResult<()> {
        self.finish_and_stage()?;
        Ok(())
    }

    fn abort_copy(&mut self) {
        self.session.abort();
    }

    fn tuple_insert_slot(
        &mut self,
        row: TupleSlotRow<'_>,
        _cid: pg_sys::CommandId,
        _options: i32,
    ) -> AmResult<()> {
        // SAFETY: `row` comes from the relation bound during `Self::open`.
        unsafe { self.session.insert(row)? };
        Ok(())
    }

    fn multi_insert_slots(
        &mut self,
        rows: TupleSlotBatch<'_>,
        _cid: pg_sys::CommandId,
        _options: i32,
    ) -> AmResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        // SAFETY: every slot in this multi-insert callback belongs to the
        // relation bound during `Self::open`.
        unsafe { self.session.insert_batch(rows.iter())? };
        Ok(())
    }
}

impl IcebergModifyState {
    /// Construct a fully-initialized session, performing all storage IO and
    /// schema/writer setup inline. The relation handle is not retained.
    fn open(
        rel: &RelationHandle,
        context: ModifyStateContext<
            IcebergModifyQueryState,
            IcebergModifyScanContext,
        >,
    ) -> AmResult<Self> {
        let command_id = context.command_id();
        let nest_level = current_nest_level();
        let (query_state, cmd_type, actions, scan_context) = context.into_parts();
        let command = ModifyCommand::from_pg(cmd_type)?;
        let transaction_isolation = PgTransactionIsolation::current()?;
        let rel_oid = rel.oid();
        let ctx = StorageContext::for_write(rel)?;
        let file_io = ctx.into_file_io();

        // Registers the relation with the per-transaction tracker, rebases
        // pending changes, and returns the base metadata in one step.
        let tracker = ManagedTransaction::current();
        let loaded = tracker.begin_table_modify(rel_oid, &file_io)?;
        let position_delete_context = actions
            .writes_position_deletes()
            .then_some(scan_context.as_ref())
            .flatten();
        if position_delete_context.is_some()
            && loaded.metadata.format_version() < FormatVersion::V2
        {
            return Err(IcebergError::NotImplemented(
                "UPDATE/DELETE and MERGE actions that update or delete require Iceberg format v2 or later",
            )
            .into());
        }
        let validation = PreparedMutationValidation::new(
            command,
            loaded.metadata.table_properties(),
            transaction_isolation,
            scan_context.as_ref(),
        )?;
        let needs_parquet_writer = actions.writes_rows()
            || (position_delete_context.is_some()
                && DeleteSink::requires_parquet_writer(
                    loaded.metadata.format_version(),
                ));
        let writer_properties = if needs_parquet_writer {
            Some(IcebergTableOptions::writer_properties(rel)?)
        } else {
            None
        };

        let data_sink = if actions.writes_rows() {
            // The shared relation layout drives the read and write column
            // mappings, keeping dropped-column and type-position handling
            // consistent. DELETE-only sessions do not allocate it.
            let relation_layout = RelationLayout::from_relation(rel)?;
            let writer_properties = writer_properties
                .as_ref()
                .expect("row-writing mutation initializes Parquet writer properties");
            Some(DataFileSink::new(
                IcebergTableKind::Managed,
                &file_io,
                loaded.metadata.current_schema(),
                &relation_layout,
                &loaded.metadata,
                writer_properties,
                mutation_buffer_flush_bytes(),
            )?)
        } else {
            None
        };

        let delete_sink = if let Some(context) = position_delete_context {
            let registry =
                query_state.update(|state| state.relation_registry(rel_oid))?;
            Some(DeleteSink::new(
                &file_io,
                &loaded.metadata,
                writer_properties,
                registry,
                command_id,
                nest_level,
                context.task_inventory(),
            )?)
        } else {
            None
        };

        let sinks = MutationSinks::new(data_sink, delete_sink)?;
        let active_write =
            tracker.begin_active_write(rel_oid, command_id, nest_level)?;

        Ok(Self {
            rel_oid,
            command_id,
            file_io,
            validation,
            session: MutationSession::new(sinks, active_write),
        })
    }

    fn finish_and_stage(&mut self) -> ManagedResult<()> {
        let output = self.session.finish()?;
        let validation = self.validation.take_row_delta_validation(&output);
        let write = output.into_staged_write(self.command_id, validation)?;
        ManagedTransaction::current().stage_write(
            self.rel_oid,
            write,
            &self.file_io,
        )?;
        self.session.complete();
        Ok(())
    }
}
