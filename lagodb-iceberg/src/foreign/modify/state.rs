//! Relation-local writable Iceberg foreign modify session.

use core::ffi::c_int;

use iceberg_lite::expr::Predicate;
use iceberg_lite::spec::{FormatVersion, TableProperties};
use iceberg_lite::table::Table;
use iceberg_lite::transaction::{IsolationLevel, RowLevelCommand};
use iceberg_lite::writer::file_writer::ParquetWriterBuilder;
use lagodb_core::fdw::{
    ForeignInsertBatch, ForeignModifyError, ForeignModifyOutcome, ForeignModifyState,
    ForeignRowIdentity, ModifyPlanSlot, ModifySlot,
};
use lagodb_core::transaction::current_nest_level;
use pgrx::pg_sys;

use crate::config::mutation_buffer_flush_bytes;
use crate::error::{IcebergError, IcebergResult};
use crate::foreign::catalog::RemoteTableKey;
use crate::foreign::scan::ForeignTargetScanContext;
use crate::foreign::schema::ForeignSchemaBinding;
use crate::foreign::transaction::ForeignTransaction;
use crate::isolation::PgTransactionIsolation;
use crate::schema::{IcebergTableKind, RelationLayout};
use crate::write::{
    DataFileSink, DeleteSink, MutationClaim, MutationSession, MutationSinks,
    RowDeltaValidationPlan, SyntheticTid,
};

#[derive(Clone, Copy)]
pub(super) enum RowModifyKind {
    Update,
    Delete,
}

impl RowModifyKind {
    const fn writes_rows(self) -> bool {
        matches!(self, Self::Update)
    }

    const fn row_level_command(self) -> RowLevelCommand {
        match self {
            Self::Update => RowLevelCommand::Update,
            Self::Delete => RowLevelCommand::Delete,
        }
    }

    fn table_isolation_level(
        self,
        table_properties: TableProperties<'_>,
    ) -> IcebergResult<IsolationLevel> {
        match self {
            Self::Update => Ok(table_properties.write_update_isolation_level()?),
            Self::Delete => Ok(table_properties.write_delete_isolation_level()?),
        }
    }
}

pub(crate) struct IcebergFdwModifyState {
    key: RemoteTableKey,
    command_id: pg_sys::CommandId,
    validation: Option<RowDeltaValidationPlan>,
    session: MutationSession,
}

impl IcebergFdwModifyState {
    /// Iceberg v2 Parquet delete-file property overrides not yet parsed by
    /// `iceberg-lite` / upstream `iceberg-rust`. Reject v2 row-delete writes
    /// when any of these are set rather than silently writing with
    /// `write.parquet.*` data-file settings. Remove this guard once upstream
    /// provides delete-aware Parquet writer properties and `iceberg-lite`
    /// merges it.
    const UNSUPPORTED_DELETE_PARQUET_PROPERTIES: [&str; 6] = [
        "write.delete.parquet.row-group-size-bytes",
        "write.delete.parquet.page-size-bytes",
        "write.delete.parquet.page-row-limit",
        "write.delete.parquet.dict-size-bytes",
        "write.delete.parquet.compression-codec",
        "write.delete.parquet.compression-level",
    ];

    pub(super) fn new_insert(
        key: &RemoteTableKey,
        table: &Table,
        layout: &RelationLayout,
        command_id: pg_sys::CommandId,
    ) -> Result<Self, ForeignModifyError> {
        let nest_level = current_nest_level();
        let writer_properties = ParquetWriterBuilder::writer_properties(
            &table.metadata().table_properties(),
        )
        .map_err(IcebergError::from)?;
        let rows = DataFileSink::new(
            IcebergTableKind::Foreign,
            table.file_io(),
            table.metadata().current_schema(),
            layout,
            table.metadata(),
            &writer_properties,
            mutation_buffer_flush_bytes(),
        )?;
        let sinks = MutationSinks::new(Some(rows), None)?;
        let active_write = ForeignTransaction::begin_active_write(
            key, table, command_id, nest_level,
        )?;
        Ok(Self {
            key: key.clone(),
            command_id,
            validation: None,
            session: MutationSession::new(sinks, active_write),
        })
    }

    pub(super) fn new_row_modify(
        kind: RowModifyKind,
        scan: &ForeignTargetScanContext,
        command_id: pg_sys::CommandId,
    ) -> Result<Self, ForeignModifyError> {
        let key = scan.key();
        let table = scan.table();
        let metadata = table.metadata();
        let nest_level = current_nest_level();
        if metadata.format_version() < FormatVersion::V2 {
            return Err(IcebergError::NotImplemented(
                "writable Iceberg foreign-table UPDATE/DELETE requires format v2 or later",
            )
            .into());
        }
        if matches!(kind, RowModifyKind::Update) {
            ForeignSchemaBinding::validate_update(metadata.current_schema())?;
        }
        let writes_parquet_deletes =
            DeleteSink::requires_parquet_writer(metadata.format_version());
        if writes_parquet_deletes {
            Self::reject_unsupported_delete_parquet_properties(table)?;
        }
        let writer_properties = if kind.writes_rows() || writes_parquet_deletes {
            Some(
                ParquetWriterBuilder::writer_properties(&metadata.table_properties())
                    .map_err(IcebergError::from)?,
            )
        } else {
            None
        };
        let rows = if kind.writes_rows() {
            let writer_properties = writer_properties
                .as_ref()
                .expect("row-writing mutation initializes Parquet writer properties");
            Some(DataFileSink::new(
                IcebergTableKind::Foreign,
                table.file_io(),
                metadata.current_schema(),
                scan.layout(),
                metadata,
                writer_properties,
                mutation_buffer_flush_bytes(),
            )?)
        } else {
            None
        };
        let registry = ForeignTransaction::mutation_registry(key)?;
        let deletes = DeleteSink::new(
            table.file_io(),
            metadata,
            writer_properties,
            registry,
            command_id,
            nest_level,
            scan.task_inventory(),
        )?;
        let sinks = MutationSinks::new(rows, Some(deletes))?;
        let table_isolation =
            kind.table_isolation_level(metadata.table_properties())?;
        let isolation =
            PgTransactionIsolation::current()?.effective_iceberg(table_isolation);
        let validation = RowDeltaValidationPlan::new(
            kind.row_level_command(),
            scan.starting_snapshot_id(),
            isolation,
            Predicate::AlwaysTrue,
        );
        let active_write = ForeignTransaction::begin_active_write(
            key, table, command_id, nest_level,
        )?;
        Ok(Self {
            key: key.clone(),
            command_id,
            validation: Some(validation),
            session: MutationSession::new(sinks, active_write),
        })
    }

    fn reject_unsupported_delete_parquet_properties(
        table: &Table,
    ) -> Result<(), ForeignModifyError> {
        let properties = table.metadata().properties();
        for property in Self::UNSUPPORTED_DELETE_PARQUET_PROPERTIES {
            if properties.contains_key(property) {
                return Err(ForeignModifyError::unsupported(format_args!(
                    "writable Iceberg foreign-table v2 DELETE/UPDATE does not support table property {property:?}",
                )));
            }
        }
        Ok(())
    }

    fn identity(
        plan_slot: &ModifyPlanSlot<'_>,
    ) -> Result<SyntheticTid, ForeignModifyError> {
        let ForeignRowIdentity::ItemPointer(pointer) = plan_slot.identity(0)? else {
            return Err(ForeignModifyError::unsupported(
                "Iceberg foreign modify requires an item-pointer row identity",
            ));
        };
        Ok(SyntheticTid::decode_valid(pointer)?)
    }
}

impl ForeignModifyState for IcebergFdwModifyState {
    fn batch_size(&self) -> Result<c_int, ForeignModifyError> {
        Ok(1_000)
    }

    fn insert(
        &mut self,
        slot: &mut ModifySlot<'_>,
    ) -> Result<ForeignModifyOutcome, ForeignModifyError> {
        let row = slot.tuple_row();
        // SAFETY: `slot` carries the relation layout bound when this state opened.
        unsafe { self.session.insert(row)? };
        Ok(ForeignModifyOutcome::Applied)
    }

    fn insert_batch(
        &mut self,
        batch: &mut ForeignInsertBatch<'_>,
    ) -> Result<(), ForeignModifyError> {
        if batch.is_empty() {
            return Ok(());
        }
        // SAFETY: every slot in `batch` carries the relation layout bound when
        // this state opened.
        unsafe { self.session.insert_batch(batch.tuple_batch().iter())? };
        batch.accept_all_input_slots()
    }

    fn update(
        &mut self,
        slot: &mut ModifySlot<'_>,
        plan_slot: &ModifyPlanSlot<'_>,
    ) -> Result<ForeignModifyOutcome, ForeignModifyError> {
        let tid = Self::identity(plan_slot)?;
        let row = slot.tuple_row();
        // SAFETY: `slot` carries the relation layout bound when this state opened.
        let claim = unsafe { self.session.update(tid, row)? };
        match claim {
            MutationClaim::FirstTouch => Ok(ForeignModifyOutcome::Applied),
            MutationClaim::PreviouslyModified {
                modifying_command_id,
            } => Ok(ForeignModifyOutcome::SelfModified {
                modifying_command_id,
            }),
        }
    }

    fn delete(
        &mut self,
        _returned_slot: Option<&mut ModifySlot<'_>>,
        plan_slot: &ModifyPlanSlot<'_>,
    ) -> Result<ForeignModifyOutcome, ForeignModifyError> {
        let tid = Self::identity(plan_slot)?;
        match self.session.delete(tid)? {
            MutationClaim::FirstTouch => Ok(ForeignModifyOutcome::Applied),
            MutationClaim::PreviouslyModified {
                modifying_command_id,
            } => Ok(ForeignModifyOutcome::SelfModified {
                modifying_command_id,
            }),
        }
    }

    fn finish(&mut self) -> Result<(), ForeignModifyError> {
        // PostgreSQL invokes EndForeignModify / EndForeignInsert after queued
        // AFTER triggers run. Keep file finalization and transaction-local
        // staging at this boundary: AFTER triggers that inspect only NEW/OLD or
        // query other tables work normally, while any nested MVCC read of this
        // target table generation before `stage_write` completes is rejected at
        // the read-view admission boundary because the session's active write
        // guard remains registered and dirty until `session.complete()` runs.
        let output = self.session.finish()?;
        let validation = self
            .validation
            .take()
            .and_then(|plan| plan.build_validation(&output));
        let write = output.into_staged_write(self.command_id, validation)?;
        ForeignTransaction::stage_write(&self.key, write)?;
        self.session.complete();
        Ok(())
    }
}

impl Drop for IcebergFdwModifyState {
    fn drop(&mut self) {
        self.session.abort();
    }
}
