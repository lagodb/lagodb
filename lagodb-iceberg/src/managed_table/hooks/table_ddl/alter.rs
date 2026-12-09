//! ALTER TABLE and RENAME COLUMN DDL hooks and schema-evolution binding.

use lagodb_core::catalog::{
    RenameColumnTarget, alter_table_lookup_relation, has_inheritance_children,
    range_var_get_relid,
};
use lagodb_core::handles::{RelationGuard, RelationHandle};
use lagodb_core::hooks::{
    AlterTableStmtNode, HookError, PostUtilityContext, RenameStmtNode, UtilityHook,
    UtilityHookError, UtilityNode,
};
use lagodb_core::options::{TableOptionAlterations, TableOptions};
use pgrx::pg_sys;
use pgrx::prelude::PgSqlErrorCode;

use super::alter_analysis::AlterTableIcebergOperations;
use super::column_drop_guard::ControlledColumnDrops;
use super::column_types::ManagedColumnTypes;
use crate::managed_table::catalog::IcebergRelationExt;
use crate::managed_table::ddl::properties::ManagedTablePropertyUpdate;
use crate::managed_table::ddl::schema_evolution::{
    ManagedSchemaEvolution, SchemaEvolutionUpdate,
};
use crate::managed_table::options::{ICEBERG_TABLE_OPTIONS, ResolvedIcebergOptions};

pub(super) struct AlterTableHook;
pub(super) struct RenameColumnHook;

/// Physical Iceberg relation bound directly to an already-open [`RelationHandle`].
struct SchemaEvolutionHook<'borrow, 'relation>(&'borrow RelationHandle<'relation>);

impl<'borrow, 'relation> SchemaEvolutionHook<'borrow, 'relation> {
    fn bind(
        rel: &'borrow RelationHandle<'relation>,
    ) -> Result<Self, UtilityHookError> {
        if rel.relkind() as u8 != pg_sys::RELKIND_RELATION {
            return Err(HookError::with_code(
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                "schema evolution is only supported for physical Iceberg relations",
            ));
        }
        Ok(Self(rel))
    }

    /// `recurse` is the statement's `RangeVar.inh`. `ONLY` leaves inheritance
    /// children alone: PostgreSQL rejects `ADD` and `RENAME` there itself, and
    /// `DROP` forms keep the children's own columns and constraints.
    fn preflight(
        &self,
        update: &SchemaEvolutionUpdate,
        recurse: bool,
    ) -> Result<(), UtilityHookError> {
        // Callers hold AccessExclusiveLock, which keeps new children out.
        if recurse && has_inheritance_children(self.0.oid())? {
            return Err(HookError::with_code(
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                "schema evolution is not supported on an Iceberg table with inheritance children",
            ));
        }
        ManagedSchemaEvolution::new(self.0).preflight(update)?;
        Ok(())
    }

    fn stage(&self, update: &SchemaEvolutionUpdate) -> Result<(), UtilityHookError> {
        ManagedSchemaEvolution::new(self.0).stage(update)?;
        Ok(())
    }

    fn controlled_column_drop_keys(
        &self,
        update: &SchemaEvolutionUpdate,
    ) -> Result<Vec<(pg_sys::Oid, i32)>, UtilityHookError> {
        let names: Vec<&str> = update.drop_column_names().collect();
        if names.is_empty() {
            return Ok(Vec::new());
        }

        let columns = self.0.live_columns();
        let mut keys = Vec::with_capacity(names.len());
        for name in &names {
            let column = columns
                .iter()
                .find(|column| column.name().to_bytes() == name.as_bytes())
                .ok_or_else(|| {
                    HookError::with_code(
                        PgSqlErrorCode::ERRCODE_UNDEFINED_COLUMN,
                        format!(
                            "column \"{}\" does not exist on Iceberg relation \"{}\"",
                            name,
                            self.0.relation_name().as_c_str().to_string_lossy()
                        ),
                    )
                })?;
            keys.push((self.0.oid(), i32::from(column.attno())));
        }
        Ok(keys)
    }
}

impl UtilityHook for AlterTableHook {
    fn name(&self) -> &'static str {
        "managed Iceberg ALTER TABLE"
    }

    fn on_pre(&self, context: &mut UtilityNode) -> Result<(), UtilityHookError> {
        let stmt = context
            .cast_mut::<AlterTableStmtNode>()
            .expect("Hook registered for T_AlterTableStmt");

        if stmt.objtype != pg_sys::ObjectType::OBJECT_TABLE
            && stmt.objtype != pg_sys::ObjectType::OBJECT_MATVIEW
        {
            return Ok(());
        }

        let ops = AlterTableIcebergOperations::from_command_list(stmt.cmds);
        if !ops.has_guarded_operation() {
            return Ok(());
        }

        // Use PG's ALTER lookup callback: ownership and relation-kind checks
        // precede waiting for the DDL lock, including for ordinary heap tables.
        // SAFETY: the utility dispatcher supplies a live AlterTableStmt.
        let oid = unsafe { alter_table_lookup_relation(stmt, ops.lockmode()) }?;
        if oid == pg_sys::InvalidOid {
            return Ok(());
        }

        let guard =
            RelationGuard::open_table(oid, pg_sys::NoLock as pg_sys::LOCKMODE)?;
        let rel = guard.as_handle();
        if !rel.is_iceberg() {
            return Ok(());
        }

        if let Some(rejection) = ops.rejection {
            return Err(rejection.into_hook_error());
        }
        ManagedColumnTypes::alter(stmt.cmds)?;
        if !ops.schema_update.is_empty() {
            let target = SchemaEvolutionHook::bind(&rel)?;
            // SAFETY: the parser always sets the statement's target.
            let recurse = unsafe { (*stmt.relation).inh };
            target.preflight(&ops.schema_update, recurse)?;
            ControlledColumnDrops::authorize(
                target.controlled_column_drop_keys(&ops.schema_update)?,
            );
        }
        if ops.alters_table_options {
            let alterations = unsafe {
                TableOptionAlterations::extract_from_commands(
                    stmt.cmds,
                    ICEBERG_TABLE_OPTIONS,
                )?
            };
            let options =
                alterations.apply_to_overrides(TableOptions::load_from_catalog(oid)?);
            ResolvedIcebergOptions::from_table_options(Some(&options))?;
            options.replace_in_catalog(oid)?;
        }

        Ok(())
    }

    fn on_post(&self, context: &PostUtilityContext) -> Result<(), UtilityHookError> {
        let stmt = context
            .original_stmt()
            .cast::<AlterTableStmtNode>()
            .expect("Hook registered for T_AlterTableStmt");

        if stmt.objtype != pg_sys::ObjectType::OBJECT_TABLE
            && stmt.objtype != pg_sys::ObjectType::OBJECT_MATVIEW
        {
            return Ok(());
        }

        let ops = AlterTableIcebergOperations::from_command_list(stmt.cmds);
        if ops.schema_update.is_empty() && !ops.alters_table_options {
            return Ok(());
        }

        let oid = unsafe {
            range_var_get_relid(
                stmt.relation,
                pg_sys::NoLock as pg_sys::LOCKMODE,
                true,
            )
        }?;
        if oid == pg_sys::InvalidOid {
            return Ok(());
        }

        let guard =
            RelationGuard::open_table(oid, pg_sys::NoLock as pg_sys::LOCKMODE)?;
        let rel = guard.as_handle();
        if !rel.is_iceberg() {
            return Ok(());
        }
        if ops.alters_table_options {
            let options = TableOptions::load_from_catalog(oid)?;
            let resolved =
                ResolvedIcebergOptions::from_table_options(options.as_ref())?;
            ManagedTablePropertyUpdate::from_options(resolved)
                .stage_for_relation(&rel)?;
        }
        if ops.schema_update.is_empty() {
            return Ok(());
        }
        SchemaEvolutionHook::bind(&rel)?.stage(&ops.schema_update)?;
        if ops.schema_update.has_drop_column() {
            ControlledColumnDrops::finish()?;
        }
        Ok(())
    }
}

impl RenameColumnHook {
    fn update_from_stmt(
        stmt: &pg_sys::RenameStmt,
    ) -> Result<SchemaEvolutionUpdate, UtilityHookError> {
        // SAFETY: PostgreSQL's grammar guarantees non-null `subname` and
        // `newname` pointers whenever `renameType == OBJECT_COLUMN`.
        let old_name = unsafe {
            AlterTableIcebergOperations::parse_tree_column_name(stmt.subname)
        }?;
        let new_name = unsafe {
            AlterTableIcebergOperations::parse_tree_column_name(stmt.newname)
        }?;

        let mut update = SchemaEvolutionUpdate::new();
        update.rename_column(old_name, new_name);
        Ok(update)
    }

    fn iceberg_relation_guard(
        oid: pg_sys::Oid,
    ) -> Result<Option<RelationGuard>, UtilityHookError> {
        // PostgreSQL also admits index and composite relations for attribute
        // rename. Inspect their AM identity before entering table-specific work.
        let guard =
            RelationGuard::open_relation(oid, pg_sys::NoLock as pg_sys::LOCKMODE)?;
        Ok(guard.as_handle().is_iceberg().then_some(guard))
    }
}

impl UtilityHook for RenameColumnHook {
    fn name(&self) -> &'static str {
        "iceberg rename column schema evolution"
    }

    fn on_pre(&self, context: &mut UtilityNode) -> Result<(), UtilityHookError> {
        let stmt = context
            .cast::<RenameStmtNode>()
            .expect("Hook registered for T_RenameStmt");
        if stmt.renameType != pg_sys::ObjectType::OBJECT_COLUMN {
            return Ok(());
        }
        let Some(target) = (unsafe { RenameColumnTarget::resolve(stmt.relation) })?
        else {
            return Ok(());
        };
        let Some(guard) = Self::iceberg_relation_guard(target.relation_oid())? else {
            return Ok(());
        };
        let update = Self::update_from_stmt(stmt)?;
        let rel = guard.as_handle();
        let target = SchemaEvolutionHook::bind(&rel)?;
        // SAFETY: a column rename always names its relation.
        let recurse = unsafe { (*stmt.relation).inh };
        target.preflight(&update, recurse)?;
        Ok(())
    }

    fn on_post(&self, context: &PostUtilityContext) -> Result<(), UtilityHookError> {
        let stmt = context
            .original_stmt()
            .cast::<RenameStmtNode>()
            .expect("Hook registered for T_RenameStmt");
        if stmt.renameType != pg_sys::ObjectType::OBJECT_COLUMN {
            return Ok(());
        }
        let oid =
            unsafe { range_var_get_relid(stmt.relation, pg_sys::NoLock as _, true) }?;
        if oid == pg_sys::InvalidOid {
            return Ok(());
        }
        let Some(guard) = Self::iceberg_relation_guard(oid)? else {
            return Ok(());
        };
        let update = Self::update_from_stmt(stmt)?;
        let rel = guard.as_handle();
        SchemaEvolutionHook::bind(&rel)?.stage(&update)?;
        Ok(())
    }
}
