//! CREATE TABLE and CREATE TABLE AS / CREATE MATERIALIZED VIEW DDL hooks.

use std::ptr;

use lagodb_core::catalog::{CatalogSnapshot, RelationCatalogEntry};
use lagodb_core::handles::RelationGuard;
use lagodb_core::hooks::{
    CreateStmtNode, CreateTableAsStmtNode, HookError, OBJECT_ACCESS_POST_CREATE,
    ObjectAccessEvent, ObjectAccessFilter, ObjectAccessHook, ObjectAccessHookError,
    PostUtilityContext, UtilityHook, UtilityHookError, UtilityNode,
};
use lagodb_core::options::TableOptions;
use pgrx::pg_sys;
use pgrx::prelude::PgSqlErrorCode;

use super::PartitionedInheritance;
use super::column_types::ManagedColumnTypes;
use super::planning::IcebergStmtProbe;
use crate::create_command::CreateCommandStack;
use crate::managed_table::catalog::IcebergAccessMethod;
use crate::managed_table::catalog::table_creation::ManagedTableCreation;
use crate::managed_table::options::ICEBERG_TABLE_OPTIONS;

pub(super) struct IcebergTableHook;
pub(super) struct IcebergCreateTableAsGuard;

impl UtilityHook for IcebergTableHook {
    fn name(&self) -> &'static str {
        "iceberg table options"
    }

    fn on_pre(&self, context: &mut UtilityNode) -> Result<(), UtilityHookError> {
        let stmt = context
            .cast_mut::<CreateStmtNode>()
            .expect("Hook registered for T_CreateStmt");
        CreateCommandStack::begin();

        if !IcebergStmtProbe::create_stmt_may_use_iceberg(stmt) {
            return Ok(());
        }

        if stmt.oncommit == pg_sys::OnCommitAction::ONCOMMIT_DELETE_ROWS {
            return Err(HookError::with_code(
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                "Iceberg tables do not support ON COMMIT DELETE ROWS",
            ));
        }

        if !stmt.partspec.is_null() {
            // transformCreateStmt() would have rejected this combination.
            if unsafe { pg_sys::list_length(stmt.inhRelations) } > 0 {
                return Err(HookError::with_code(
                    PgSqlErrorCode::ERRCODE_INVALID_OBJECT_DEFINITION,
                    "cannot create partitioned table as inheritance child",
                ));
            }
            // Partitioning lives in Iceberg metadata, so PostgreSQL creates an
            // ordinary relation. on_post reads the clause from the original
            // statement, which was saved before this hook ran.
            stmt.partspec = ptr::null_mut();
        }

        ManagedColumnTypes::create(stmt)?;
        TableOptions::extract_from_stmt(stmt, ICEBERG_TABLE_OPTIONS)?;
        Ok(())
    }

    fn on_post(&self, context: &PostUtilityContext) -> Result<(), UtilityHookError> {
        let stmt = context
            .original_stmt()
            .cast::<CreateStmtNode>()
            .expect("Hook registered for T_CreateStmt");
        let Some(oid) = CreateCommandStack::finish() else {
            return Ok(());
        };

        // PostgreSQL retains the new relation's AccessExclusiveLock through
        // this post-hook. The OAT_POST_CREATE event supplied this exact OID.
        let guard =
            RelationGuard::open_table(oid, pg_sys::NoLock as pg_sys::LOCKMODE)?;
        let rel = guard.as_handle();

        let table_options =
            TableOptions::read_from_stmt(stmt, ICEBERG_TABLE_OPTIONS)?;
        // SAFETY: the saved statement outlives every post-hook.
        let partition_spec = unsafe { stmt.partspec.as_ref() };
        if partition_spec.is_some() {
            PartitionedInheritance::validate_created(&rel)?;
        }
        ManagedTableCreation::execute(&rel, table_options, partition_spec)?;
        Ok(())
    }
}

impl ObjectAccessHook for IcebergTableHook {
    fn filter(&self) -> ObjectAccessFilter {
        ObjectAccessFilter::new(OBJECT_ACCESS_POST_CREATE)
            .for_class(pg_sys::RelationRelationId)
    }

    fn on_access(
        &self,
        event: &mut ObjectAccessEvent<'_>,
    ) -> Result<(), ObjectAccessHookError> {
        let ObjectAccessEvent::PostCreate {
            object_id,
            sub_id: 0,
            arg,
            ..
        } = event
        else {
            return Ok(());
        };
        if arg.is_some_and(|arg| arg.is_internal)
            || !CreateCommandStack::has_pending()
        {
            return Ok(());
        }
        // heap_create_with_catalog publishes the target's pg_class row before
        // this event. SnapshotSelf identifies the relation created by this
        // command without repeating CREATE's name lookup in the post-hook.
        let relation =
            RelationCatalogEntry::find(*object_id, CatalogSnapshot::SelfVisible)?
                .expect("PostgreSQL post-create event identifies a live relation");
        if relation.relkind() as u8 == pg_sys::RELKIND_RELATION
            && IcebergAccessMethod::matches_oid(relation.access_method_oid())
        {
            CreateCommandStack::record_created(*object_id);
        }
        Ok(())
    }
}

impl UtilityHook for IcebergCreateTableAsGuard {
    fn name(&self) -> &'static str {
        "iceberg create table as guard"
    }

    fn on_pre(&self, context: &mut UtilityNode) -> Result<(), UtilityHookError> {
        let stmt = context
            .cast::<CreateTableAsStmtNode>()
            .expect("Hook registered for T_CreateTableAsStmt");

        if stmt.objtype != pg_sys::ObjectType::OBJECT_TABLE
            && stmt.objtype != pg_sys::ObjectType::OBJECT_MATVIEW
        {
            return Ok(());
        }

        if !IcebergStmtProbe::create_table_as_stmt_uses_iceberg(stmt) {
            return Ok(());
        }

        Err(HookError::with_code(
            PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
            "cannot use Iceberg table access method with CREATE TABLE AS or CREATE MATERIALIZED VIEW",
        ))
    }

    fn on_post(&self, _context: &PostUtilityContext) -> Result<(), UtilityHookError> {
        Ok(())
    }
}
