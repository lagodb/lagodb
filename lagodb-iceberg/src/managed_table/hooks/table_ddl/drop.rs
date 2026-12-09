//! Relation and column `OAT_DROP` handlers for managed Iceberg tables.

use lagodb_core::handles::RelationGuard;
use lagodb_core::hooks::{HookError, ObjectAccessHookError};
use pgrx::pg_sys;
use pgrx::prelude::PgSqlErrorCode;

use super::column_drop_guard::ControlledColumnDrops;
use crate::managed_table::catalog::IcebergRelationExt;
use crate::managed_table::ddl::drop::ManagedTableDrop;

pub(in super::super) struct ManagedRelationDrop;

impl ManagedRelationDrop {
    pub(in super::super) fn on_column_drop(
        oid: pg_sys::Oid,
        sub_id: i32,
    ) -> Result<(), ObjectAccessHookError> {
        let Some(guard) = Self::open_iceberg_relation(oid)? else {
            return Ok(());
        };
        if !ControlledColumnDrops::consume(oid, sub_id) {
            // TODO(schema-evolution): dependency-driven drops could be
            // supported by staging schema actions from actual OAT order.
            // Until that design handles multi-object CASCADE and avoids
            // duplicate ALTER TABLE staging, rejecting is required to
            // keep PostgreSQL and Iceberg schemas consistent.
            return Err(HookError::with_code(
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                format!(
                    "cannot drop column attribute {} from Iceberg relation \"{}\" outside supported ALTER TABLE DROP COLUMN",
                    sub_id,
                    guard
                        .as_handle()
                        .relation_name()
                        .as_c_str()
                        .to_string_lossy()
                ),
            ));
        }
        Ok(())
    }

    /// Handle DROP event for a relation by removing transactional catalog
    /// state and registering a pending storage delete for commit cleanup.
    pub(in super::super) fn on_relation_drop(
        oid: pg_sys::Oid,
    ) -> Result<(), ObjectAccessHookError> {
        let Some(guard) = Self::open_iceberg_relation(oid)? else {
            return Ok(());
        };
        ManagedTableDrop::for_relation(&guard.as_handle())?.stage()?;
        Ok(())
    }

    fn open_iceberg_relation(
        oid: pg_sys::Oid,
    ) -> Result<Option<RelationGuard>, ObjectAccessHookError> {
        // Check relation kind before opening to avoid "wrong object type"
        // errors when dropping indexes, sequences, etc.
        let relkind = unsafe { pg_sys::get_rel_relkind(oid) } as u8;
        if !matches!(relkind, pg_sys::RELKIND_RELATION | pg_sys::RELKIND_MATVIEW) {
            return Ok(None);
        }

        // OAT_DROP is called before the object is removed.
        let guard = RelationGuard::open_table(
            oid,
            pg_sys::AccessShareLock as pg_sys::LOCKMODE,
        )?;

        let is_iceberg = guard.as_handle().is_iceberg();

        Ok(is_iceberg.then_some(guard))
    }
}
