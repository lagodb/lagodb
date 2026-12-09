//! Relation placement policy for volume-backed tablespaces.

use lagodb_core::catalog::{CatalogSnapshot, RelationCatalogEntry};
use lagodb_core::hooks::{HookError, ObjectAccessHookError};
use lagodb_core::storage::tablespace::TablespaceStorage;
use pgrx::pg_sys;
use pgrx::prelude::PgSqlErrorCode;

use crate::managed_table::catalog::IcebergAccessMethod;

pub(super) struct VolumeTablespacePolicy;

impl VolumeTablespacePolicy {
    pub(super) fn enforce_relation_placement(
        oid: pg_sys::Oid,
    ) -> Result<(), ObjectAccessHookError> {
        // PostgreSQL invokes PostCreate and PostAlter before the next
        // command-counter increment. SnapshotSelf is therefore required to
        // observe the pg_class row created or updated by the current command.
        let relation = RelationCatalogEntry::find(oid, CatalogSnapshot::SelfVisible)?
            .ok_or_else(|| {
                HookError::with_code(
                    PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                    format!("could not find pg_class tuple for relation {oid}"),
                )
            })?;
        let relkind = relation.relkind() as u8;
        if !matches!(
            relkind,
            pg_sys::RELKIND_RELATION
                | pg_sys::RELKIND_PARTITIONED_TABLE
                | pg_sys::RELKIND_MATVIEW
                | pg_sys::RELKIND_INDEX
                | pg_sys::RELKIND_PARTITIONED_INDEX
                | pg_sys::RELKIND_SEQUENCE
                | pg_sys::RELKIND_TOASTVALUE
        ) {
            return Ok(());
        }

        if !TablespaceStorage::is_object_backed(relation.tablespace().resolved_oid())?
        {
            return Ok(());
        }
        let is_managed_iceberg = relkind == pg_sys::RELKIND_RELATION
            && IcebergAccessMethod::matches_oid(relation.access_method_oid());
        if !is_managed_iceberg {
            return Err(HookError::with_code(
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                "volume-backed tablespaces may only contain managed Iceberg tables",
            ));
        }
        Ok(())
    }
}
