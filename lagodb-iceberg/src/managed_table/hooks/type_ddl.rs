//! Type DDL guards for enums and composite types referenced by managed Iceberg columns.
//!
//! Enum labels are persisted as text, and composite layouts are materialized in
//! Iceberg struct schemas; mutating either requires rewriting storage.

use std::ptr;

use lagodb_core::catalog::TypeDependencies;
use lagodb_core::handles::RelationGuard;
use lagodb_core::hooks::{
    AlterEnumStmtNode, HookError, ObjectAccessEvent, ObjectAccessHookError,
    PostUtilityContext, UtilityHook, UtilityHookError, UtilityNode,
    register_utility_hook,
};
use pgrx::{pg_sys, prelude::PgSqlErrorCode};

use crate::managed_table::catalog::IcebergAccessMethod;

struct IcebergEnumHook;

impl UtilityHook for IcebergEnumHook {
    fn name(&self) -> &'static str {
        "iceberg enum storage"
    }

    fn on_pre(&self, context: &mut UtilityNode) -> Result<(), UtilityHookError> {
        let stmt = context
            .cast::<AlterEnumStmtNode>()
            .expect("registered for AlterEnumStmt");
        // ADD VALUE preserves all stored labels and remains a native PG DDL.
        if stmt.oldVal.is_null() {
            return Ok(());
        }
        let Some(am) = IcebergAccessMethod::oid() else {
            return Ok(());
        };
        let oid = unsafe {
            let name = pg_sys::makeTypeNameFromNameList(stmt.typeName);
            let oid = pg_sys::typenameTypeId(ptr::null_mut(), name);
            // Same lock as RenameEnumLabel; serialize with managed schema
            // admission before inspecting the committed dependency graph.
            pg_sys::LockDatabaseObject(
                pg_sys::TypeRelationId,
                oid,
                0,
                pg_sys::ExclusiveLock as pg_sys::LOCKMODE,
            );
            oid
        };
        if TypeDependencies::used_by_access_method(oid, am)? {
            return Err(HookError::with_code(
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                "cannot rename an enum value used by a managed Iceberg column",
            ));
        }
        Ok(())
    }

    fn on_post(&self, _context: &PostUtilityContext) -> Result<(), UtilityHookError> {
        // This guard rejects managed label renames before PostgreSQL executes
        // them. Accepted enum DDL leaves stored labels unchanged, so it needs
        // no Iceberg storage update after execution.
        Ok(())
    }
}

pub(super) struct CompositeTypeGuard;

impl CompositeTypeGuard {
    /// Keep a referenced composite's layout fixed until nested schema evolution
    /// is supported. PG emits PostCreate for ADD ATTRIBUTE, Drop for deletion
    /// (including dependency-driven deletion), and PostAlter for rename/type
    /// changes. The SQL command being ALTER TYPE does not imply PostAlter.
    ///
    /// Caller guarantees `event` belongs to `RelationRelationId`.
    pub(super) fn check_attribute_change(
        event: &ObjectAccessEvent<'_>,
    ) -> Result<(), ObjectAccessHookError> {
        let oid = match event {
            ObjectAccessEvent::PostCreate {
                object_id, sub_id, ..
            }
            | ObjectAccessEvent::PostAlter {
                object_id, sub_id, ..
            }
            | ObjectAccessEvent::Drop {
                object_id, sub_id, ..
            } if *sub_id > 0 => *object_id,
            // Whole-object deletion remains the responsibility of PG dependency
            // handling and the existing managed table deletion policy.
            _ => return Ok(()),
        };
        // SAFETY: oid identifies the attribute's relation on the backend thread.
        // PG holds its DDL lock, including for dependency-driven attribute drops.
        if unsafe { pg_sys::get_rel_relkind(oid) as u8 }
            != pg_sys::RELKIND_COMPOSITE_TYPE
        {
            return Ok(());
        }
        let Some(am) = IcebergAccessMethod::oid() else {
            return Ok(());
        };
        let relation = RelationGuard::open_relation(oid, pg_sys::NoLock as _)?;
        let type_oid = relation.as_handle().row_type_oid();
        // Only the existing type identity and its dependents are needed, not
        // the changed attribute's pre-command-counter-increment catalog tuple.
        // Reject through the existing FFI boundary so PG rolls back the DDL.
        if TypeDependencies::used_by_access_method(type_oid, am)? {
            return Err(HookError::with_code(
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                "cannot alter a composite attribute used by a managed Iceberg column",
            ));
        }
        Ok(())
    }
}

pub(super) fn init_hook() {
    register_utility_hook(
        pg_sys::NodeTag::T_AlterEnumStmt,
        Box::new(IcebergEnumHook),
    );
}
