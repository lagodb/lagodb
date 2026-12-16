//! Foreign DDL admission.

mod alter;
mod create;
mod drop;
mod server;

use core::ptr;

use lagodb_core::hooks::{
    PostUtilityContext, UtilityHook, UtilityHookError, UtilityNode, VacuumStmtNode,
    register_object_access_hook, register_utility_hook,
};
use pgrx::pg_sys;

use super::error::IcebergFdwError;
use super::provider::LagodbIceberg;
use alter::{IcebergStagedOptionsGuard, IcebergStagedSchemaGuard};
use create::IcebergForeignTableDdl;
use drop::IcebergForeignTableDropHook;
use server::IcebergCatalogServerDdlGuard;

struct IcebergForeignTableVacuumGuard;

impl UtilityHook for IcebergForeignTableVacuumGuard {
    fn name(&self) -> &'static str {
        "Iceberg foreign-table VACUUM guard"
    }

    fn on_pre(&self, statement: &mut UtilityNode) -> Result<(), UtilityHookError> {
        let vacuum = statement
            .cast_mut::<VacuumStmtNode>()
            .expect("hook is registered for VacuumStmt");
        if !vacuum.is_vacuumcmd {
            return Ok(());
        }
        let relation_count = unsafe { pg_sys::list_length(vacuum.rels) };
        for index in 0..relation_count {
            let relation = unsafe {
                &*pg_sys::list_nth(vacuum.rels, index)
                    .cast::<pg_sys::VacuumRelation>()
            };
            let relation_oid = unsafe {
                pg_sys::RangeVarGetRelidExtended(
                    relation.relation,
                    pg_sys::AccessShareLock as pg_sys::LOCKMODE,
                    pg_sys::RVROption::RVR_MISSING_OK,
                    None,
                    ptr::null_mut(),
                )
            };
            if relation_oid == pg_sys::InvalidOid
                || unsafe { pg_sys::get_rel_relkind(relation_oid) }
                    != pg_sys::RELKIND_FOREIGN_TABLE as i8
            {
                continue;
            }
            let foreign = unsafe { &*pg_sys::GetForeignTable(relation_oid) };
            if LagodbIceberg::handles_server(foreign.serverid) {
                return Err(IcebergFdwError::UnsupportedOperation {
                    operation: "VACUUM on an Iceberg foreign table",
                }
                .into());
            }
        }
        Ok(())
    }

    fn on_post(&self, _context: &PostUtilityContext) -> Result<(), UtilityHookError> {
        Ok(())
    }
}

pub(super) fn register() {
    register_object_access_hook(Box::new(IcebergForeignTableDdl));
    register_object_access_hook(Box::new(IcebergForeignTableDropHook));
    register_object_access_hook(Box::new(IcebergStagedSchemaGuard));
    register_object_access_hook(Box::new(IcebergStagedOptionsGuard));
    register_utility_hook(
        pg_sys::NodeTag::T_CreateForeignTableStmt,
        Box::new(IcebergForeignTableDdl),
    );
    register_utility_hook(
        pg_sys::NodeTag::T_AlterForeignServerStmt,
        Box::new(IcebergCatalogServerDdlGuard),
    );
    register_utility_hook(
        pg_sys::NodeTag::T_VacuumStmt,
        Box::new(IcebergForeignTableVacuumGuard),
    );
}
