//! Single `RelationRelationId` object-access router for managed Iceberg policies.

use lagodb_core::hooks::{
    self, OBJECT_ACCESS_DROP, OBJECT_ACCESS_POST_ALTER, OBJECT_ACCESS_POST_CREATE,
    ObjectAccessEvent, ObjectAccessFilter, ObjectAccessHook, ObjectAccessHookError,
};
use pgrx::pg_sys;

use super::table_ddl::ManagedRelationDrop;
use super::tablespace_policy::VolumeTablespacePolicy;
use super::type_ddl::CompositeTypeGuard;

struct RelationObjectAccessHook;

impl ObjectAccessHook for RelationObjectAccessHook {
    fn filter(&self) -> ObjectAccessFilter {
        ObjectAccessFilter::new(
            OBJECT_ACCESS_DROP | OBJECT_ACCESS_POST_CREATE | OBJECT_ACCESS_POST_ALTER,
        )
        .for_class(pg_sys::RelationRelationId)
    }

    fn on_access(
        &self,
        event: &mut ObjectAccessEvent<'_>,
    ) -> Result<(), ObjectAccessHookError> {
        // Composite relations do not use the Iceberg AM themselves. Enforce
        // their dependent storage contract before the table-specific dispatch.
        CompositeTypeGuard::check_attribute_change(event)?;
        match event {
            ObjectAccessEvent::PostCreate {
                object_id,
                sub_id: 0,
                ..
            }
            | ObjectAccessEvent::PostAlter {
                object_id,
                sub_id: 0,
                ..
            } => {
                VolumeTablespacePolicy::enforce_relation_placement(*object_id)?;
            }
            ObjectAccessEvent::Drop {
                object_id, sub_id, ..
            } if *sub_id > 0 => {
                ManagedRelationDrop::on_column_drop(*object_id, *sub_id)?;
            }
            // sub_id == 0 means the main relation, not a column.
            ObjectAccessEvent::Drop {
                object_id,
                sub_id: 0,
                ..
            } => {
                ManagedRelationDrop::on_relation_drop(*object_id)?;
            }
            _ => {}
        }

        Ok(())
    }
}

pub(super) fn init_hook() {
    hooks::register_object_access_hook(Box::new(RelationObjectAccessHook));
}
