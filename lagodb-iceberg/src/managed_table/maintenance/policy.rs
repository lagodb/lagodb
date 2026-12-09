//! Table-root containment guard and command-level VACUUM policy.

use lagodb_core::table_maintenance::{
    TableMaintenanceBudget, TableMaintenanceCommandTime, TableMaintenanceMode,
};

use crate::managed_table::ManagedResult;
use crate::managed_table::gucs::{
    vacuum_compact_data_files, vacuum_orphan_retention_ms,
};

use super::error::IcebergVacuumError;

#[derive(Clone, Debug)]
pub(super) struct ManagedTableRoot {
    root: String,
    child_prefix: String,
}

impl ManagedTableRoot {
    pub(super) fn new(expected: String, actual: &str) -> ManagedResult<Self> {
        let root = expected.trim_end_matches('/').to_owned();
        if root.is_empty()
            || root.split('/').any(|segment| segment == "..")
            || actual.trim_end_matches('/') != root
        {
            return Err(IcebergVacuumError::UnsafePath(actual.to_owned()).into());
        }
        let child_prefix = format!("{root}/");
        Ok(Self { root, child_prefix })
    }

    pub(super) fn ensure_table_location(&self, location: &str) -> ManagedResult<()> {
        if location.trim_end_matches('/') != self.root {
            return Err(IcebergVacuumError::UnsafePath(location.to_owned()).into());
        }
        Ok(())
    }

    pub(super) fn ensure_path(&self, path: &str) -> ManagedResult<()> {
        if path.split('/').any(|segment| segment == "..")
            || !path.starts_with(&self.child_prefix)
        {
            return Err(IcebergVacuumError::UnsafePath(path.to_owned()).into());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct VacuumPolicy {
    pub(super) mode: TableMaintenanceMode,
    pub(super) command_time: TableMaintenanceCommandTime,
    pub(super) budget: TableMaintenanceBudget,
    pub(super) compact_data_files: bool,
    pub(super) orphan_retention_ms: i64,
}

impl VacuumPolicy {
    pub(super) fn new(
        mode: TableMaintenanceMode,
        command_time: TableMaintenanceCommandTime,
        budget: TableMaintenanceBudget,
    ) -> Self {
        Self {
            mode,
            command_time,
            budget: budget.without_soft_limit(mode),
            compact_data_files: mode == TableMaintenanceMode::Full
                || vacuum_compact_data_files(),
            orphan_retention_ms: vacuum_orphan_retention_ms(),
        }
    }
}
