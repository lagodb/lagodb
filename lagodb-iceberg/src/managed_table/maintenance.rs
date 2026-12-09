//! Iceberg logical table maintenance (VACUUM, compaction, expiration, inspection, worker).

mod cleanup;
mod commit_attempt;
pub(super) mod error;
mod injection_points;
mod inspection;
mod notification;
mod operations;
mod policy;
mod reachability;
mod rewrite_planner;
mod staged;
mod worker;
mod writer;

use std::ffi::CStr;

use lagodb_core::table_maintenance::{
    TableMaintenanceMetric, TableMaintenanceReport,
};

use crate::error::IcebergError;
use crate::managed_table::ManagedResult;

pub(super) use commit_attempt::{VacuumAttemptResult, VacuumCommitAttempt};
pub(super) use notification::AutomaticMaintenanceNotifier;
pub(super) use operations::IcebergTableMaintenance;
pub(super) use staged::PreparedVacuum;

/// Maintenance-local helper for recording statically bounded Iceberg provider metrics.
trait IcebergMaintenanceReportExt {
    fn record_metric(&mut self, name: &'static CStr, value: u64)
    -> ManagedResult<()>;
}

impl IcebergMaintenanceReportExt for TableMaintenanceReport {
    fn record_metric(
        &mut self,
        name: &'static CStr,
        value: u64,
    ) -> ManagedResult<()> {
        self.record_provider_metric(TableMaintenanceMetric { name, value })
            .map_err(|_| {
                IcebergError::InvariantViolated(
                    "Iceberg VACUUM exceeded its statically bounded provider metrics",
                )
                .into()
            })
    }
}
