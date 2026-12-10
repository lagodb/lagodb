//! Transaction-staged VACUUM payloads carried into top-level pre-commit.

use std::fmt::Write;

use iceberg_lite::overlay::DeleteFileIdentity;
use iceberg_lite::spec::DataFile;
use lagodb_core::diag::report_notice;
use lagodb_core::table_maintenance::TableMaintenanceReport;

use crate::managed::ManagedTableError;
use crate::managed::catalog::metadata_table::MaintenanceCompletionToken;
use crate::write::ExclusiveTransactionAction;

use super::error::IcebergVacuumError;
use super::policy::ManagedTableRoot;

#[derive(Clone, Debug)]
pub(super) struct PreparedRewrite {
    pub(super) starting_snapshot_id: i64,
    pub(super) starting_sequence_number: i64,
    pub(super) input_files: Vec<DataFile>,
    pub(super) output_files: Vec<DataFile>,
    pub(super) materialized_delete_identities: Vec<DeleteFileIdentity>,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct PreparedExpiration {
    pub(super) as_of_ms: i64,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct PreparedManifestRewrite {
    pub(super) min_count_to_merge: usize,
    pub(super) target_size_bytes: u64,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct PreparedOrphanPolicy {
    pub(super) older_than_ms: i64,
}

#[derive(Clone, Debug)]
pub(in crate::managed) struct PreparedVacuum {
    pub(super) completion_token: MaintenanceCompletionToken,
    pub(super) owned_table_root: ManagedTableRoot,
    pub(super) rewrite: Option<PreparedRewrite>,
    pub(super) has_more_compaction_work: bool,
    pub(super) expiration: PreparedExpiration,
    pub(super) manifest_rewrite: Option<PreparedManifestRewrite>,
    pub(super) orphan_cleanup: Option<PreparedOrphanPolicy>,
    pub(super) verbose: bool,
    pub(super) report: TableMaintenanceReport,
}

impl ExclusiveTransactionAction for PreparedVacuum {
    type Error = ManagedTableError;

    fn conflict_error(&self) -> ManagedTableError {
        IcebergVacuumError::ActionConflict.into()
    }
}

impl PreparedVacuum {
    pub(super) fn report_success(&self, report: &TableMaintenanceReport) {
        if self.verbose {
            report_notice(format_args!(
                "Iceberg VACUUM: groups={}, input_files={}, input_bytes={}, output_files={}, output_bytes={}, expired_snapshots={}, rewritten_manifests={}, queued_deletions={}, cas_retries={}",
                report.groups_rewritten,
                report.input_objects,
                report.input_bytes,
                report.output_objects,
                report.output_bytes,
                report.snapshots_expired,
                report.manifests_rewritten,
                report.objects_scheduled_for_deletion,
                report.cas_retries,
            ));
            if !report.provider_metrics().is_empty() {
                let mut metrics = String::new();
                for (index, metric) in report.provider_metrics().iter().enumerate() {
                    if index != 0 {
                        metrics.push_str(", ");
                    }
                    let _ = write!(
                        metrics,
                        "{}={}",
                        metric.name.to_string_lossy(),
                        metric.value
                    );
                }
                report_notice(format_args!("Iceberg VACUUM stages: {metrics}"));
            }
        }
    }
}
