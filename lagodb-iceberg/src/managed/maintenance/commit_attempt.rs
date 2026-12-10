//! One attempt to materialize and assess an Iceberg VACUUM commit.
//!
//! The value is deliberately rebuilt after every catalog CAS conflict. It owns
//! VACUUM action materialization, attempt-local reporting, reachability, and
//! cleanup registration once the catalog accepts the attempt.

use std::collections::HashSet;
use std::time::Instant;

use iceberg_lite::io::FileIO;
use iceberg_lite::table::Table;
use iceberg_lite::transaction::{ApplyTransactionAction, Transaction};
use lagodb_core::table_maintenance::TableMaintenanceReport;
use pgrx::pg_sys;

use crate::error::IcebergError;
use crate::managed::ManagedResult;
use crate::managed::catalog::metadata_table::MaintenanceScheduleUpdate;

use super::IcebergMaintenanceReportExt;
use super::cleanup::VacuumCleanup;
use super::error::IcebergVacuumError;
use super::policy::MaintenanceFollowUpSchedule;
use super::reachability::{CleanupCandidatePlanner, CleanupCandidates};
use super::staged::PreparedVacuum;

/// Assessment of one VACUUM attempt, completed once the catalog accepts it.
pub(in crate::managed) struct VacuumAttemptResult<'v> {
    vacuum: &'v PreparedVacuum,
    report: TableMaintenanceReport,
    cleanup_candidates: HashSet<String>,
    next_maintenance_due_at: Option<pg_sys::TimestampTz>,
}

impl VacuumAttemptResult<'_> {
    /// Catalog schedule transition for this finished VACUUM attempt against the
    /// metadata location it rebased on.
    pub(in crate::managed) fn completion_schedule(
        &self,
        latest_location: &str,
    ) -> MaintenanceScheduleUpdate {
        self.vacuum
            .completion_token
            .completion_schedule(latest_location, self.next_maintenance_due_at)
    }

    /// Register the attempt's cleanup candidates and report its success.
    pub(in crate::managed) fn complete(
        self,
        relid: pg_sys::Oid,
        file_io: &FileIO,
        commit_started: Instant,
    ) -> ManagedResult<()> {
        let Self {
            vacuum,
            mut report,
            cleanup_candidates,
            ..
        } = self;
        report.objects_scheduled_for_deletion =
            u64::try_from(cleanup_candidates.len()).map_err(|_| {
                IcebergVacuumError::resource_limit(
                    "cleanup candidate count does not fit u64",
                )
            })?;
        VacuumCleanup::register(relid, file_io, cleanup_candidates)?
            .record(&mut report)?;
        report.record_metric(
            c"commit_ms",
            u64::try_from(commit_started.elapsed().as_millis()).map_err(|_| {
                IcebergVacuumError::resource_limit(
                    "VACUUM commit duration does not fit u64 milliseconds",
                )
            })?,
        )?;
        vacuum.report_success(&report);
        Ok(())
    }
}

/// `'v` borrows the prepared VACUUM, which outlives every attempt; `'a`
/// borrows attempt-local catalog state.
pub(in crate::managed) struct VacuumCommitAttempt<'v, 'a> {
    vacuum: &'v PreparedVacuum,
    base_table: &'a Table,
    latest_metadata_location: &'a str,
    retry_count: u32,
}

impl<'v, 'a> VacuumCommitAttempt<'v, 'a> {
    pub(in crate::managed) fn new(
        vacuum: &'v PreparedVacuum,
        base_table: &'a Table,
        latest_metadata_location: &'a str,
        retry_count: u32,
    ) -> Self {
        Self {
            vacuum,
            base_table,
            latest_metadata_location,
            retry_count,
        }
    }

    pub(in crate::managed) fn apply_actions(
        &self,
        mut transaction: Transaction,
    ) -> ManagedResult<Transaction> {
        self.vacuum
            .owned_table_root
            .ensure_table_location(self.base_table.metadata().location())?;
        self.vacuum
            .owned_table_root
            .ensure_path(self.latest_metadata_location)?;

        if let Some(rewrite) = &self.vacuum.rewrite {
            transaction = transaction
                .rewrite_files(
                    rewrite.starting_snapshot_id,
                    rewrite.starting_sequence_number,
                )
                .rewrite_data_files(
                    rewrite.input_files.clone(),
                    rewrite.output_files.clone(),
                )
                .rewrite_delete_file_identities(
                    rewrite.materialized_delete_identities.clone(),
                )
                .apply(transaction)?;
        }
        if let Some(manifests) = self.vacuum.manifest_rewrite {
            transaction = transaction
                .rewrite_manifests(
                    manifests.min_count_to_merge,
                    manifests.target_size_bytes,
                )
                .apply(transaction)?;
        }
        transaction = transaction
            .expire_snapshots()
            .with_as_of_ms(self.vacuum.expiration.as_of_ms)
            .apply(transaction)?;
        Ok(transaction)
    }

    pub(in crate::managed) fn finish(
        &self,
        updated_table: &Table,
    ) -> ManagedResult<VacuumAttemptResult<'v>> {
        let new_metadata_location = updated_table.metadata_location().ok_or(
            IcebergError::InvariantViolated(
                "materialized Iceberg table has no metadata location",
            ),
        )?;
        self.vacuum
            .owned_table_root
            .ensure_table_location(updated_table.metadata().location())?;
        self.vacuum
            .owned_table_root
            .ensure_path(new_metadata_location)?;

        let mut report = self.vacuum.report.clone();
        self.record_snapshot_report(updated_table, &mut report)?;
        report.cas_retries = u64::from(self.retry_count);
        let validation_conflicts = report.cas_retries;
        report.record_metric(c"validation_conflicts", validation_conflicts)?;

        let cleanup_started = Instant::now();
        let orphan_cutoff = self
            .vacuum
            .orphan_cleanup
            .map(|orphan| orphan.older_than_ms);
        let (expiration_candidates, orphan_candidates) = if new_metadata_location
            != self.latest_metadata_location
            || orphan_cutoff.is_some()
        {
            CleanupCandidatePlanner::default().cleanup_candidates(
                self.base_table,
                updated_table,
                orphan_cutoff,
                &self.vacuum.owned_table_root,
            )?
        } else {
            (CleanupCandidates::default(), HashSet::new())
        };
        self.record_cleanup_report(
            &mut report,
            &expiration_candidates,
            orphan_cutoff.map(|_| orphan_candidates.len()),
            cleanup_started,
        )?;
        let mut cleanup_candidates = expiration_candidates.paths;
        cleanup_candidates.extend(orphan_candidates);
        let next_maintenance_due_at = MaintenanceFollowUpSchedule::next_due_at(
            updated_table.metadata(),
            self.vacuum.has_more_compaction_work,
        )?;

        Ok(VacuumAttemptResult {
            vacuum: self.vacuum,
            report,
            cleanup_candidates,
            next_maintenance_due_at,
        })
    }

    fn record_snapshot_report(
        &self,
        updated_table: &Table,
        report: &mut TableMaintenanceReport,
    ) -> ManagedResult<()> {
        let base_snapshot_ids: HashSet<i64> = self
            .base_table
            .metadata()
            .snapshots()
            .map(|snapshot| snapshot.snapshot_id())
            .collect();
        let expired_snapshot_count = self
            .base_table
            .metadata()
            .snapshots()
            .filter(|snapshot| {
                updated_table
                    .metadata()
                    .snapshot_by_id(snapshot.snapshot_id())
                    .is_none()
            })
            .count();
        report.snapshots_expired =
            u64::try_from(expired_snapshot_count).map_err(|_| {
                IcebergVacuumError::resource_limit(
                    "expired snapshot count does not fit u64",
                )
            })?;
        let expired_refs = self
            .base_table
            .metadata()
            .snapshot_references()
            .filter(|(name, _)| {
                updated_table.metadata().snapshot_reference(name).is_none()
            })
            .count();
        report.record_metric(
            c"expired_refs",
            u64::try_from(expired_refs).map_err(|_| {
                IcebergVacuumError::resource_limit(
                    "expired reference count does not fit u64",
                )
            })?,
        )?;

        let created_snapshot_count = updated_table
            .metadata()
            .snapshots()
            .filter(|snapshot| !base_snapshot_ids.contains(&snapshot.snapshot_id()))
            .count();
        let rewrite_snapshot_count = usize::from(self.vacuum.rewrite.is_some());
        if self.vacuum.manifest_rewrite.is_some()
            && created_snapshot_count > rewrite_snapshot_count
        {
            let current = updated_table.metadata().current_snapshot().ok_or(
                IcebergError::InvariantViolated(
                    "manifest rewrite committed without a current snapshot",
                ),
            )?;
            let manifests = current.load_manifest_list(
                updated_table.file_io(),
                &updated_table.metadata_ref(),
            )?;
            let rewritten = manifests
                .entries()
                .iter()
                .filter(|manifest| {
                    manifest.added_snapshot_id == current.snapshot_id()
                })
                .count();
            report.manifests_rewritten = u64::try_from(rewritten).map_err(|_| {
                IcebergVacuumError::resource_limit(
                    "rewritten manifest count does not fit u64",
                )
            })?;
        }
        Ok(())
    }

    fn record_cleanup_report(
        &self,
        report: &mut TableMaintenanceReport,
        expiration: &CleanupCandidates,
        orphan_count: Option<usize>,
        started: Instant,
    ) -> ManagedResult<()> {
        report.record_metric(
            c"expiration_unreachable_objects",
            u64::try_from(expiration.paths.len()).map_err(|_| {
                IcebergVacuumError::resource_limit(
                    "expiration cleanup count does not fit u64",
                )
            })?,
        )?;
        for (name, value) in [
            (c"unreachable_data_files", expiration.data),
            (c"unreachable_delete_files", expiration.delete),
            (c"unreachable_manifests", expiration.manifest),
            (c"unreachable_manifest_lists", expiration.manifest_list),
            (c"unreachable_statistics", expiration.statistics),
            (c"unreachable_metadata_files", expiration.metadata),
        ] {
            report.record_metric(name, value)?;
        }
        if let Some(orphan_count) = orphan_count {
            report.record_metric(
                c"orphan_candidates",
                u64::try_from(orphan_count).map_err(|_| {
                    IcebergVacuumError::resource_limit(
                        "orphan candidate count does not fit u64",
                    )
                })?,
            )?;
        }
        report.record_metric(
            c"cleanup_candidate_planning_ms",
            u64::try_from(started.elapsed().as_millis()).map_err(|_| {
                IcebergVacuumError::resource_limit(
                    "cleanup planning duration does not fit u64 milliseconds",
                )
            })?,
        )
    }
}
