use std::rc::Rc;
use std::time::Instant;

use iceberg_lite::io::FileIO;
use iceberg_lite::table::Table;
use lagodb_core::handles::RelationHandle;
use lagodb_core::table_maintenance::{
    TableMaintenanceMode, TableMaintenanceReport, TableMaintenanceRequest,
    TableMaintenanceStats,
};

use crate::managed::ManagedResult;
use crate::managed::catalog::identity::IcebergTableId;
use crate::managed::catalog::metadata_table::{
    MaintenanceCandidate, MaintenanceCompletionToken,
};
use crate::managed::options::IcebergTableOptions;
use crate::managed::storage::{ManagedTableLocation, StorageContext};
use crate::managed::transaction::{LoadedTableMetadata, ManagedTransaction};

use super::IcebergMaintenanceReportExt;
use super::error::IcebergVacuumError;
use super::injection_points::IcebergInjectionPoints;
use super::inspection::IcebergTableInspection;
use super::policy::{ManagedTableRoot, VacuumPolicy};
use super::rewrite_planner::DataFileRewritePlanner;
use super::staged::{
    PreparedExpiration, PreparedManifestRewrite, PreparedOrphanPolicy,
    PreparedRewrite, PreparedVacuum,
};
use super::writer::RewriteGroupWriter;

/// Outcome of one scheduler-selected maintenance run.
pub(super) enum MaintenanceExecution {
    Executed,
    StaleCandidate,
}

/// Relation state loaded for one maintenance run before any work is planned.
struct MaintenanceTarget {
    expected_table_location: String,
    file_io: FileIO,
    tracker: Rc<ManagedTransaction>,
    loaded: LoadedTableMetadata,
    completion_token: MaintenanceCompletionToken,
}

impl MaintenanceTarget {
    fn load(request: &TableMaintenanceRequest<'_>) -> ManagedResult<Self> {
        if request.relation.toast_relation_oid().is_some() {
            return Err(IcebergVacuumError::UnexpectedToastRelation {
                relid: request.relation.oid(),
            }
            .into());
        }

        let expected_table_location =
            ManagedTableLocation::for_relation(request.relation)?.into_string();
        let storage = StorageContext::for_write(request.relation)?;
        let file_io = storage.into_file_io();
        let tracker = ManagedTransaction::current();
        let loaded = tracker.begin_table_modify(request.relation.oid(), &file_io)?;
        let completion_token = MaintenanceCompletionToken {
            metadata_location: loaded.location.clone(),
            maintenance_due_at: loaded.maintenance_due_at,
        };
        Ok(Self {
            expected_table_location,
            file_io,
            tracker,
            loaded,
            completion_token,
        })
    }
}

/// Iceberg maintenance execution and storage statistics shared by the provider
/// and the automatic maintenance worker.
pub(in crate::managed) struct IcebergTableMaintenance;

impl IcebergTableMaintenance {
    /// Explicit VACUUM of one relation.
    pub(in crate::managed) fn execute(
        request: TableMaintenanceRequest<'_>,
    ) -> ManagedResult<TableMaintenanceReport> {
        let target = MaintenanceTarget::load(&request)?;
        Self::run(request, target)
    }

    /// Scheduler-selected maintenance runs only while the catalog still holds
    /// the metadata location and deadline the scheduler selected.
    pub(super) fn execute_scheduled(
        request: TableMaintenanceRequest<'_>,
        candidate: &MaintenanceCandidate,
    ) -> ManagedResult<MaintenanceExecution> {
        let target = MaintenanceTarget::load(&request)?;
        if !candidate.matches(&target.completion_token) {
            return Ok(MaintenanceExecution::StaleCandidate);
        }
        Self::run(request, target).map(|_| MaintenanceExecution::Executed)
    }

    fn run(
        request: TableMaintenanceRequest<'_>,
        target: MaintenanceTarget,
    ) -> ManagedResult<TableMaintenanceReport> {
        let MaintenanceTarget {
            expected_table_location,
            file_io,
            tracker,
            loaded,
            completion_token,
        } = target;
        let owned_table_root = ManagedTableRoot::new(
            expected_table_location,
            loaded.metadata.location(),
        )?;
        owned_table_root.ensure_path(&loaded.location)?;
        let table = Table::builder()
            .metadata_location(loaded.location)
            .metadata(loaded.metadata)
            .identifier(
                IcebergTableId::for_relation(request.relation.oid())
                    .into_table_ident(),
            )
            .file_io(file_io.clone())
            .build()?;

        let policy =
            VacuumPolicy::new(request.mode, request.command_time, request.budget);
        let planning_started = Instant::now();
        let plan = DataFileRewritePlanner::plan(&table, policy, &owned_table_root)?;
        let planning_ms = u64::try_from(planning_started.elapsed().as_millis())
            .map_err(|_| {
                IcebergVacuumError::resource_limit(
                    "VACUUM planning duration does not fit u64 milliseconds",
                )
            })?;
        let policy = plan.policy;
        let starting_snapshot_id = plan.starting_snapshot_id;
        let starting_sequence_number = plan.starting_sequence_number;
        let materialized_delete_identities = plan.materialized_delete_identities;
        let planning_metrics = plan.metrics;
        let writer_properties =
            IcebergTableOptions::writer_properties(request.relation)?;
        let mut report = TableMaintenanceReport::default();
        for (name, value) in [
            (c"scanned_manifests", planning_metrics.scanned_manifests),
            (c"scanned_data_files", planning_metrics.scanned_data_files),
            (
                c"scanned_delete_files",
                planning_metrics.scanned_delete_files,
            ),
            (c"eligible_groups", planning_metrics.eligible_groups),
            (c"eligible_files", planning_metrics.eligible_files),
            (c"eligible_bytes", planning_metrics.eligible_bytes),
            (c"selected_groups", planning_metrics.selected_groups),
            (c"selected_files", planning_metrics.selected_files),
            (c"selected_bytes", planning_metrics.selected_bytes),
        ] {
            report.record_metric(name, value)?;
        }
        report.record_metric(c"data_file_rewrite_planning_ms", planning_ms)?;
        let mut input_files = Vec::new();
        let mut output_files = Vec::new();
        let mut rewritten_rows = 0_u64;
        let rewrite_started = Instant::now();
        if policy.compact_data_files {
            for group in plan.rewrite_groups {
                let outputs =
                    RewriteGroupWriter::rewrite(&table, &group, &writer_properties)?;
                report.groups_rewritten =
                    report.groups_rewritten.checked_add(1).ok_or_else(|| {
                        IcebergVacuumError::resource_limit(
                            "rewrite group count overflow",
                        )
                    })?;
                report.input_objects = report
                    .input_objects
                    .checked_add(u64::try_from(group.inputs.len()).map_err(|_| {
                        IcebergVacuumError::resource_limit(
                            "input file count does not fit u64",
                        )
                    })?)
                    .ok_or_else(|| {
                        IcebergVacuumError::resource_limit(
                            "input file count overflow",
                        )
                    })?;
                report.input_bytes = report
                    .input_bytes
                    .checked_add(group.input_bytes)
                    .ok_or_else(|| {
                        IcebergVacuumError::resource_limit(
                            "input byte count overflow",
                        )
                    })?;
                report.output_objects = report
                    .output_objects
                    .checked_add(u64::try_from(outputs.len()).map_err(|_| {
                        IcebergVacuumError::resource_limit(
                            "output file count does not fit u64",
                        )
                    })?)
                    .ok_or_else(|| {
                        IcebergVacuumError::resource_limit(
                            "output file count overflow",
                        )
                    })?;
                let output_bytes = outputs
                    .iter()
                    .try_fold(0_u64, |bytes, file| {
                        bytes.checked_add(file.file_size_in_bytes())
                    })
                    .ok_or_else(|| {
                        IcebergVacuumError::resource_limit(
                            "output byte count overflow",
                        )
                    })?;
                let output_rows = outputs
                    .iter()
                    .try_fold(0_u64, |rows, file| {
                        rows.checked_add(file.record_count())
                    })
                    .ok_or_else(|| {
                        IcebergVacuumError::resource_limit(
                            "rewritten row count overflow",
                        )
                    })?;
                rewritten_rows =
                    rewritten_rows.checked_add(output_rows).ok_or_else(|| {
                        IcebergVacuumError::resource_limit(
                            "rewritten row count overflow",
                        )
                    })?;
                report.output_bytes = report
                    .output_bytes
                    .checked_add(output_bytes)
                    .ok_or_else(|| {
                    IcebergVacuumError::resource_limit("output byte count overflow")
                })?;
                input_files.extend(group.inputs.into_iter().map(|input| input.file));
                output_files.extend(outputs);
            }
        }
        if !output_files.is_empty() {
            IcebergInjectionPoints::VACUUM_AFTER_REWRITE.run();
        }
        report.record_metric(c"rewritten_rows", rewritten_rows)?;
        report.record_metric(
            c"rewrite_ms",
            u64::try_from(rewrite_started.elapsed().as_millis()).map_err(|_| {
                IcebergVacuumError::resource_limit(
                    "VACUUM rewrite duration does not fit u64 milliseconds",
                )
            })?,
        )?;

        let rewrite = match starting_snapshot_id {
            Some(starting_snapshot_id) if !input_files.is_empty() => {
                Some(PreparedRewrite {
                    starting_snapshot_id,
                    starting_sequence_number,
                    input_files,
                    output_files,
                    materialized_delete_identities,
                })
            }
            _ => None,
        };
        let orphan_cleanup = if request.mode == TableMaintenanceMode::Full {
            Some(PreparedOrphanPolicy {
                older_than_ms: policy
                    .command_time
                    .unix_epoch_ms()
                    .checked_sub(policy.orphan_retention_ms)
                    .ok_or_else(|| {
                        IcebergVacuumError::resource_limit(
                            "orphan retention cutoff underflow",
                        )
                    })?,
            })
        } else {
            None
        };
        if let Some(orphan_cleanup) = orphan_cleanup {
            report.record_metric(
                c"orphan_cutoff_ms",
                u64::try_from(orphan_cleanup.older_than_ms).map_err(|_| {
                    IcebergVacuumError::invalid_policy(
                        "orphan cutoff predates the Unix epoch",
                    )
                })?,
            )?;
        }
        let properties = table.metadata().table_properties();
        let manifest_rewrite = if request.mode == TableMaintenanceMode::Full
            || properties.manifest_merge_enabled()?
        {
            Some(PreparedManifestRewrite {
                min_count_to_merge: properties.manifest_min_count_to_merge()?,
                target_size_bytes: properties.manifest_target_size_bytes()?,
            })
        } else {
            None
        };
        let has_more_compaction_work =
            planning_metrics.selected_groups < planning_metrics.eligible_groups;
        tracker.stage_vacuum(
            request.relation.oid(),
            PreparedVacuum {
                completion_token,
                owned_table_root,
                rewrite,
                has_more_compaction_work,
                expiration: PreparedExpiration {
                    as_of_ms: policy.command_time.unix_epoch_ms(),
                },
                manifest_rewrite,
                orphan_cleanup,
                verbose: request.options.verbose,
                report: report.clone(),
            },
            &file_io,
        )?;
        Ok(report)
    }

    pub(in crate::managed) fn inspect(
        relation: &RelationHandle<'_>,
    ) -> ManagedResult<TableMaintenanceStats> {
        IcebergTableInspection::inspect(relation)
    }
}
