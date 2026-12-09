use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::time::Instant;

use iceberg_lite::io::FileIO;
use iceberg_lite::spec::DataContentType;
use iceberg_lite::table::Table;
use lagodb_core::handles::RelationHandle;
use lagodb_core::table_maintenance::{
    TableMaintenanceMode, TableMaintenanceReport, TableMaintenanceRequest,
    TableMaintenanceStats,
};

use crate::isolation::PgTransactionIsolation;
use crate::managed_table::ManagedResult;
use crate::managed_table::catalog::bridge::IcebergTableId;
use crate::managed_table::catalog::metadata_table::{
    IcebergMetadata, MaintenanceCandidate, MaintenanceCompletionToken,
};
use crate::managed_table::catalog::table_location::ManagedTableLocation;
use crate::managed_table::options::IcebergTableOptions;
use crate::managed_table::storage::StorageContext;
use crate::managed_table::transaction::{LoadedTableMetadata, ManagedTransaction};

use super::error::IcebergVacuumError;
use super::injection_points::IcebergInjectionPoints;
use super::planner::VacuumPlanner;
use super::types::{
    ManagedTableRoot, PreparedExpiration, PreparedManifestRewrite,
    PreparedOrphanPolicy, PreparedRewrite, PreparedVacuum, VacuumPolicy,
    record_metric,
};
use super::writer::RewriteGroupWriter;

/// Outcome of one scheduler-selected maintenance run.
pub(crate) enum MaintenanceExecution {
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
pub(crate) struct IcebergTableMaintenance;

impl IcebergTableMaintenance {
    fn checked_count(value: usize, description: &'static str) -> ManagedResult<u64> {
        Ok(u64::try_from(value).map_err(|_| {
            IcebergVacuumError::resource_limit(format!(
                "{description} does not fit u64"
            ))
        })?)
    }

    /// Explicit VACUUM of one relation.
    pub(crate) fn execute(
        request: TableMaintenanceRequest<'_>,
    ) -> ManagedResult<TableMaintenanceReport> {
        let target = MaintenanceTarget::load(&request)?;
        Self::run(request, target)
    }

    /// Scheduler-selected maintenance runs only while the catalog still holds
    /// the metadata location and deadline the scheduler selected.
    pub(crate) fn execute_scheduled(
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
        let plan = VacuumPlanner::plan(&table, policy, &owned_table_root)?;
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
            record_metric(&mut report, name, value)?;
        }
        record_metric(&mut report, c"planning_ms", planning_ms)?;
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
        record_metric(&mut report, c"rewritten_rows", rewritten_rows)?;
        record_metric(
            &mut report,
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
            record_metric(
                &mut report,
                c"orphan_cutoff_ms",
                u64::try_from(orphan_cleanup.older_than_ms).map_err(|_| {
                    IcebergVacuumError::invalid_policy(
                        "orphan cutoff predates the Unix epoch",
                    )
                })?,
            )?;
        }
        let manifest_rewrite = if request.mode == TableMaintenanceMode::Full {
            let properties = table.metadata().table_properties();
            Some(PreparedManifestRewrite {
                min_count_to_merge: properties.manifest_min_count_to_merge()?,
                target_size_bytes: properties.manifest_target_size_bytes()?,
            })
        } else {
            None
        };
        tracker.stage_vacuum(
            request.relation.oid(),
            PreparedVacuum {
                completion_token,
                owned_table_root,
                rewrite,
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

    pub(crate) fn inspect(
        relation: &RelationHandle<'_>,
    ) -> ManagedResult<TableMaintenanceStats> {
        PgTransactionIsolation::current()?;
        let storage = StorageContext::for_read(relation)?;
        let location = IcebergMetadata::get(relation.oid())?.metadata_location;
        let metadata = ManagedTransaction::current().load_committed_metadata(
            relation.oid(),
            storage.file_io(),
            &location,
        )?;
        let table = Table::builder()
            .metadata_location(location)
            .metadata(metadata)
            .identifier(
                IcebergTableId::for_relation(relation.oid()).into_table_ident(),
            )
            .file_io(storage.into_file_io())
            .build()?;
        let tasks = table.scan().select_empty().build()?.plan_files()?;
        let mut delete_paths = HashSet::new();
        let mut current_content_bytes = 0_u64;
        let mut current_data_bytes = 0_u64;
        for task in &tasks {
            current_data_bytes = current_data_bytes
                .checked_add(task.file_size_in_bytes)
                .ok_or_else(|| {
                    IcebergVacuumError::resource_limit(
                        "current data byte count overflow",
                    )
                })?;
            for delete in &task.deletes {
                if delete_paths.insert(delete.file_path()) {
                    current_content_bytes = current_content_bytes
                        .checked_add(delete.file_size_in_bytes())
                        .ok_or_else(|| {
                            IcebergVacuumError::resource_limit(
                                "current content byte count overflow",
                            )
                        })?;
                }
            }
        }
        current_content_bytes = current_content_bytes
            .checked_add(current_data_bytes)
            .ok_or_else(|| {
                IcebergVacuumError::resource_limit(
                    "current content byte count overflow",
                )
            })?;
        let mut retained = HashMap::new();
        let mut visited_manifest_lists = HashSet::new();
        let mut visited_manifests = HashSet::new();
        for snapshot in table.metadata().snapshots() {
            if !visited_manifest_lists.insert(snapshot.manifest_list().to_owned()) {
                continue;
            }
            let manifests = snapshot
                .load_manifest_list(table.file_io(), &table.metadata_ref())?;
            for manifest_file in manifests.entries() {
                if !visited_manifests.insert(manifest_file.manifest_path.clone()) {
                    continue;
                }
                let manifest = manifest_file.load_manifest(table.file_io())?;
                for entry in manifest.entries() {
                    if entry.is_alive() {
                        retained.entry(entry.file_path().to_owned()).or_insert((
                            entry.data_file().content_type() == DataContentType::Data,
                            entry.file_size_in_bytes(),
                        ));
                    }
                }
            }
        }
        let retained_content_bytes = retained
            .values()
            .try_fold(0_u64, |total, (_, bytes)| total.checked_add(*bytes))
            .ok_or_else(|| {
                IcebergVacuumError::resource_limit(
                    "retained content byte count overflow",
                )
            })?;
        let retained_data_bytes = retained
            .values()
            .filter(|(data, _)| *data)
            .try_fold(0_u64, |total, (_, bytes)| total.checked_add(*bytes))
            .ok_or_else(|| {
                IcebergVacuumError::resource_limit(
                    "retained data byte count overflow",
                )
            })?;
        Ok(TableMaintenanceStats {
            provider: String::new(),
            format: Some(table.metadata().format_version().to_string()),
            history_points: Self::checked_count(
                table.metadata().snapshots().count(),
                "history-point count",
            )?,
            current_content_objects: Self::checked_count(
                tasks.len().checked_add(delete_paths.len()).ok_or_else(|| {
                    IcebergVacuumError::resource_limit(
                        "current content object count overflow",
                    )
                })?,
                "current content object count",
            )?,
            current_content_bytes,
            retained_content_objects: Self::checked_count(
                retained.len(),
                "retained content object count",
            )?,
            retained_content_bytes,
            current_data_objects: Self::checked_count(
                tasks.len(),
                "current data object count",
            )?,
            current_data_bytes,
            retained_data_objects: Self::checked_count(
                retained.values().filter(|(data, _)| *data).count(),
                "retained data object count",
            )?,
            retained_data_bytes,
        })
    }
}
