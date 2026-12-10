use std::collections::{HashMap, HashSet};

use iceberg_lite::overlay::DeleteFileIdentity;
use iceberg_lite::scan::{FileScanTask, FileScanTaskDeleteFile};
use iceberg_lite::spec::{DataFile, Struct, TableProperties};
use iceberg_lite::table::Table;
use lagodb_core::table_maintenance::TableMaintenanceMode;

use crate::error::IcebergError;
use crate::managed::ManagedResult;

use super::error::IcebergVacuumError;
use super::policy::{ManagedTableRoot, VacuumPolicy};

const UNDERSIZED_PERCENT: u64 = 75;
const OVERSIZED_PERCENT: u64 = 180;
const PERCENT_SCALE: u64 = 100;
const DELETE_RATIO_PERCENT: u64 = 30;
const MIN_INPUT_FILES: usize = 5;
const MIN_DELETE_FILES: usize = 5;

#[derive(Clone, Debug)]
pub(super) struct RewriteInput {
    pub(super) file: DataFile,
    pub(super) task: FileScanTask,
}

#[derive(Clone, Debug)]
pub(super) struct RewriteGroup {
    pub(super) inputs: Vec<RewriteInput>,
    pub(super) input_bytes: u64,
    pub(super) delete_heavy: bool,
    pub(super) expected_file_reduction: u64,
}

#[derive(Clone, Debug)]
pub(super) struct DataFileRewritePlan {
    pub(super) policy: VacuumPolicy,
    pub(super) starting_snapshot_id: Option<i64>,
    pub(super) starting_sequence_number: i64,
    pub(super) rewrite_groups: Vec<RewriteGroup>,
    pub(super) materialized_delete_identities: Vec<DeleteFileIdentity>,
    pub(super) metrics: RewritePlanningMetrics,
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct RewritePlanningMetrics {
    pub(super) scanned_manifests: u64,
    pub(super) scanned_data_files: u64,
    pub(super) scanned_delete_files: u64,
    pub(super) eligible_groups: u64,
    pub(super) eligible_files: u64,
    pub(super) eligible_bytes: u64,
    pub(super) selected_groups: u64,
    pub(super) selected_files: u64,
    pub(super) selected_bytes: u64,
}

struct RewriteCandidate {
    file: DataFile,
    task: FileScanTask,
    delete_heavy: bool,
}

pub(super) struct DataFileRewritePlanner;

impl DataFileRewritePlanner {
    fn count(value: usize, description: &'static str) -> ManagedResult<u64> {
        Ok(u64::try_from(value).map_err(|_| {
            IcebergVacuumError::resource_limit(format!(
                "{description} does not fit u64"
            ))
        })?)
    }

    fn materialized_delete_files(groups: &[RewriteGroup]) -> Vec<DeleteFileIdentity> {
        let mut identities = HashSet::new();
        for input in groups.iter().flat_map(|group| &group.inputs) {
            for delete in &input.task.deletes {
                // A delete file with an exact referenced data-file path is
                // file-scoped. Rewriting that input materializes the delete
                // into the replacement rows, so retaining the delete entry
                // would leave an unreachable content file live in the current
                // snapshot. Deletes without an exact reference may still
                // apply to unselected inputs and must remain.
                if delete.referenced_data_file_path() == Some(input.file.file_path())
                {
                    identities.insert(DeleteFileIdentity::new(
                        delete.file_path().to_owned(),
                        delete.content_offset(),
                        delete.content_size_in_bytes(),
                    ));
                }
            }
        }
        identities.into_iter().collect()
    }

    pub(super) fn plan(
        table: &Table,
        policy: VacuumPolicy,
        owned_table_root: &ManagedTableRoot,
    ) -> ManagedResult<DataFileRewritePlan> {
        Self::validate_budget(policy)?;
        let properties = table.metadata().table_properties();
        if !properties.gc_enabled()? {
            return Err(IcebergVacuumError::GcDisabled.into());
        }
        let target_file_size_bytes = Self::validate_properties(properties)?;
        for property in [
            "write.data.path",
            "write.folder-storage.path",
            "write.metadata.path",
        ] {
            if table.metadata().properties().contains_key(property) {
                return Err(IcebergVacuumError::invalid_policy(format!(
                    "managed Iceberg tables cannot override {property}"
                ))
                .into());
            }
        }

        let Some(snapshot) = table.metadata().current_snapshot() else {
            return Ok(DataFileRewritePlan {
                policy,
                starting_snapshot_id: None,
                starting_sequence_number: 0,
                rewrite_groups: Vec::new(),
                materialized_delete_identities: Vec::new(),
                metrics: RewritePlanningMetrics::default(),
            });
        };

        if !policy.compact_data_files {
            return Ok(DataFileRewritePlan {
                policy,
                starting_snapshot_id: Some(snapshot.snapshot_id()),
                starting_sequence_number: snapshot.sequence_number(),
                rewrite_groups: Vec::new(),
                materialized_delete_identities: Vec::new(),
                metrics: RewritePlanningMetrics::default(),
            });
        }

        let target_bytes = u64::try_from(target_file_size_bytes).map_err(|_| {
            IcebergVacuumError::resource_limit(
                "write.target-file-size-bytes does not fit u64",
            )
        })?;
        let scan_plan = table
            .scan()
            .select_empty()
            .build()?
            .plan_files_with_data_files()?;
        let mut metrics = RewritePlanningMetrics {
            scanned_manifests: Self::count(
                scan_plan.manifest_count,
                "scanned manifest count",
            )?,
            scanned_data_files: Self::count(
                scan_plan.files.len(),
                "scanned data-file count",
            )?,
            ..RewritePlanningMetrics::default()
        };
        let mut scanned_delete_paths = HashSet::new();
        for planned in &scan_plan.files {
            owned_table_root.ensure_path(planned.task.data_file_path())?;
            for delete in &planned.task.deletes {
                owned_table_root.ensure_path(delete.file_path())?;
                scanned_delete_paths.insert(delete.file_path());
            }
        }
        metrics.scanned_delete_files =
            Self::count(scanned_delete_paths.len(), "scanned delete-file count")?;
        let mut candidates = Vec::new();
        let mut planned_paths = HashSet::new();
        for planned in scan_plan.files {
            let file = planned.data_file;
            let task = planned.task;
            if task.data_file_path() != file.file_path() {
                return Err(IcebergError::InvariantViolated(
                    "Iceberg scan task path differs from its source data file",
                )
                .into());
            }
            if !planned_paths.insert(file.file_path().to_owned()) {
                return Err(IcebergError::InvariantViolated(
                    "Iceberg scan planned duplicate live data-file paths",
                )
                .into());
            }
            let delete_heavy =
                Self::is_delete_heavy(&file, &task.deletes, policy.mode)?;
            let size = file.file_size_in_bytes();
            let undersized = u128::from(size) * u128::from(PERCENT_SCALE)
                < u128::from(target_bytes) * u128::from(UNDERSIZED_PERCENT);
            let oversized = u128::from(size) * u128::from(PERCENT_SCALE)
                > u128::from(target_bytes) * u128::from(OVERSIZED_PERCENT);
            if undersized || oversized || delete_heavy {
                candidates.push(RewriteCandidate {
                    file,
                    task,
                    delete_heavy,
                });
            }
        }

        metrics.eligible_files =
            Self::count(candidates.len(), "eligible file count")?;
        metrics.eligible_bytes = candidates
            .iter()
            .try_fold(0_u64, |total, candidate| {
                total.checked_add(candidate.file.file_size_in_bytes())
            })
            .ok_or_else(|| {
                IcebergVacuumError::resource_limit(
                    "eligible input byte count overflow",
                )
            })?;

        let mut groups = Self::bin_pack(candidates, target_bytes, policy)?;
        groups.sort_by(|left, right| {
            right
                .delete_heavy
                .cmp(&left.delete_heavy)
                .then_with(|| {
                    right
                        .expected_file_reduction
                        .cmp(&left.expected_file_reduction)
                })
                .then_with(|| left.input_bytes.cmp(&right.input_bytes))
                .then_with(|| {
                    left.inputs[0]
                        .file
                        .file_path()
                        .cmp(right.inputs[0].file.file_path())
                })
        });
        metrics.eligible_groups = Self::count(groups.len(), "eligible group count")?;
        Self::apply_command_budget(&mut groups, policy)?;
        metrics.selected_groups = Self::count(groups.len(), "selected group count")?;
        metrics.selected_files =
            groups
                .iter()
                .try_fold(0_u64, |total, group| -> ManagedResult<u64> {
                    let group_files =
                        Self::count(group.inputs.len(), "selected file count")?;
                    Ok(total.checked_add(group_files).ok_or_else(|| {
                        IcebergVacuumError::resource_limit(
                            "selected file count overflow",
                        )
                    })?)
                })?;
        metrics.selected_bytes = groups
            .iter()
            .try_fold(0_u64, |total, group| total.checked_add(group.input_bytes))
            .ok_or_else(|| {
                IcebergVacuumError::resource_limit(
                    "selected input byte count overflow",
                )
            })?;

        let materialized_delete_identities = Self::materialized_delete_files(&groups);
        Ok(DataFileRewritePlan {
            policy,
            starting_snapshot_id: Some(snapshot.snapshot_id()),
            starting_sequence_number: snapshot.sequence_number(),
            rewrite_groups: groups,
            materialized_delete_identities,
            metrics,
        })
    }

    fn validate_properties(properties: TableProperties<'_>) -> ManagedResult<usize> {
        let invalid =
            |message: &'static str| IcebergVacuumError::invalid_policy(message);
        let target_file_size_bytes = properties.write_target_file_size_bytes()?;
        if target_file_size_bytes == 0 {
            return Err(invalid(
                "write.target-file-size-bytes must be greater than zero",
            )
            .into());
        }
        if properties.max_snapshot_age_ms()? < 0 {
            return Err(invalid(
                "history.expire.max-snapshot-age-ms must not be negative",
            )
            .into());
        }
        if properties.min_snapshots_to_keep()? == 0 {
            return Err(invalid(
                "history.expire.min-snapshots-to-keep must be greater than zero",
            )
            .into());
        }
        if properties.max_ref_age_ms()? < 0 {
            return Err(invalid(
                "history.expire.max-ref-age-ms must not be negative",
            )
            .into());
        }
        if properties.metadata_previous_versions_max()? == 0 {
            return Err(invalid(
                "write.metadata.previous-versions-max must be greater than zero",
            )
            .into());
        }
        if properties.manifest_min_count_to_merge()? == 0 {
            return Err(invalid(
                "commit.manifest.min-count-to-merge must be greater than zero",
            )
            .into());
        }
        if properties.manifest_target_size_bytes()? == 0 {
            return Err(invalid(
                "commit.manifest.target-size-bytes must be greater than zero",
            )
            .into());
        }
        let _ = properties.manifest_merge_enabled()?;
        Ok(target_file_size_bytes)
    }

    fn validate_budget(policy: VacuumPolicy) -> ManagedResult<()> {
        if policy.budget.max_group_objects == 0
            || policy.budget.max_group_bytes == 0
            || policy.budget.max_input_objects == 0
            || policy.budget.max_input_bytes == 0
        {
            return Err(IcebergVacuumError::invalid_policy(
                "VACUUM object and byte budgets must be greater than zero",
            )
            .into());
        }
        Ok(())
    }

    fn is_delete_heavy(
        file: &DataFile,
        deletes: &[FileScanTaskDeleteFile],
        mode: TableMaintenanceMode,
    ) -> ManagedResult<bool> {
        if mode == TableMaintenanceMode::Full {
            return Ok(!deletes.is_empty());
        }
        if file.record_count() == 0 {
            return Ok(false);
        }
        let mut file_scoped_delete_files = 0_usize;
        let mut deleted_rows = 0_u64;
        for delete in deletes {
            if delete.referenced_data_file_path() == Some(file.file_path()) {
                file_scoped_delete_files += 1;
                deleted_rows = deleted_rows
                    .checked_add(delete.record_count())
                    .ok_or_else(|| {
                        IcebergVacuumError::resource_limit(
                            "file-scoped deleted-row count overflow",
                        )
                    })?;
            }
        }
        Ok(file_scoped_delete_files >= MIN_DELETE_FILES
            || u128::from(deleted_rows) * u128::from(PERCENT_SCALE)
                >= u128::from(file.record_count()) * u128::from(DELETE_RATIO_PERCENT))
    }

    fn bin_pack(
        mut candidates: Vec<RewriteCandidate>,
        target_bytes: u64,
        policy: VacuumPolicy,
    ) -> ManagedResult<Vec<RewriteGroup>> {
        candidates.sort_by(|left, right| {
            right
                .file
                .file_size_in_bytes()
                .cmp(&left.file.file_size_in_bytes())
                .then_with(|| left.file.file_path().cmp(right.file.file_path()))
        });
        let mut partitions: HashMap<(i32, Struct), Vec<RewriteCandidate>> =
            HashMap::new();
        for candidate in candidates {
            let file = &candidate.file;
            partitions
                .entry((file.partition_spec_id(), file.partition().clone()))
                .or_default()
                .push(candidate);
        }

        let mut accepted = Vec::new();
        let max_group_objects = usize::try_from(policy.budget.max_group_objects)
            .map_err(|_| {
                IcebergVacuumError::resource_limit(
                    "vacuum_max_group_objects does not fit backend usize",
                )
            })?;
        for (_, files) in partitions {
            let mut bins: Vec<RewriteGroup> = Vec::new();
            for candidate in files {
                let RewriteCandidate {
                    file,
                    task,
                    delete_heavy,
                } = candidate;
                let file_bytes = file.file_size_in_bytes();
                if file_bytes > policy.budget.max_group_bytes {
                    return Err(IcebergVacuumError::resource_limit(format!(
                        "eligible input {} is {} bytes, above vacuum_max_group_mb",
                        file.file_path(),
                        file_bytes
                    ))
                    .into());
                }
                let destination = bins.iter_mut().find(|group| {
                    group.inputs.len() < max_group_objects
                        && group.input_bytes.checked_add(file_bytes).is_some_and(
                            |bytes| bytes <= policy.budget.max_group_bytes,
                        )
                });
                if let Some(group) = destination {
                    group.input_bytes = group
                        .input_bytes
                        .checked_add(file_bytes)
                        .ok_or_else(|| {
                            IcebergVacuumError::resource_limit(
                                "rewrite group byte count overflow",
                            )
                        })?;
                    group.delete_heavy |= delete_heavy;
                    group.inputs.push(RewriteInput { file, task });
                } else {
                    bins.push(RewriteGroup {
                        inputs: vec![RewriteInput { file, task }],
                        input_bytes: file_bytes,
                        delete_heavy,
                        expected_file_reduction: 0,
                    });
                }
            }

            for mut group in bins {
                let expected_outputs =
                    group.input_bytes.div_ceil(target_bytes).max(1);
                let input_count =
                    u64::try_from(group.inputs.len()).map_err(|_| {
                        IcebergVacuumError::resource_limit(
                            "rewrite group input count does not fit u64",
                        )
                    })?;
                let reduces_files = expected_outputs < input_count;
                let repairs_oversize = group.inputs.iter().any(|input| {
                    u128::from(input.file.file_size_in_bytes())
                        * u128::from(PERCENT_SCALE)
                        > u128::from(target_bytes) * u128::from(OVERSIZED_PERCENT)
                });
                group.expected_file_reduction =
                    input_count.saturating_sub(expected_outputs);
                if repairs_oversize
                    || group.delete_heavy
                    || (reduces_files
                        && (policy.mode == TableMaintenanceMode::Full
                            || group.inputs.len() >= MIN_INPUT_FILES))
                {
                    accepted.push(group);
                }
            }
        }
        Ok(accepted)
    }

    fn apply_command_budget(
        groups: &mut Vec<RewriteGroup>,
        policy: VacuumPolicy,
    ) -> ManagedResult<()> {
        if policy.mode == TableMaintenanceMode::Full {
            return Ok(());
        }
        let mut selected_objects = 0_u64;
        let mut selected_bytes = 0_u64;
        let mut keep = 0_usize;
        for group in groups.iter() {
            let objects = u64::try_from(group.inputs.len()).map_err(|_| {
                IcebergVacuumError::resource_limit(
                    "rewrite group input count does not fit u64",
                )
            })?;
            let next_objects = selected_objects.checked_add(objects);
            let next_bytes = selected_bytes.checked_add(group.input_bytes);
            let would_exceed = next_objects
                .is_none_or(|value| value > policy.budget.max_input_objects)
                || next_bytes
                    .is_none_or(|value| value > policy.budget.max_input_bytes);
            if would_exceed && keep > 0 {
                break;
            }
            selected_objects = next_objects.ok_or_else(|| {
                IcebergVacuumError::resource_limit(
                    "selected input object count overflow",
                )
            })?;
            selected_bytes = next_bytes.ok_or_else(|| {
                IcebergVacuumError::resource_limit(
                    "selected input byte count overflow",
                )
            })?;
            keep += 1;
        }
        groups.truncate(keep);
        Ok(())
    }
}
