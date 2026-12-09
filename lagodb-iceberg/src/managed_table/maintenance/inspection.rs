//! Read-only Iceberg storage statistics inspection for `lagodb.table_maintenance_stats`.

use std::collections::{HashMap, HashSet};

use iceberg_lite::spec::DataContentType;
use iceberg_lite::table::Table;
use lagodb_core::handles::RelationHandle;
use lagodb_core::table_maintenance::TableMaintenanceStats;

use crate::isolation::PgTransactionIsolation;
use crate::managed_table::ManagedResult;
use crate::managed_table::catalog::identity::IcebergTableId;
use crate::managed_table::catalog::metadata_table::IcebergMetadata;
use crate::managed_table::storage::StorageContext;
use crate::managed_table::transaction::ManagedTransaction;

use super::error::IcebergVacuumError;

pub(super) struct IcebergTableInspection;

impl IcebergTableInspection {
    fn checked_count(value: usize, description: &'static str) -> ManagedResult<u64> {
        Ok(u64::try_from(value).map_err(|_| {
            IcebergVacuumError::resource_limit(format!(
                "{description} does not fit u64"
            ))
        })?)
    }

    pub(super) fn inspect(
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
