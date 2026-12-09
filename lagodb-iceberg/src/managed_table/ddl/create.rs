//! CREATE-time orchestration for a managed Iceberg table.

use iceberg_lite::catalog::TableCreation;
use iceberg_lite::spec::SortOrder;
use iceberg_lite::table::Table;
use lagodb_core::handles::RelationHandle;
use lagodb_core::object_cleanup::ObjectCleanupQueue;
use lagodb_core::options::TableOptions;
use pgrx::pg_sys;

use super::definition::ManagedTableDefinition;
use crate::managed_table::catalog::adapter::BootstrapWriter;
use crate::managed_table::catalog::identity::IcebergTableId;
use crate::managed_table::catalog::metadata_table::IcebergMetadata;
use crate::managed_table::options::ResolvedIcebergOptions;
use crate::managed_table::storage::{ManagedTableLocation, StorageContext};
use crate::managed_table::transaction::ManagedTransaction;
use crate::managed_table::{ManagedResult, ManagedTableError};
use crate::storage::register_table_dir_created;

/// Owns the complete CREATE operation after PostgreSQL has created the
/// relation: option persistence, storage identity, metadata bootstrap,
/// and the Iceberg catalog row.
pub(in crate::managed_table) struct ManagedTableCreation<'a> {
    rel: &'a RelationHandle<'a>,
    storage: StorageContext,
    location: ManagedTableLocation,
}

impl<'a> ManagedTableCreation<'a> {
    /// Create the managed-table state associated with an existing PostgreSQL
    /// relation. Definition lowering is completed before storage-side effects.
    pub(in crate::managed_table) fn execute(
        rel: &'a RelationHandle<'a>,
        table_options: Option<TableOptions>,
        partition_spec: Option<&pg_sys::PartitionSpec>,
    ) -> ManagedResult<()> {
        let mut table_options = table_options.unwrap_or_default();
        let resolved_options =
            ResolvedIcebergOptions::from_table_options(Some(&table_options))?;
        let definition = ManagedTableDefinition::build(rel, partition_spec)?;
        let operation = Self::prepare(rel)?;
        operation.location.persist_option(&mut table_options)?;
        table_options.persist_to_catalog(rel.oid())?;
        let local_file_io = operation
            .storage
            .local_storage()
            .map(|_| operation.storage.file_io().clone());
        let table = operation.bootstrap(resolved_options, definition)?;

        IcebergMetadata::for_bootstrapped_table(rel.oid(), &table)?.insert()?;
        if let Some(file_io) = local_file_io {
            ManagedTransaction::current().record_local_rebuild(rel.oid(), &file_io);
        }
        Ok(())
    }

    fn prepare(rel: &'a RelationHandle<'a>) -> ManagedResult<Self> {
        let storage = StorageContext::for_write(rel)?;
        let location = ManagedTableLocation::for_create(rel, &storage)?;
        if let Some(target) = location.remote_cleanup_target()
            && ObjectCleanupQueue::has_tree_target(target)?
        {
            return Err(ManagedTableError::ManagedTableLocationCleanupPending {
                location: location.as_str().to_owned(),
            });
        }
        storage.ensure_location_is_empty(location.as_str())?;
        Ok(Self {
            rel,
            storage,
            location,
        })
    }

    fn bootstrap(
        self,
        table_options: ResolvedIcebergOptions,
        definition: ManagedTableDefinition,
    ) -> ManagedResult<Table> {
        let Self {
            rel,
            storage,
            location,
        } = self;
        let table_location = location.into_string();
        let (schema, partition_spec) = definition.into_parts();
        let creation = TableCreation::builder()
            .name(String::new())
            .location(table_location.clone())
            .schema(schema)
            .properties(table_options.properties())
            .partition_spec(partition_spec)
            .sort_order(SortOrder::unsorted_order()) // TODO: parse sort order
            .format_version(table_options.format_version())
            .build();

        // Register cleanup before the first metadata write. A later catalog
        // failure therefore removes the newly-created root on transaction abort.
        register_table_dir_created(table_location.clone(), storage.file_io().clone());
        Ok(
            BootstrapWriter::new(storage.into_file_io()).write_initial_metadata(
                IcebergTableId::for_relation(rel.oid()),
                creation,
            )?,
        )
    }
}
