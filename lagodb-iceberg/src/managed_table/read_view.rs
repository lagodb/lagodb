//! Transaction-visible managed-table metadata and scan snapshot construction.

use std::collections::HashMap;
use std::sync::Arc;

use iceberg_lite::spec::{Schema as IcebergSchema, TableMetadata};
use iceberg_lite::table::Table;
use lagodb_core::handles::{RelationGuard, RelationHandle, SnapshotHandle};
use pgrx::pg_sys;

use crate::managed_table::ManagedResult;
use crate::managed_table::catalog::bridge::IcebergTableId;
use crate::managed_table::catalog::local_storage::LocalTableRoot;
use crate::managed_table::storage::StorageContext;
use crate::managed_table::transaction::{
    LoadedTableMetadata, LoadedTableRead, ManagedTransaction,
};
use crate::scan::IcebergReadSnapshot;

/// Managed-table metadata and transaction delta visible to one read operation.
///
/// The Iceberg [`Table`] is built only when this view is consumed for scan
/// execution. Planning-only callers can inspect the schema and metadata
/// without constructing a table or its object cache.
pub(crate) struct ManagedTableReadView {
    relation_oid: pg_sys::Oid,
    context: StorageContext,
    read: LoadedTableRead,
}

impl ManagedTableReadView {
    /// Current definition for callers that already hold an open relation handle.
    pub(crate) fn for_relation(relation: &RelationHandle<'_>) -> ManagedResult<Self> {
        Self::load_for_relation(relation, None)
    }

    /// Current definition for planner callers that only carry a relation OID.
    pub(crate) fn load(relation_oid: pg_sys::Oid) -> ManagedResult<Self> {
        // Every OID caller is inside planning with PostgreSQL's relation lock
        // already held. Acquire only the relcache reference needed to resolve
        // the managed relation's storage policy.
        let relation = RelationGuard::open_table(
            relation_oid,
            pg_sys::NoLock as pg_sys::LOCKMODE,
        )?;
        Self::for_relation(&relation.as_handle())
    }

    /// Bind an executor read to the metadata row visible to its PG snapshot.
    /// The delta contains only batches already published at binding time;
    /// Start and rescan do not attach later batches. Nested MVCC reads whose
    /// snapshot CID is newer than an active dirty writer on the same table
    /// generation are rejected at binding time.
    pub(crate) fn for_relation_snapshot(
        relation: &RelationHandle<'_>,
        snapshot: &SnapshotHandle<'_>,
    ) -> ManagedResult<Self> {
        Self::load_for_relation(relation, Some(snapshot))
    }

    /// Bind a read that receives no snapshot to PostgreSQL's active one, or the
    /// current definition when none is active.
    ///
    /// ANALYZE computes `liverows / visited_blocks * totalblocks` from separate
    /// `relation_size` calls and a scan. Reading all of them here keeps those
    /// inputs on one population while writers commit concurrently.
    pub(crate) fn for_relation_active_snapshot(
        relation: &RelationHandle<'_>,
    ) -> ManagedResult<Self> {
        SnapshotHandle::with_active(|snapshot| {
            Self::load_for_relation(relation, snapshot)
        })
    }

    fn load_for_relation(
        relation: &RelationHandle<'_>,
        snapshot: Option<&SnapshotHandle<'_>>,
    ) -> ManagedResult<Self> {
        let relation_oid = relation.oid();
        let context = StorageContext::for_read(relation)?;
        let tracker = ManagedTransaction::current();
        let read = match snapshot {
            Some(snapshot) => {
                let local_root = context
                    .local_storage()
                    .map(|_| LocalTableRoot::for_relation(relation));
                tracker.table_metadata_at(
                    relation_oid,
                    context.file_io(),
                    snapshot,
                    local_root.as_ref(),
                )?
            }
            None => {
                let loaded = tracker
                    .current_table_metadata(relation_oid, context.file_io())?;
                LoadedTableRead::current(loaded)
            }
        };
        Ok(Self {
            relation_oid,
            context,
            read,
        })
    }

    pub(crate) fn schema(&self) -> &Arc<IcebergSchema> {
        &self.read.read_schema
    }

    pub(crate) fn properties(&self) -> &HashMap<String, String> {
        self.read.loaded.metadata.properties()
    }

    pub(crate) fn metadata(&self) -> &TableMetadata {
        &self.read.loaded.metadata
    }

    pub(crate) fn storage_bytes(&self) -> ManagedResult<u64> {
        self.read.storage_bytes(self.context.file_io())
    }

    pub(crate) fn relation_stats(&self) -> ManagedResult<(u64, u64)> {
        self.read.loaded.relation_stats(self.context.file_io())
    }

    pub(crate) fn may_have_row_deletes(&self) -> ManagedResult<bool> {
        self.read.loaded.may_have_row_deletes()
    }

    pub(crate) fn pruning_units(&self) -> ManagedResult<f64> {
        self.read.pruning_units()
    }

    pub(crate) fn into_read_snapshot(self) -> ManagedResult<IcebergReadSnapshot> {
        let Self {
            relation_oid,
            context,
            read,
        } = self;
        let LoadedTableRead {
            loaded,
            read_schema,
            snapshot_id,
        } = read;
        let LoadedTableMetadata {
            location,
            metadata,
            delta,
            ..
        } = loaded;
        let table = Table::builder()
            .file_io(context.into_file_io())
            .metadata_location(location)
            .metadata(metadata)
            .identifier(IcebergTableId::for_relation(relation_oid).into_table_ident())
            .build()?;
        Ok(IcebergReadSnapshot::with_baseline(
            table,
            delta,
            read_schema,
            snapshot_id,
        ))
    }
}
