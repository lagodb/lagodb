//! AM option adaptation for shared Iceberg table-property updates.

use lagodb_core::handles::RelationHandle;

use crate::managed::ManagedResult;
use crate::managed::options::ResolvedIcebergOptions;
use crate::managed::storage::StorageContext;
use crate::managed::transaction::ManagedTransaction;
use crate::write::TablePropertyUpdate;

pub(in crate::managed) struct ManagedTablePropertyUpdate {
    update: TablePropertyUpdate,
}

impl ManagedTablePropertyUpdate {
    /// Resolve AM-owned PostgreSQL options into a catalog-independent update.
    /// RESET removes an override from `lagodb.table_options`; the AM option
    /// resolver supplies the CREATE default before this object is constructed.
    pub(in crate::managed) fn from_options(
        options: ResolvedIcebergOptions,
    ) -> Self {
        Self {
            update: TablePropertyUpdate::new(
                options.format_version(),
                options.properties(),
            ),
        }
    }

    /// Validate against the transaction-local metadata view and stage the
    /// update without producing metadata files in the DDL statement.
    pub(in crate::managed) fn stage_for_relation(
        self,
        rel: &RelationHandle<'_>,
    ) -> ManagedResult<()> {
        let ctx = StorageContext::for_write(rel)?;
        let file_io = ctx.into_file_io();
        let tracker = ManagedTransaction::current();
        let loaded = tracker.begin_table_modify(rel.oid(), &file_io)?;
        self.update.validate_base_metadata(&loaded.metadata)?;
        tracker.stage_property_update(rel.oid(), self.update, &file_io)
    }
}
