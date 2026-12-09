//! Publish a new local table generation while its relation is exclusively locked.

use iceberg_lite::table::Table;
use lagodb_core::catalog::{CatalogRelation, CatalogSnapshot, CatalogUpdateResult};
use pgrx::pg_sys;

use super::row::{MetadataTupleUpdate, column};
use super::{CatalogOp, CatalogResultExt, IcebergMetadata};
use crate::error::IcebergError;
use crate::managed_table::catalog::error::MetadataCatalogError;
use crate::managed_table::gucs;
use crate::managed_table::{ManagedResult, ManagedTableError};

impl IcebergMetadata {
    pub(in crate::managed_table) fn publish_rebuilt_table(
        relid: pg_sys::Oid,
        table: &Table,
    ) -> ManagedResult<()> {
        let location =
            table
                .metadata_location()
                .ok_or(IcebergError::InvariantViolated(
                    "materialized Iceberg table has no metadata location",
                ))?;
        let catalog =
            CatalogRelation::open(Self::table_oid()?, pg_sys::RowExclusiveLock as _)
                .map_catalog_err(CatalogOp::Update)?;
        let descriptor = catalog.as_handle().tuple_desc();
        let max_retries = gucs::max_commit_retries();
        // The relation lock excludes other table mutations, but a worker that
        // skips that lock can still defer maintenance on this catalog row.
        // Rescan after a tuple-version conflict; SelfVisible also retains our
        // earlier catalog changes within the same command.
        for _ in 0..=max_retries {
            let outcome = Self::with_relid_tuple(
                &catalog,
                relid,
                CatalogSnapshot::SelfVisible,
                CatalogOp::Update,
                |tuple| {
                    let tuple = tuple.ok_or(ManagedTableError::MetadataCatalog(
                        MetadataCatalogError::NotFound(relid),
                    ))?;
                    let mut replacement = MetadataTupleUpdate::new();
                    replacement.set(column::METADATA_LOCATION, Some(location));
                    replacement.set::<&str>(column::PREVIOUS_METADATA_LOCATION, None);
                    replacement
                        .set::<pg_sys::TimestampTz>(column::MAINTENANCE_DUE_AT, None);
                    // SAFETY: `descriptor` and `tuple` belong to this open catalog.
                    let updated =
                        unsafe { replacement.apply(descriptor, tuple.as_raw()) };
                    catalog
                        .catalog_update_optimistic(tuple, &updated)
                        .map_catalog_err(CatalogOp::Update)
                },
            )?;
            match outcome {
                CatalogUpdateResult::Success => return Ok(()),
                CatalogUpdateResult::Conflict => continue,
            }
        }
        Err(ManagedTableError::MetadataCommitConflict { relid, max_retries })
    }
}
