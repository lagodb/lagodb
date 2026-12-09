//! `IcebergMetadata` — CRUD and optimistic CAS operations for `iceberg.iceberg_metadata`.
//!
//! ```sql
//! CREATE TABLE iceberg.iceberg_metadata (
//!     relid regclass NOT NULL,
//!     metadata_location text NOT NULL,
//!     previous_metadata_location text,
//!     maintenance_due_at timestamptz,
//!     is_partitioned boolean NOT NULL,
//!     PRIMARY KEY (relid)
//! );
//! ```
//!
//! `is_partitioned` projects the current default partition spec for SQL
//! catalog queries. Iceberg metadata stays authoritative: the DDL statement
//! that sets the spec writes the projection, and metadata-pointer CAS updates
//! preserve it.

mod maintenance;
mod rebuild;
mod row;

use std::ffi::CStr;

use iceberg_lite::table::Table;
use lagodb_core::catalog::{
    CatalogRelation, CatalogScanKey, CatalogSnapshot, CatalogUpdateResult,
    get_namespace_oid, get_relation_oid,
};
use lagodb_core::diag::PgError;
use lagodb_core::handles::HeapTupleRef;
use pgrx::pg_sys;

use crate::error::IcebergError;
use crate::managed_table::constants::ICEBERG_SCHEMA;
use crate::managed_table::{ManagedResult, ManagedTableError};

use self::row::{
    MetadataTupleBuilder, MetadataTupleReader, MetadataTupleUpdate, column,
};
use super::error::{MetadataCatalogError, MetadataCatalogOperation as CatalogOp};

pub(in crate::managed_table) use self::maintenance::{
    MaintenanceCandidate, MaintenanceCompletionToken, MaintenanceScheduleUpdate,
};

const ICEBERG_METADATA_TABLE: &CStr = c"iceberg_metadata";
const ICEBERG_METADATA_PKEY: &CStr = c"iceberg_metadata_pkey";
const ICEBERG_METADATA_MAINTENANCE_DUE_IDX: &CStr =
    c"iceberg_metadata_maintenance_due_idx";

/// Single adaptation seam from `PgError` to [`MetadataCatalogError::Operation`].
pub(super) trait CatalogResultExt<T> {
    fn map_catalog_err(self, op: CatalogOp) -> ManagedResult<T>;
}

impl<T> CatalogResultExt<T> for Result<T, PgError> {
    #[inline]
    fn map_catalog_err(self, op: CatalogOp) -> ManagedResult<T> {
        self.map_err(|source| {
            MetadataCatalogError::Operation {
                operation: op,
                source,
            }
            .into()
        })
    }
}

/// Resolve a relation OID under the Iceberg AM schema without backend-lifetime
/// caching so a long-lived session recovers across `DROP` / `CREATE EXTENSION`.
fn iceberg_relation_oid(name: &CStr) -> ManagedResult<pg_sys::Oid> {
    let schema = get_namespace_oid(ICEBERG_SCHEMA, false)
        .map_catalog_err(CatalogOp::Access)?;
    Ok(get_relation_oid(name, schema))
}

/// Replacement values written on a successful [`IcebergMetadata::cas_update`].
#[derive(Debug, Clone, Copy)]
pub(in crate::managed_table) struct CasUpdate<'a> {
    pub(in crate::managed_table) metadata_location: &'a str,
    pub(in crate::managed_table) previous_metadata_location: Option<&'a str>,
    pub(in crate::managed_table) maintenance_schedule: MaintenanceScheduleUpdate,
}

/// One row of `iceberg.iceberg_metadata`.
#[derive(Debug, Clone)]
pub(in crate::managed_table) struct IcebergMetadata {
    pub(in crate::managed_table) relid: pg_sys::Oid,
    pub(in crate::managed_table) metadata_location: String,
    pub(in crate::managed_table) previous_metadata_location: Option<String>,
    pub(in crate::managed_table) maintenance_due_at: Option<pg_sys::TimestampTz>,
    pub(in crate::managed_table) is_partitioned: bool,
}

impl IcebergMetadata {
    /// Derive a relation's initial catalog row from its bootstrapped Iceberg table.
    pub(in crate::managed_table) fn for_bootstrapped_table(
        relid: pg_sys::Oid,
        table: &Table,
    ) -> ManagedResult<Self> {
        let metadata_location =
            table
                .metadata_location()
                .ok_or(IcebergError::InvariantViolated(
                    "materialized Iceberg table has no metadata location",
                ))?;
        Ok(Self {
            relid,
            metadata_location: metadata_location.to_owned(),
            previous_metadata_location: None,
            maintenance_due_at: None,
            is_partitioned: !table
                .metadata()
                .default_partition_spec()
                .is_unpartitioned(),
        })
    }

    pub(super) fn table_oid() -> ManagedResult<pg_sys::Oid> {
        iceberg_relation_oid(ICEBERG_METADATA_TABLE)
    }

    pub(super) fn pkey_oid() -> ManagedResult<pg_sys::Oid> {
        iceberg_relation_oid(ICEBERG_METADATA_PKEY)
    }

    pub(super) fn maintenance_due_index_oid() -> ManagedResult<pg_sys::Oid> {
        iceberg_relation_oid(ICEBERG_METADATA_MAINTENANCE_DUE_IDX)
    }

    /// Execute `f` while holding a primary-key scan over `relid` open.
    pub(super) fn with_relid_tuple<'s, T>(
        catalog: &'s CatalogRelation,
        relid: pg_sys::Oid,
        snapshot: CatalogSnapshot<'s>,
        op: CatalogOp,
        f: impl FnOnce(Option<HeapTupleRef<'_>>) -> ManagedResult<T>,
    ) -> ManagedResult<T> {
        let mut scan = catalog
            .begin_scan(
                Self::pkey_oid()?,
                true,
                snapshot,
                [CatalogScanKey::oid_eq(column::RELID as _, relid)],
            )
            .map_catalog_err(op)?;
        let tuple = scan.get_next().map_catalog_err(op)?;
        f(tuple)
    }

    /// Insert this record. Errors if a row with the same `relid` already exists.
    pub(in crate::managed_table) fn insert(&self) -> ManagedResult<()> {
        let catalog =
            CatalogRelation::open(Self::table_oid()?, pg_sys::RowExclusiveLock as _)
                .map_catalog_err(CatalogOp::Insert)?;

        let mut fields = MetadataTupleBuilder::new();
        fields.set(column::RELID, Some(self.relid));
        fields.set(
            column::METADATA_LOCATION,
            Some(self.metadata_location.as_str()),
        );
        fields.set(
            column::PREVIOUS_METADATA_LOCATION,
            self.previous_metadata_location.as_deref(),
        );
        fields.set(column::MAINTENANCE_DUE_AT, self.maintenance_due_at);
        fields.set(column::IS_PARTITIONED, Some(self.is_partitioned));

        // SAFETY: `catalog` keeps the 5-column `TupleDesc` live across `form`.
        let tuple = unsafe { fields.form(catalog.as_handle().tuple_desc()) };
        catalog
            .catalog_insert(&tuple)
            .map_catalog_err(CatalogOp::Insert)
    }

    pub(in crate::managed_table) fn find_with_snapshot(
        relid: pg_sys::Oid,
        snapshot: CatalogSnapshot<'_>,
    ) -> ManagedResult<Option<Self>> {
        let catalog =
            CatalogRelation::open(Self::table_oid()?, pg_sys::AccessShareLock as _)
                .map_catalog_err(CatalogOp::Read)?;
        Self::with_relid_tuple(&catalog, relid, snapshot, CatalogOp::Read, |tuple| {
            let Some(tuple) = tuple else {
                return Ok(None);
            };
            // SAFETY: `tuple` comes from an active scan of `catalog`.
            let reader = unsafe { MetadataTupleReader::new(&catalog, tuple) };
            Ok(Some(reader.decode()?))
        })
    }

    /// Look up by `relid`; returns [`MetadataCatalogError::NotFound`] when absent.
    pub(in crate::managed_table) fn get(relid: pg_sys::Oid) -> ManagedResult<Self> {
        Self::find_with_snapshot(relid, CatalogSnapshot::Default)?.ok_or(
            ManagedTableError::MetadataCatalog(MetadataCatalogError::NotFound(relid)),
        )
    }

    /// Compare-and-swap update for the row identified by `relid`.
    pub(in crate::managed_table) fn cas_update(
        relid: pg_sys::Oid,
        expected_previous_location: &str,
        new: CasUpdate<'_>,
    ) -> ManagedResult<bool> {
        let catalog =
            CatalogRelation::open(Self::table_oid()?, pg_sys::RowExclusiveLock as _)
                .map_catalog_err(CatalogOp::Update)?;

        Self::with_relid_tuple(
            &catalog,
            relid,
            CatalogSnapshot::Default,
            CatalogOp::Update,
            |old_tuple| {
                let Some(old_tuple) = old_tuple else {
                    return Err(MetadataCatalogError::NotFound(relid).into());
                };
                // SAFETY: `old_tuple` comes from an active scan of `catalog`.
                let reader = unsafe { MetadataTupleReader::new(&catalog, old_tuple) };
                if reader.metadata_location()? != expected_previous_location {
                    return Err(MetadataCatalogError::Conflict.into());
                }

                let mut replacement = MetadataTupleUpdate::new();
                replacement
                    .set(column::METADATA_LOCATION, Some(new.metadata_location));
                replacement.set(
                    column::PREVIOUS_METADATA_LOCATION,
                    new.previous_metadata_location,
                );
                let current_due = reader.maintenance_due_at();
                let maintenance_deadline_advanced = match new.maintenance_schedule {
                    MaintenanceScheduleUpdate::Preserve => false,
                    MaintenanceScheduleUpdate::ScheduleNoLaterThan(proposed)
                        if current_due.is_none_or(|current| proposed < current) =>
                    {
                        replacement.set(column::MAINTENANCE_DUE_AT, Some(proposed));
                        true
                    }
                    MaintenanceScheduleUpdate::ScheduleNoLaterThan(_) => false,
                    MaintenanceScheduleUpdate::CompleteIfDueMatches(expected_due)
                        if current_due == expected_due && current_due.is_some() =>
                    {
                        replacement.set::<pg_sys::TimestampTz>(
                            column::MAINTENANCE_DUE_AT,
                            None,
                        );
                        false
                    }
                    MaintenanceScheduleUpdate::CompleteIfDueMatches(_) => false,
                };

                // SAFETY: `catalog` owns both its `TupleDesc` and `old_tuple`.
                let new_tuple = unsafe {
                    replacement
                        .apply(catalog.as_handle().tuple_desc(), old_tuple.as_raw())
                };
                match catalog
                    .catalog_update_optimistic(old_tuple, &new_tuple)
                    .map_catalog_err(CatalogOp::Update)?
                {
                    CatalogUpdateResult::Success => Ok(maintenance_deadline_advanced),
                    CatalogUpdateResult::Conflict => {
                        Err(MetadataCatalogError::Conflict.into())
                    }
                }
            },
        )
    }

    /// Delete the row for `relid` if present; succeeds when absent.
    pub(in crate::managed_table) fn delete_if_exists(
        relid: pg_sys::Oid,
    ) -> ManagedResult<()> {
        let catalog =
            CatalogRelation::open(Self::table_oid()?, pg_sys::RowExclusiveLock as _)
                .map_catalog_err(CatalogOp::Delete)?;
        Self::with_relid_tuple(
            &catalog,
            relid,
            CatalogSnapshot::Default,
            CatalogOp::Delete,
            |tuple| {
                let Some(tuple) = tuple else {
                    return Ok(());
                };
                catalog
                    .catalog_delete(tuple)
                    .map_catalog_err(CatalogOp::Delete)
            },
        )
    }
}
