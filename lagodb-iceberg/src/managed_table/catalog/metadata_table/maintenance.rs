//! Maintenance queue scanning and schedule transitions on `iceberg.iceberg_metadata`.

use lagodb_core::catalog::{
    CatalogRelation, CatalogScanKey, CatalogSnapshot, CatalogUpdateResult,
};
use pgrx::pg_sys;

use super::row::{MetadataTupleReader, MetadataTupleUpdate, column};
use super::{CatalogOp, CatalogResultExt, IcebergMetadata};
use crate::error::IcebergError;
use crate::managed_table::ManagedResult;
use crate::managed_table::catalog::error::MetadataCatalogError;

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub(in crate::managed_table) enum MaintenanceScheduleUpdate {
    #[default]
    Preserve,
    ScheduleNoLaterThan(pg_sys::TimestampTz),
    CompleteIfDueMatches(Option<pg_sys::TimestampTz>),
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(in crate::managed_table) struct MaintenanceCompletionToken {
    pub(in crate::managed_table) metadata_location: String,
    pub(in crate::managed_table) maintenance_due_at: Option<pg_sys::TimestampTz>,
}

impl MaintenanceCompletionToken {
    /// Schedule update for a commit rebased on `latest_location`. The due
    /// deadline is completed only while the catalog still points at the
    /// metadata this token was issued for.
    pub(in crate::managed_table) fn completion_schedule(
        &self,
        latest_location: &str,
    ) -> MaintenanceScheduleUpdate {
        if self.metadata_location == latest_location {
            MaintenanceScheduleUpdate::CompleteIfDueMatches(self.maintenance_due_at)
        } else {
            MaintenanceScheduleUpdate::Preserve
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(in crate::managed_table) struct MaintenanceCandidate {
    pub(in crate::managed_table) relid: pg_sys::Oid,
    pub(in crate::managed_table) metadata_location: String,
    pub(in crate::managed_table) due_at: pg_sys::TimestampTz,
}

impl MaintenanceCandidate {
    pub(in crate::managed_table) fn matches(
        &self,
        token: &MaintenanceCompletionToken,
    ) -> bool {
        self.metadata_location == token.metadata_location
            && Some(self.due_at) == token.maintenance_due_at
    }
}

impl IcebergMetadata {
    pub(in crate::managed_table) fn maintenance_candidates(
        limit: usize,
        now: pg_sys::TimestampTz,
    ) -> ManagedResult<Vec<MaintenanceCandidate>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let catalog =
            CatalogRelation::open(Self::table_oid()?, pg_sys::AccessShareLock as _)
                .map_catalog_err(CatalogOp::Read)?;
        let mut scan = catalog
            .begin_ordered_scan(
                Self::maintenance_due_index_oid()?,
                CatalogSnapshot::Default,
                [CatalogScanKey::timestamptz_le(
                    column::MAINTENANCE_DUE_AT as _,
                    now,
                )],
            )
            .map_catalog_err(CatalogOp::Read)?;
        let mut candidates = Vec::with_capacity(limit);
        while candidates.len() < limit {
            let Some(tuple) = scan.get_next().map_catalog_err(CatalogOp::Read)?
            else {
                break;
            };
            // SAFETY: `tuple` comes from an active scan of `catalog`.
            let reader = unsafe { MetadataTupleReader::new(&catalog, tuple) };
            let due_at = reader.maintenance_due_at().ok_or_else(|| {
                MetadataCatalogError::InvalidRecord(
                    "maintenance_due_at (attno 4) is null on due-index scan"
                        .to_owned(),
                )
            })?;
            candidates.push(MaintenanceCandidate {
                relid: reader.relid()?,
                metadata_location: reader.metadata_location()?,
                due_at,
            });
        }
        Ok(candidates)
    }

    pub(in crate::managed_table) fn next_maintenance_due_at()
    -> ManagedResult<Option<pg_sys::TimestampTz>> {
        let catalog =
            CatalogRelation::open(Self::table_oid()?, pg_sys::AccessShareLock as _)
                .map_catalog_err(CatalogOp::Read)?;
        let mut scan = catalog
            .begin_ordered_scan(
                Self::maintenance_due_index_oid()?,
                CatalogSnapshot::Default,
                [],
            )
            .map_catalog_err(CatalogOp::Read)?;
        let Some(tuple) = scan.get_next().map_catalog_err(CatalogOp::Read)? else {
            return Ok(None);
        };
        // SAFETY: `tuple` comes from an active scan of `catalog`.
        let reader = unsafe { MetadataTupleReader::new(&catalog, tuple) };
        Ok(reader.maintenance_due_at())
    }

    pub(in crate::managed_table) fn defer_maintenance(
        candidate: &MaintenanceCandidate,
        retry_at: pg_sys::TimestampTz,
    ) -> ManagedResult<bool> {
        let catalog =
            CatalogRelation::open(Self::table_oid()?, pg_sys::RowExclusiveLock as _)
                .map_catalog_err(CatalogOp::Update)?;
        Self::with_relid_tuple(
            &catalog,
            candidate.relid,
            CatalogSnapshot::Default,
            CatalogOp::Update,
            |old_tuple| {
                let Some(old_tuple) = old_tuple else {
                    return Ok(false);
                };
                // SAFETY: `old_tuple` comes from an active scan of `catalog`.
                let reader = unsafe { MetadataTupleReader::new(&catalog, old_tuple) };
                if reader.metadata_location()? != candidate.metadata_location
                    || reader.maintenance_due_at() != Some(candidate.due_at)
                {
                    return Ok(false);
                }
                let mut replacement = MetadataTupleUpdate::new();
                replacement.set(column::MAINTENANCE_DUE_AT, Some(retry_at));
                // SAFETY: `catalog` owns both its `TupleDesc` and `old_tuple`.
                let new_tuple = unsafe {
                    replacement
                        .apply(catalog.as_handle().tuple_desc(), old_tuple.as_raw())
                };
                Ok(matches!(
                    catalog
                        .catalog_update_optimistic(old_tuple, &new_tuple)
                        .map_catalog_err(CatalogOp::Update)?,
                    CatalogUpdateResult::Success
                ))
            },
        )
    }

    pub(in crate::managed_table) fn finish_maintenance(
        relid: pg_sys::Oid,
        expected_location: &str,
        schedule: MaintenanceScheduleUpdate,
    ) -> ManagedResult<()> {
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
                if reader.metadata_location()? != expected_location {
                    return Err(MetadataCatalogError::Conflict.into());
                }
                let mut replacement = MetadataTupleUpdate::new();
                match schedule {
                    MaintenanceScheduleUpdate::CompleteIfDueMatches(expected_due) => {
                        // A newer due value represents work this maintenance plan
                        // did not authorize itself to complete.
                        if reader.maintenance_due_at() == expected_due {
                            replacement.set::<pg_sys::TimestampTz>(
                                column::MAINTENANCE_DUE_AT,
                                None,
                            );
                        }
                    }
                    MaintenanceScheduleUpdate::Preserve => {}
                    MaintenanceScheduleUpdate::ScheduleNoLaterThan(_) => {
                        return Err(IcebergError::InvariantViolated(
                            "maintenance completion cannot schedule new maintenance work",
                        )
                        .into());
                    }
                }
                // SAFETY: `catalog` owns both its `TupleDesc` and `old_tuple`.
                let new_tuple = unsafe {
                    replacement
                        .apply(catalog.as_handle().tuple_desc(), old_tuple.as_raw())
                };
                match catalog
                    .catalog_update_optimistic(old_tuple, &new_tuple)
                    .map_catalog_err(CatalogOp::Update)?
                {
                    CatalogUpdateResult::Success => Ok(()),
                    CatalogUpdateResult::Conflict => {
                        Err(MetadataCatalogError::Conflict.into())
                    }
                }
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maintenance_candidate_matches_location_and_due_token() {
        let candidate = MaintenanceCandidate {
            relid: pg_sys::Oid::from(42_u32),
            metadata_location: "metadata/v1.json".to_owned(),
            due_at: 100,
        };

        assert!(candidate.matches(&MaintenanceCompletionToken {
            metadata_location: "metadata/v1.json".to_owned(),
            maintenance_due_at: Some(100),
        }));
        assert!(!candidate.matches(&MaintenanceCompletionToken {
            metadata_location: "metadata/v2.json".to_owned(),
            maintenance_due_at: Some(100),
        }));
        assert!(!candidate.matches(&MaintenanceCompletionToken {
            metadata_location: "metadata/v1.json".to_owned(),
            maintenance_due_at: Some(101),
        }));
    }
}
