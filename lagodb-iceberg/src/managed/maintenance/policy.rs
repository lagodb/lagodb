//! Table-root containment guard and command-level VACUUM policy.

use iceberg_lite::spec::TableMetadata;
use iceberg_lite::transaction::ExpireSnapshotsAction;
use lagodb_core::table_maintenance::{
    TableMaintenanceBudget, TableMaintenanceCommandTime, TableMaintenanceMode,
};
use pgrx::pg_sys;

use crate::managed::ManagedResult;
use crate::managed::gucs::{
    auto_maintenance_naptime, vacuum_compact_data_files, vacuum_orphan_retention_ms,
};

use super::error::IcebergVacuumError;

#[derive(Clone, Debug)]
pub(super) struct ManagedTableRoot {
    root: String,
    child_prefix: String,
}

impl ManagedTableRoot {
    pub(super) fn new(expected: String, actual: &str) -> ManagedResult<Self> {
        let root = expected.trim_end_matches('/').to_owned();
        if root.is_empty()
            || root.split('/').any(|segment| segment == "..")
            || actual.trim_end_matches('/') != root
        {
            return Err(IcebergVacuumError::UnsafePath(actual.to_owned()).into());
        }
        let child_prefix = format!("{root}/");
        Ok(Self { root, child_prefix })
    }

    pub(super) fn ensure_table_location(&self, location: &str) -> ManagedResult<()> {
        if location.trim_end_matches('/') != self.root {
            return Err(IcebergVacuumError::UnsafePath(location.to_owned()).into());
        }
        Ok(())
    }

    pub(super) fn ensure_path(&self, path: &str) -> ManagedResult<()> {
        if path.split('/').any(|segment| segment == "..")
            || !path.starts_with(&self.child_prefix)
        {
            return Err(IcebergVacuumError::UnsafePath(path.to_owned()).into());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct VacuumPolicy {
    pub(super) mode: TableMaintenanceMode,
    pub(super) command_time: TableMaintenanceCommandTime,
    pub(super) budget: TableMaintenanceBudget,
    pub(super) compact_data_files: bool,
    pub(super) orphan_retention_ms: i64,
}

impl VacuumPolicy {
    pub(super) fn new(
        mode: TableMaintenanceMode,
        command_time: TableMaintenanceCommandTime,
        budget: TableMaintenanceBudget,
    ) -> Self {
        Self {
            mode,
            command_time,
            budget: budget.without_soft_limit(mode),
            compact_data_files: mode == TableMaintenanceMode::Full
                || vacuum_compact_data_files(),
            orphan_retention_ms: vacuum_orphan_retention_ms(),
        }
    }
}

/// Computes the next maintenance deadline after a VACUUM attempt finishes.
///
/// Two follow-up sources require revisiting a table without waiting for fresh
/// foreground DML:
/// 1. Budget-truncated compaction (`selected_groups < eligible_groups`), paced
///    by `auto_maintenance_naptime_s`.
/// 2. Retained snapshots or non-main refs that will age past their configured
///    retention policy, delegating retention rules to `iceberg-lite` and
///    throttling already-due follow-ups by `auto_maintenance_naptime_s`.
pub(super) struct MaintenanceFollowUpSchedule;

impl MaintenanceFollowUpSchedule {
    pub(super) fn next_due_at(
        metadata: &TableMetadata,
        has_more_compaction_work: bool,
    ) -> ManagedResult<Option<pg_sys::TimestampTz>> {
        // SAFETY: PostgreSQL backend clock is initialized during commit assessment.
        let now = unsafe { pg_sys::GetCurrentTimestamp() };
        let micros =
            i64::try_from(auto_maintenance_naptime().as_micros()).unwrap_or(i64::MAX);
        let naptime_due_at = now.saturating_add(micros);
        let compaction_due_at = has_more_compaction_work.then_some(naptime_due_at);

        // TODO(dependency): fix this in apache/iceberg-rust and iceberg-lite,
        // then remove this note after syncing the corrected semantics. PR #2591
        // currently walks every branch ancestor instead of stopping at the
        // first expired ancestor, unlike the Iceberg spec/Java implementation
        // when allowed clock skew makes ancestry timestamps non-monotonic.
        // Keep deadline prediction coupled to the dependency in the meantime:
        // compensating only here would drift from the action that actually
        // removes snapshots and could repeatedly schedule work that makes no
        // progress.
        let expiration_due_at = ExpireSnapshotsAction::next_expiration_ms(metadata)?
            .and_then(|expiry_ms| {
                // `ExpireSnapshotsAction` expires strictly older millisecond
                // timestamps (`ts < as_of_ms - age`), so an expiry within the
                // current millisecond (`expiry_ms <= now_ms + 1`) is already
                // due (for instance an intermediate rewrite snapshot created
                // after the frozen command time under zero retention). Pace it
                // with `auto_maintenance_naptime_s` so it cannot spin or bypass
                // compaction budget pacing.
                let now_ms = TableMaintenanceCommandTime::from_pg_timestamptz(now)
                    .map(TableMaintenanceCommandTime::unix_epoch_ms);
                if now_ms.is_some_and(|current_ms| {
                    expiry_ms <= current_ms.saturating_add(1)
                }) {
                    Some(naptime_due_at)
                } else {
                    TableMaintenanceCommandTime::from_unix_epoch_ms(expiry_ms)
                        .to_pg_timestamptz()
                }
            });

        Ok(match (compaction_due_at, expiration_due_at) {
            (Some(compaction), Some(expiration)) => Some(compaction.min(expiration)),
            (compaction, expiration) => compaction.or(expiration),
        })
    }
}
