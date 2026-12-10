use std::ffi::CStr;

use pgrx::pg_sys;

use crate::datum::PG_EPOCH_USECS_DIFF;
use crate::handles::VacuumParamsHandle;
use crate::maintenance_config::MaintenanceSettings;

/// PostgreSQL command intensity and locking profile.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TableMaintenanceMode {
    Routine,
    Full,
}

/// Provider-relevant PostgreSQL VACUUM options, parsed once at the boundary.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TableMaintenanceOptions {
    pub verbose: bool,
}

impl TableMaintenanceOptions {
    pub fn from_vacuum_params(params: &VacuumParamsHandle<'_>) -> Self {
        let options = params.as_ref().options;
        Self {
            verbose: options & pg_sys::VACOPT_VERBOSE != 0,
        }
    }
}

/// Common resource bounds. Providers define what one selected input object is.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TableMaintenanceBudget {
    pub max_input_objects: u64,
    pub max_input_bytes: u64,
    pub max_group_objects: u64,
    pub max_group_bytes: u64,
}

impl TableMaintenanceBudget {
    pub fn configured() -> Self {
        let budget = MaintenanceSettings::load().vacuum_budget();
        Self {
            max_input_objects: budget.max_input_objects,
            max_input_bytes: budget.max_input_bytes,
            max_group_objects: budget.max_group_objects,
            max_group_bytes: budget.max_group_bytes,
        }
    }

    pub fn without_soft_limit(self, mode: TableMaintenanceMode) -> Self {
        match mode {
            TableMaintenanceMode::Routine => self,
            TableMaintenanceMode::Full => Self {
                max_input_objects: u64::MAX,
                max_input_bytes: u64::MAX,
                ..self
            },
        }
    }
}

/// A command-stable Unix epoch timestamp in milliseconds.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct TableMaintenanceCommandTime(i64);

impl TableMaintenanceCommandTime {
    const POSTGRES_TO_UNIX_EPOCH_MS: i64 = PG_EPOCH_USECS_DIFF / 1_000;

    pub fn now() -> Result<Self, super::TableMaintenanceError> {
        let pg_timestamp_us = unsafe { pg_sys::GetCurrentStatementStartTimestamp() };
        Self::from_pg_timestamptz(pg_timestamp_us).ok_or_else(|| {
            super::TableMaintenanceError::framework(
                "PostgreSQL command timestamp is outside Unix millisecond range",
            )
        })
    }

    /// Convert a valid finite PostgreSQL `TimestampTz` to Unix-epoch
    /// milliseconds, matching `IS_VALID_TIMESTAMP` in PostgreSQL's
    /// `datatype/timestamp.h`.
    pub const fn from_pg_timestamptz(pg_us: pg_sys::TimestampTz) -> Option<Self> {
        if pg_us < pg_sys::MIN_TIMESTAMP || pg_us >= pg_sys::END_TIMESTAMP {
            return None;
        }
        let pg_ms = pg_us.div_euclid(1_000);
        let Some(unix_ms) = pg_ms.checked_add(Self::POSTGRES_TO_UNIX_EPOCH_MS) else {
            return None;
        };
        Some(Self(unix_ms))
    }

    pub const fn from_unix_epoch_ms(value: i64) -> Self {
        Self(value)
    }

    pub const fn unix_epoch_ms(self) -> i64 {
        self.0
    }

    /// Convert to a valid finite PostgreSQL `TimestampTz`, matching
    /// `IS_VALID_TIMESTAMP` in PostgreSQL's `datatype/timestamp.h`.
    pub const fn to_pg_timestamptz(self) -> Option<pg_sys::TimestampTz> {
        let Some(pg_ms) = self.0.checked_sub(Self::POSTGRES_TO_UNIX_EPOCH_MS) else {
            return None;
        };
        let Some(pg_us) = pg_ms.checked_mul(1_000) else {
            return None;
        };
        if pg_us < pg_sys::MIN_TIMESTAMP || pg_us >= pg_sys::END_TIMESTAMP {
            return None;
        }
        Some(pg_us)
    }
}

/// One bounded provider-specific observability counter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TableMaintenanceMetric {
    pub name: &'static CStr,
    pub value: u64,
}

/// Common result counters for one relation.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TableMaintenanceReport {
    pub groups_rewritten: u64,
    pub input_objects: u64,
    pub input_bytes: u64,
    pub output_objects: u64,
    pub output_bytes: u64,
    pub snapshots_expired: u64,
    pub manifests_rewritten: u64,
    pub objects_scheduled_for_deletion: u64,
    pub cas_retries: u64,
    provider_metrics: Vec<TableMaintenanceMetric>,
}

impl TableMaintenanceReport {
    const MAX_PROVIDER_METRICS: usize = 32;

    pub fn record_provider_metric(
        &mut self,
        metric: TableMaintenanceMetric,
    ) -> Result<(), super::TableMaintenanceError> {
        if let Some(existing) = self
            .provider_metrics
            .iter_mut()
            .find(|existing| existing.name == metric.name)
        {
            existing.value = metric.value;
            return Ok(());
        }
        if self.provider_metrics.len() == Self::MAX_PROVIDER_METRICS {
            return Err(super::TableMaintenanceError::framework(
                "table-maintenance provider report exceeded 32 metrics",
            ));
        }
        self.provider_metrics.push(metric);
        Ok(())
    }

    pub fn provider_metrics(&self) -> &[TableMaintenanceMetric] {
        &self.provider_metrics
    }
}

/// Lightweight provider inspection used by common diagnostics.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TableMaintenanceStats {
    pub provider: String,
    pub format: Option<String>,
    pub history_points: u64,
    pub current_content_objects: u64,
    pub current_content_bytes: u64,
    pub retained_content_objects: u64,
    pub retained_content_bytes: u64,
    pub current_data_objects: u64,
    pub current_data_bytes: u64,
    pub retained_data_objects: u64,
    pub retained_data_bytes: u64,
}
