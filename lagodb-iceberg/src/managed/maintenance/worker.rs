//! Bounded opportunistic Iceberg maintenance scheduled by `lagodb_base`.

use std::time::Duration;

use lagodb_core::diag::{PgReportError, report_warning};
use lagodb_core::extension_worker::{
    WorkerContext, WorkerSchedule, WorkerTransaction,
};
use lagodb_core::handles::RelationGuard;
use lagodb_core::table_maintenance::{
    TableMaintenanceBudget, TableMaintenanceCommandTime, TableMaintenanceMode,
    TableMaintenanceOptions, TableMaintenanceRequest,
};
use pgrx::check_for_interrupts;
use pgrx::datum::Internal;
use pgrx::prelude::*;

use super::operations::{IcebergTableMaintenance, MaintenanceExecution};
use crate::managed::catalog::IcebergRelationExt;
use crate::managed::catalog::metadata_table::{
    IcebergMetadata, MaintenanceCandidate, MaintenanceScheduleUpdate,
};
use crate::managed::gucs::{
    auto_maintenance_enabled, auto_maintenance_max_tables, auto_maintenance_naptime,
};

#[derive(Clone, Copy)]
struct SchedulerPolicy {
    naptime: Duration,
    max_tables: usize,
}

impl SchedulerPolicy {
    fn configured() -> Self {
        Self {
            naptime: auto_maintenance_naptime(),
            max_tables: auto_maintenance_max_tables(),
        }
    }

    fn timestamp_after_now(self) -> pg_sys::TimestampTz {
        let micros = i64::try_from(self.naptime.as_micros()).unwrap_or(i64::MAX);
        unsafe { pg_sys::GetCurrentTimestamp() }.saturating_add(micros)
    }

    fn delay_until(timestamp: pg_sys::TimestampTz) -> Duration {
        let now = unsafe { pg_sys::GetCurrentTimestamp() };
        Duration::from_micros(
            u64::try_from(timestamp.saturating_sub(now)).unwrap_or_default(),
        )
        .max(Duration::from_millis(1))
    }
}

enum MaintenanceAttempt {
    Completed,
    LockSkipped,
    StaleCandidate,
}

/// Stateful single-cycle driver for opportunistic Iceberg table maintenance.
struct MaintenanceWorker<'a> {
    context: &'a WorkerContext<'a>,
    policy: SchedulerPolicy,
}

impl<'a> MaintenanceWorker<'a> {
    fn execute_cycle(context: &'a WorkerContext<'a>) -> WorkerSchedule {
        context.process_config_reload_if_pending();
        if !auto_maintenance_enabled() {
            return WorkerSchedule::Idle;
        }
        Self {
            context,
            policy: SchedulerPolicy::configured(),
        }
        .run()
    }

    fn run(self) -> WorkerSchedule {
        let candidates = match WorkerTransaction::run(|| self.load_candidates()) {
            Ok(candidates) => candidates,
            Err(error) => {
                report_warning(format_args!(
                    "automatic Iceberg maintenance could not load due tables: {error}"
                ));
                return WorkerSchedule::RunAfter(self.policy.naptime);
            }
        };

        for candidate in candidates.iter().take(self.policy.max_tables) {
            self.context.process_config_reload_if_pending();
            check_for_interrupts();
            match WorkerTransaction::run(|| Self::maintain_relation(candidate)) {
                Ok(
                    MaintenanceAttempt::Completed
                    | MaintenanceAttempt::StaleCandidate,
                ) => {}
                Ok(MaintenanceAttempt::LockSkipped) => {
                    if let Err(error) =
                        WorkerTransaction::run(|| self.defer_candidate(candidate))
                    {
                        report_warning(format_args!(
                            "automatic Iceberg maintenance could not defer locked relation {}: {}",
                            candidate.relid.to_u32(),
                            error,
                        ));
                    }
                }
                Err(error) => {
                    if let Err(defer_error) =
                        WorkerTransaction::run(|| self.defer_candidate(candidate))
                    {
                        report_warning(format_args!(
                            "automatic Iceberg maintenance could not defer failed relation {}: {}",
                            candidate.relid.to_u32(),
                            defer_error,
                        ));
                    }
                    report_warning(format_args!(
                        "automatic Iceberg maintenance skipped relation {}: {}",
                        candidate.relid.to_u32(),
                        error,
                    ));
                }
            }
            check_for_interrupts();
        }

        WorkerTransaction::run(Self::next_schedule).unwrap_or_else(|error| {
            report_warning(format_args!(
                "automatic Iceberg maintenance could not determine its next deadline: {error}"
            ));
            WorkerSchedule::RunAfter(self.policy.naptime)
        })
    }

    fn maintain_relation(
        candidate: &MaintenanceCandidate,
    ) -> Result<MaintenanceAttempt, PgReportError> {
        let relid = candidate.relid;
        let metadata_location = candidate.metadata_location.as_str();
        let locked = unsafe {
            pg_sys::ConditionalLockRelationOid(
                relid,
                pg_sys::ShareUpdateExclusiveLock as pg_sys::LOCKMODE,
            )
        };
        if !locked {
            return Ok(MaintenanceAttempt::LockSkipped);
        }
        let relation =
            RelationGuard::open_table(relid, pg_sys::NoLock as pg_sys::LOCKMODE)?;
        let relation = relation.as_handle();
        if !relation.is_iceberg() {
            IcebergMetadata::finish_maintenance(
                relid,
                metadata_location,
                MaintenanceScheduleUpdate::CompleteIfDueMatches {
                    expected_due: Some(candidate.due_at),
                    next_due: None,
                },
            )
            .map_err(PgReportError::from_domain_error)?;
            return Ok(MaintenanceAttempt::Completed);
        }
        let command_time = TableMaintenanceCommandTime::now()
            .map_err(PgReportError::from_domain_error)?;
        match IcebergTableMaintenance::execute_scheduled(
            TableMaintenanceRequest {
                relation: &relation,
                mode: TableMaintenanceMode::Routine,
                options: TableMaintenanceOptions::default(),
                budget: TableMaintenanceBudget::configured(),
                command_time,
            },
            candidate,
        )
        .map_err(PgReportError::from_domain_error)?
        {
            MaintenanceExecution::Executed => Ok(MaintenanceAttempt::Completed),
            MaintenanceExecution::StaleCandidate => {
                Ok(MaintenanceAttempt::StaleCandidate)
            }
        }
    }

    fn load_candidates(&self) -> Result<Vec<MaintenanceCandidate>, PgReportError> {
        let now = unsafe { pg_sys::GetCurrentTimestamp() };
        IcebergMetadata::maintenance_candidates(
            self.policy.max_tables.saturating_add(1),
            now,
        )
        .map_err(PgReportError::from_domain_error)
    }

    fn defer_candidate(
        &self,
        candidate: &MaintenanceCandidate,
    ) -> Result<(), PgReportError> {
        IcebergMetadata::defer_maintenance(
            candidate,
            self.policy.timestamp_after_now(),
        )
        .map(|_| ())
        .map_err(PgReportError::from_domain_error)
    }

    fn next_schedule() -> Result<WorkerSchedule, PgReportError> {
        let next = IcebergMetadata::next_maintenance_due_at()
            .map_err(PgReportError::from_domain_error)?;
        Ok(match next {
            None => WorkerSchedule::Idle,
            Some(timestamp)
                if timestamp <= unsafe { pg_sys::GetCurrentTimestamp() } =>
            {
                WorkerSchedule::RunImmediately
            }
            Some(timestamp) => {
                WorkerSchedule::RunAfter(SchedulerPolicy::delay_until(timestamp))
            }
        })
    }
}

#[pg_schema]
mod iceberg {
    use super::*;

    #[pg_extern]
    fn maintenance_worker(worker_context: Internal) -> i64 {
        // SAFETY: this SQL-inaccessible `internal` argument is supplied only
        // by the LagoDB runtime extension-worker wrapper.
        let worker_context = unsafe { WorkerContext::from_internal(&worker_context) };
        MaintenanceWorker::execute_cycle(&worker_context).into_raw()
    }
}
