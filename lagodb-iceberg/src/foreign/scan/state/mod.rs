//! Typed ForeignScan lifecycle over the shared Iceberg query reader.

mod begin;
mod execution;
mod mutation;

use core::ffi::c_void;

use lagodb_core::fdw::{
    ForeignScanError, ReScanForeignScanContext, ScanSlotWriter,
    StartForeignScanContext,
};
use lagodb_core::runtime_api::TableScanTaskMetrics;
use pgrx::pg_sys;

use super::ForeignTargetScanContext;
use crate::foreign::provider::LagodbIceberg;
use crate::predicate::IcebergBoundPredicate;
use crate::scan::{PreparedScan, ReaderPredicate};

use execution::{PostgresParallelScan, SerialScan};
use mutation::{MutationTargetScan, PreparedMutationScan};

/// Per-scan provider state inside the FDW framework wrapper.
pub(crate) struct IcebergFdwScanState {
    execution: ScanExecutionState,
}

/// Closed set of ForeignScan execution modes and the lifecycle boundaries
/// PostgreSQL makes externally visible. Begin constructs the first state;
/// Start consumes it and returns its successor.
enum ScanExecutionState {
    SerialAwaitingStart(PreparedScan),
    SerialScan(SerialScan),
    /// Spans Start: Gather initializes DSM before the leader runs its subplan,
    /// reinitializes it after a rescan whether or not the leader started, and
    /// a non-participating leader never starts.
    PostgresParallelScan(PostgresParallelScan),
    MutationAwaitingStart(PreparedMutationScan),
    MutationTargetScan(MutationTargetScan),
}

impl IcebergFdwScanState {
    pub(super) fn task_metrics(&self) -> Option<TableScanTaskMetrics> {
        match &self.execution {
            ScanExecutionState::SerialScan(scan) => scan.task_metrics(),
            ScanExecutionState::PostgresParallelScan(scan) => scan.task_metrics(),
            _ => None,
        }
    }

    pub(super) fn start(
        self,
        context: StartForeignScanContext<'_, LagodbIceberg>,
    ) -> Result<Self, ForeignScanError> {
        let predicate = ReaderPredicate::new(
            IcebergBoundPredicate::conjoin_row_filter(context.filters.iter()),
        );
        let execution = match self.execution {
            ScanExecutionState::SerialAwaitingStart(prepared) => {
                ScanExecutionState::SerialScan(SerialScan::open(prepared, predicate)?)
            }
            ScanExecutionState::PostgresParallelScan(mut scan) => {
                scan.start(predicate);
                ScanExecutionState::PostgresParallelScan(scan)
            }
            ScanExecutionState::MutationAwaitingStart(prepared) => {
                ScanExecutionState::MutationTargetScan(prepared.start(predicate)?)
            }
            ScanExecutionState::SerialScan(_)
            | ScanExecutionState::MutationTargetScan(_) => {
                unreachable!("the FDW framework starts a provider scan once")
            }
        };
        Ok(Self { execution })
    }

    /// Mutation context of a begun target scan, read by BeginForeignModify
    /// after BeginForeignScan and before any row is produced.
    pub(in crate::foreign) fn mutation_context(
        &self,
    ) -> Option<ForeignTargetScanContext> {
        match &self.execution {
            ScanExecutionState::MutationAwaitingStart(prepared) => {
                Some(prepared.context())
            }
            _ => None,
        }
    }

    /// Dispatch one PostgreSQL tuple callback to its fixed execution mode.
    /// This is the only mode branch on the per-row ForeignScan path.
    pub(super) fn next_slot(
        &mut self,
        output: &mut ScanSlotWriter<'_>,
    ) -> Result<bool, ForeignScanError> {
        match &mut self.execution {
            ScanExecutionState::SerialScan(scan) => scan.next_slot(output),
            ScanExecutionState::PostgresParallelScan(scan) => scan.next_slot(output),
            ScanExecutionState::MutationTargetScan(scan) => scan.next_slot(output),
            ScanExecutionState::SerialAwaitingStart(_)
            | ScanExecutionState::MutationAwaitingStart(_) => {
                unreachable!("the FDW framework produces rows only after Start")
            }
        }
    }

    pub(super) fn rescan(
        &mut self,
        context: ReScanForeignScanContext<'_, LagodbIceberg>,
    ) -> Result<(), ForeignScanError> {
        let replacement = context
            .filters_changed
            .then(|| {
                IcebergBoundPredicate::conjoin_row_filter(context.filters.iter())
            })
            .map(ReaderPredicate::new);
        match &mut self.execution {
            ScanExecutionState::SerialScan(scan) => scan.rescan(replacement),
            ScanExecutionState::PostgresParallelScan(scan) => {
                scan.rescan(replacement);
                Ok(())
            }
            ScanExecutionState::MutationTargetScan(scan) => scan.rescan(replacement),
            ScanExecutionState::SerialAwaitingStart(_)
            | ScanExecutionState::MutationAwaitingStart(_) => {
                unreachable!("the FDW framework rescans a provider only after Start")
            }
        }
    }

    pub(super) fn parallel_workers_allowed(&self) -> bool {
        self.parallel().workers_allowed()
    }

    pub(super) fn estimate_dsm(&self) -> Result<pg_sys::Size, ForeignScanError> {
        self.parallel().estimate_dsm()
    }

    pub(super) unsafe fn initialize_dsm(
        &mut self,
        coordinate: *mut c_void,
    ) -> Result<(), ForeignScanError> {
        unsafe { self.parallel_mut().initialize_dsm(coordinate) }
    }

    pub(super) fn reinitialize_dsm(&mut self) -> Result<(), ForeignScanError> {
        self.parallel_mut().reinitialize_dsm()
    }

    pub(super) unsafe fn initialize_worker(
        &mut self,
        coordinate: *mut c_void,
    ) -> Result<(), ForeignScanError> {
        unsafe { self.parallel_mut().initialize_worker(coordinate) }
    }

    /// PostgreSQL shuts down every ForeignScan, parallel-aware or not.
    pub(super) fn shutdown_parallel(&mut self) {
        if let ScanExecutionState::PostgresParallelScan(scan) = &mut self.execution {
            scan.shutdown();
        }
    }

    /// PostgreSQL invokes the DSM callbacks only for a `parallel_aware` plan,
    /// which the framework emits only for SELECT scans, and Begin builds
    /// exactly those as `PostgresParallelScan`.
    fn parallel(&self) -> &PostgresParallelScan {
        let ScanExecutionState::PostgresParallelScan(scan) = &self.execution else {
            unreachable!("DSM callback reached a non-parallel Iceberg scan")
        };
        scan
    }

    fn parallel_mut(&mut self) -> &mut PostgresParallelScan {
        let ScanExecutionState::PostgresParallelScan(scan) = &mut self.execution
        else {
            unreachable!("DSM callback reached a non-parallel Iceberg scan")
        };
        scan
    }
}
