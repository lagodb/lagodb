//! Shared native-parallel lifecycle for PostgreSQL query scan adapters.

use core::ffi::c_void;
use std::mem;
use std::sync::Arc;

use lagodb_core::parallel_scan::{
    ParallelScanCoordinator, ParallelScanError, PreparedParallelScan,
};
use pgrx::pg_sys;

use super::{TaskGrouping, TaskInventory};
use crate::scan::{PreparedScan, ScanError, SlotCursor};

/// PostgreSQL DSM attachment, task inventory, and worker-local cursor.
pub(crate) struct PostgresParallelExecution {
    cursor: Option<SlotCursor>,
    state: ExecutionState,
}

enum ExecutionState {
    Unattached(ParallelScanCoordinator),
    Shared(Box<SharedExecution>),
    SerialComplete,
}

/// Resources whose lifetimes are tied to one attached DSM segment.
struct SharedExecution {
    // Declared before `coordinator` so dropping this state releases the DSM
    // slice view before detaching the coordinator.
    inventory: TaskInventory,
    coordinator: ParallelScanCoordinator,
}

impl PostgresParallelExecution {
    pub(crate) fn new() -> Self {
        Self {
            cursor: None,
            state: ExecutionState::Unattached(ParallelScanCoordinator::default()),
        }
    }

    pub(crate) fn prepare(
        &mut self,
        scan: &mut PreparedScan,
    ) -> Result<(), ScanError> {
        let tasks = scan.plan_tasks()?;
        let grouped =
            TaskGrouping::from_properties(scan.table_properties())?.group(&tasks)?;
        let work_count = u32::try_from(grouped.group_count()).map_err(|_| {
            ScanError::worker_payload("native parallel group count exceeds u32")
        })?;
        let projection = scan.projection();
        let bytes = TaskInventory::encode(
            projection.schema(),
            projection.field_ids(),
            &tasks,
            grouped,
        )?;
        let mut coordinator = ParallelScanCoordinator::default();
        coordinator.prepare(PreparedParallelScan::new(bytes, work_count)?);
        self.state = ExecutionState::Unattached(coordinator);
        Ok(())
    }

    pub(crate) fn estimate(&self) -> Result<pg_sys::Size, ScanError> {
        let ExecutionState::Unattached(coordinator) = &self.state else {
            return Err(ParallelScanError::NotPrepared.into());
        };
        Ok(coordinator.estimate()?)
    }

    pub(crate) unsafe fn initialize(
        &mut self,
        coordinate: *mut c_void,
        scan: &PreparedScan,
    ) -> Result<(), ScanError> {
        let ExecutionState::Unattached(mut coordinator) = mem::replace(
            &mut self.state,
            ExecutionState::Unattached(ParallelScanCoordinator::default()),
        ) else {
            return Err(ParallelScanError::NotPrepared.into());
        };
        unsafe { coordinator.initialize(coordinate) }?;
        self.finish_attach(coordinator, scan)
    }

    pub(crate) unsafe fn attach_worker(
        &mut self,
        coordinate: *mut c_void,
        scan: &PreparedScan,
    ) -> Result<(), ScanError> {
        let mut coordinator = ParallelScanCoordinator::default();
        unsafe { coordinator.attach(coordinate) };
        self.finish_attach(coordinator, scan)
    }

    /// Reset shared claim state and clear the local cursor for a Gather rescan.
    ///
    /// PostgreSQL's `ExecParallelReinitialize` reuses the initialized DSM
    /// segment without invoking `Shutdown*Scan`, so this execution must already
    /// hold its attached `Shared` inventory.
    pub(crate) fn reinitialize_shared(&mut self) -> Result<(), ScanError> {
        let ExecutionState::Shared(shared) = &self.state else {
            return Err(ParallelScanError::NotAttached.into());
        };
        shared.coordinator.reinitialize()?;
        self.cursor = None;
        Ok(())
    }

    pub(crate) fn reset_local(&mut self) {
        self.cursor = None;
        if matches!(self.state, ExecutionState::SerialComplete) {
            self.state =
                ExecutionState::Unattached(ParallelScanCoordinator::default());
        }
    }

    /// The open task-group cursor, opening the next claimed group when none
    /// is open. Returns `None` at global EOF.
    pub(crate) fn cursor_or_open(
        &mut self,
        scan: &mut PreparedScan,
    ) -> Result<Option<&mut SlotCursor>, ScanError> {
        if self.cursor.is_none() {
            self.cursor = self.open_next(scan)?;
        }
        Ok(self.cursor.as_mut())
    }

    /// Close an exhausted task-group cursor.
    pub(crate) fn finish_cursor(&mut self) {
        self.cursor = None;
    }

    /// Claim and open the next task group. Returns `None` at global EOF.
    fn open_next(
        &mut self,
        scan: &mut PreparedScan,
    ) -> Result<Option<SlotCursor>, ScanError> {
        let (inventory, coordinator) = match &self.state {
            ExecutionState::Shared(shared) => {
                (&shared.inventory, &shared.coordinator)
            }
            ExecutionState::SerialComplete => return Ok(None),
            ExecutionState::Unattached(_) => {
                // PostgreSQL can execute a parallel-aware plan without
                // entering parallel mode (including SPI and zero-worker
                // execution). No InitializeDSM callback runs in that case;
                // the leader must scan the complete input exactly once.
                let cursor = scan.open_cursor()?;
                self.state = ExecutionState::SerialComplete;
                return Ok(Some(cursor));
            }
        };
        let Some(work_id) = coordinator.claim()? else {
            return Ok(None);
        };
        let tasks = inventory.group_tasks(work_id)?;
        let cursor = scan.open_task_cursor(Arc::from(tasks.into_boxed_slice()))?;
        Ok(Some(cursor))
    }

    pub(crate) fn shutdown(&mut self) {
        self.cursor = None;
        self.state = ExecutionState::Unattached(ParallelScanCoordinator::default());
    }

    fn finish_attach(
        &mut self,
        coordinator: ParallelScanCoordinator,
        scan: &PreparedScan,
    ) -> Result<(), ScanError> {
        // SAFETY: `coordinator` remains attached inside `SharedExecution` until
        // `shutdown` or `Drop`, where `inventory` drops before `coordinator`.
        let inventory =
            unsafe { TaskInventory::decode_shared(coordinator.payload()?) }?;
        if !scan.projection().matches_projected_fields(
            inventory.schema(),
            inventory.project_field_ids(),
        )? {
            return Err(ScanError::worker_payload(
                "worker relation view does not match the leader scan schema",
            ));
        }
        self.cursor = None;
        self.state = ExecutionState::Shared(Box::new(SharedExecution {
            inventory,
            coordinator,
        }));
        Ok(())
    }
}

impl Drop for PostgresParallelExecution {
    fn drop(&mut self) {
        self.shutdown();
    }
}
