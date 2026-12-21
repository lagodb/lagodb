//! Immutable shared Iceberg task inventory and native parallel scan coordination.

mod execution;
mod grouping;
mod payload;

use iceberg_lite::expr::BoundPredicate;
use iceberg_lite::scan::FileScanTask;
use iceberg_lite::spec::SchemaRef as IcebergSchemaRef;

use super::ScanError;
pub(crate) use execution::PostgresParallelExecution;
pub(crate) use grouping::{
    GroupedTaskRanges, TaskGrouping, TaskGroupingConfig, TaskGroupingError,
};
use payload::{DecodedTaskInventory, TaskInventoryPayload};

/// Immutable zero-copy task inventory over a DSM-backed payload.
///
/// Claim uniqueness belongs to the execution coordinator (PostgreSQL's atomic
/// DSM counter for native parallel scans, or static stage partitioning for
/// query-offload workers), never to this read-only inventory.
pub(crate) struct TaskInventory {
    inner: DecodedTaskInventory,
}

impl TaskInventory {
    pub(super) fn encode(
        schema: &IcebergSchemaRef,
        project_field_ids: &[i32],
        tasks: &[FileScanTask],
        grouped: GroupedTaskRanges,
    ) -> Result<Box<[u8]>, ScanError> {
        Self::encode_prefixed(&[], schema, project_field_ids, tasks, grouped)
    }

    pub(crate) fn encode_prefixed(
        prefix: &[u8],
        schema: &IcebergSchemaRef,
        project_field_ids: &[i32],
        tasks: &[FileScanTask],
        grouped: GroupedTaskRanges,
    ) -> Result<Box<[u8]>, ScanError> {
        TaskInventoryPayload::encode(
            prefix,
            schema,
            project_field_ids,
            tasks,
            grouped,
        )
    }

    /// # Safety
    ///
    /// `data` must remain mapped and immutable until this inventory is dropped.
    pub(crate) unsafe fn decode_shared(data: &[u8]) -> Result<Self, ScanError> {
        let inner = unsafe { TaskInventoryPayload::decode_shared(data) }?;
        Ok(Self { inner })
    }

    pub(crate) fn schema(&self) -> &IcebergSchemaRef {
        self.inner.schema()
    }

    pub(crate) fn project_field_ids(&self) -> &[i32] {
        self.inner.project_field_ids()
    }

    pub(crate) const fn case_sensitive(&self) -> bool {
        self.inner.case_sensitive()
    }

    /// The leader's bound scan predicate, shared by every task.
    pub(crate) fn predicate(&self) -> Option<&BoundPredicate> {
        self.inner.predicate()
    }

    /// The group's tasks, without a predicate: each reader applies its own,
    /// the scan's current one or [`Self::predicate`], to every task.
    pub(crate) fn group_tasks(
        &self,
        work_id: u32,
    ) -> Result<Vec<FileScanTask>, ScanError> {
        self.inner.group_tasks(work_id)
    }
}
