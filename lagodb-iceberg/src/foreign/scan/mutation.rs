//! Relation-local mutation context shared with the matching ModifyTable state.

use std::rc::Rc;

use iceberg_lite::scan::FileScanTask;
use iceberg_lite::table::Table;

use super::super::catalog::RemoteTableKey;
use super::super::options::ForeignTableIdentity;
use crate::error::IcebergResult;
use crate::scan::{PositionedBatches, PreparedScan};
use crate::schema::RelationLayout;
use crate::write::MutationTaskInventory;

#[derive(Debug, Clone)]
pub(crate) struct ForeignMutationScan {
    inner: Rc<ForeignMutationScanInner>,
}

#[derive(Debug)]
struct ForeignMutationScanInner {
    identity: ForeignTableIdentity,
    key: RemoteTableKey,
    table: Table,
    layout: RelationLayout,
    starting_snapshot_id: Option<i64>,
    task_inventory: Rc<MutationTaskInventory>,
}

impl ForeignMutationScan {
    pub(crate) fn new(
        identity: ForeignTableIdentity,
        key: RemoteTableKey,
        table: Table,
        layout: RelationLayout,
        starting_snapshot_id: Option<i64>,
        tasks: Vec<FileScanTask>,
    ) -> Self {
        Self {
            inner: Rc::new(ForeignMutationScanInner {
                identity,
                key,
                table,
                layout,
                starting_snapshot_id,
                task_inventory: Rc::new(MutationTaskInventory::new(tasks)),
            }),
        }
    }

    pub(crate) fn identity(&self) -> &ForeignTableIdentity {
        &self.inner.identity
    }

    pub(crate) fn key(&self) -> &RemoteTableKey {
        &self.inner.key
    }

    pub(crate) fn table(&self) -> &Table {
        &self.inner.table
    }

    pub(crate) fn layout(&self) -> &RelationLayout {
        &self.inner.layout
    }

    pub(crate) fn starting_snapshot_id(&self) -> Option<i64> {
        self.inner.starting_snapshot_id
    }

    pub(crate) fn task_inventory(&self) -> Rc<MutationTaskInventory> {
        Rc::clone(&self.inner.task_inventory)
    }

    pub(crate) fn open_positioned_batches(
        &self,
        prepared: &PreparedScan,
    ) -> IcebergResult<PositionedBatches> {
        prepared.open_positioned_batches(self.inner.task_inventory.shared_tasks())
    }
}
