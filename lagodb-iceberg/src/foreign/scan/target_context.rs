//! Relation-local mutation context shared with the matching ModifyTable state.

use std::rc::Rc;

use iceberg_lite::scan::FileScanTask;
use iceberg_lite::table::Table;

use crate::error::IcebergResult;
use crate::foreign::catalog::RemoteTableKey;
use crate::foreign::options::ForeignTableIdentity;
use crate::scan::{PositionedBatches, PreparedScan};
use crate::schema::RelationLayout;
use crate::write::MutationTaskInventory;

#[derive(Debug, Clone)]
pub(crate) struct ForeignTargetScanContext {
    inner: Rc<ForeignTargetScanContextInner>,
}

#[derive(Debug)]
struct ForeignTargetScanContextInner {
    identity: ForeignTableIdentity,
    key: RemoteTableKey,
    table: Table,
    layout: RelationLayout,
    starting_snapshot_id: Option<i64>,
    task_inventory: Rc<MutationTaskInventory>,
}

impl ForeignTargetScanContext {
    pub(super) fn new(
        identity: ForeignTableIdentity,
        key: RemoteTableKey,
        table: Table,
        layout: RelationLayout,
        starting_snapshot_id: Option<i64>,
        tasks: Vec<FileScanTask>,
    ) -> Self {
        Self {
            inner: Rc::new(ForeignTargetScanContextInner {
                identity,
                key,
                table,
                layout,
                starting_snapshot_id,
                task_inventory: Rc::new(MutationTaskInventory::new(tasks)),
            }),
        }
    }

    pub(in crate::foreign) fn identity(&self) -> &ForeignTableIdentity {
        &self.inner.identity
    }

    pub(in crate::foreign) fn key(&self) -> &RemoteTableKey {
        &self.inner.key
    }

    pub(in crate::foreign) fn table(&self) -> &Table {
        &self.inner.table
    }

    pub(in crate::foreign) fn layout(&self) -> &RelationLayout {
        &self.inner.layout
    }

    pub(in crate::foreign) fn starting_snapshot_id(&self) -> Option<i64> {
        self.inner.starting_snapshot_id
    }

    pub(in crate::foreign) fn task_inventory(&self) -> Rc<MutationTaskInventory> {
        Rc::clone(&self.inner.task_inventory)
    }

    pub(super) fn open_positioned_batches(
        &self,
        prepared: &PreparedScan,
    ) -> IcebergResult<PositionedBatches> {
        prepared.open_positioned_batches(self.inner.task_inventory.shared_tasks())
    }
}
