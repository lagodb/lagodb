//! Managed-table mutation read ownership.

use std::rc::Rc;

use iceberg_lite::expr::Predicate;
use lagodb_core::table_am::{AmResult, ModifyScanBinding};
use lagodb_core::tuple::SlotDatumWriter;
use pgrx::pg_sys;

use super::cursor::ManagedMutationCursor;
use super::{IcebergModifyQueryState, IcebergModifyScanContext};
use crate::managed_table::ManagedResult;
use crate::scan::{PreparedScan, ReaderPredicate};
use crate::write::MutationTaskInventory;

/// Prepared read and task inventory for one managed-table mutation scan.
///
/// Query reads never carry this state. The inventory remains owned by the
/// mutation lifecycle because final row-delete processing needs the same task
/// metadata after the scan cursor has been opened.
pub(in crate::managed_table) struct PreparedManagedMutationScan {
    prepared: PreparedScan,
    task_inventory: Rc<MutationTaskInventory>,
    conflict_filter: Predicate,
}

impl PreparedManagedMutationScan {
    pub(in crate::managed_table) fn prepare(
        prepared: PreparedScan,
        conflict_filter: Predicate,
    ) -> ManagedResult<Self> {
        let task_inventory = Rc::new(MutationTaskInventory::new(
            prepared.plan_positioned_tasks()?,
        ));
        Ok(Self {
            prepared,
            task_inventory,
            conflict_filter,
        })
    }

    pub(in crate::managed_table) fn context(&self) -> IcebergModifyScanContext {
        IcebergModifyScanContext::new(
            self.prepared.starting_snapshot_id(),
            self.conflict_filter.clone(),
            Rc::clone(&self.task_inventory),
        )
    }

    pub(in crate::managed_table) fn rebind_reader_filter(
        &mut self,
        predicate: ReaderPredicate,
    ) {
        self.prepared.rebind_reader_filter(predicate);
    }

    fn open_cursor(
        &self,
        binding: ModifyScanBinding<IcebergModifyQueryState>,
        table_oid: pg_sys::Oid,
    ) -> ManagedResult<ManagedMutationCursor> {
        let batches = self
            .prepared
            .open_positioned_batches(self.task_inventory.shared_tasks())?;
        Ok(ManagedMutationCursor::new(batches, binding, table_oid))
    }
}

/// One bound traversal shared by AM SeqScan and provider CustomScan adapters.
/// The cursor closes before the prepared read and its immutable task inventory.
pub(in crate::managed_table) struct ManagedMutationScan {
    cursor: ManagedMutationCursor,
    resources: Box<ManagedMutationResources>,
}

/// Cold resources retained to reopen a managed mutation cursor on rescan.
struct ManagedMutationResources {
    prepared: PreparedManagedMutationScan,
    binding: ModifyScanBinding<IcebergModifyQueryState>,
    relation_oid: pg_sys::Oid,
}

impl ManagedMutationScan {
    /// Open the cursor with the reader predicate already installed by its
    /// adapter, preserving the prepared task inventory and conflict scope.
    pub(in crate::managed_table) fn new(
        prepared: PreparedManagedMutationScan,
        binding: ModifyScanBinding<IcebergModifyQueryState>,
        relation_oid: pg_sys::Oid,
    ) -> ManagedResult<Self> {
        let cursor = prepared.open_cursor(binding.clone(), relation_oid)?;
        Ok(Self {
            cursor,
            resources: Box::new(ManagedMutationResources {
                prepared,
                binding,
                relation_oid,
            }),
        })
    }

    pub(in crate::managed_table) fn rescan(
        &mut self,
        replacement: Option<ReaderPredicate>,
    ) -> ManagedResult<()> {
        if let Some(predicate) = replacement {
            self.resources.prepared.rebind_reader_filter(predicate);
        }
        self.cursor = self.resources.prepared.open_cursor(
            self.resources.binding.clone(),
            self.resources.relation_oid,
        )?;
        Ok(())
    }

    #[inline]
    pub(in crate::managed_table) fn next_into_slot(
        &mut self,
        out: &mut SlotDatumWriter<'_>,
    ) -> AmResult<bool> {
        self.cursor.next_into_slot(out)
    }
}
