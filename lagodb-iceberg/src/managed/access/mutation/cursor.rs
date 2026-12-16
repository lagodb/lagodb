//! Slot-first cursor for managed-table mutation scans.

use lagodb_core::prelude::*;
use pgrx::pg_sys;

use crate::managed::access::mutation::{IcebergFileSource, IcebergModifyQueryState};
use crate::scan::{PositionedBatches, PositionedSlotCursor};
use crate::write::DataFileId;

/// Row-location-bearing cursor for a managed-table modification scan.
pub(super) struct ManagedMutationCursor {
    cursor: PositionedSlotCursor<DataFileId>,
    binding: ModifyScanBinding<IcebergModifyQueryState>,
    table_oid: pg_sys::Oid,
}

impl ManagedMutationCursor {
    pub(super) fn new(
        batches: PositionedBatches,
        binding: ModifyScanBinding<IcebergModifyQueryState>,
        table_oid: pg_sys::Oid,
    ) -> Self {
        Self {
            cursor: PositionedSlotCursor::new(batches),
            binding,
            table_oid,
        }
    }

    /// Emit one modification row and encode its synthetic TID into the
    /// PostgreSQL `ctid` carried by the plan.
    #[inline]
    pub(super) fn next_into_slot(
        &mut self,
        out: &mut SlotDatumWriter<'_>,
    ) -> AmResult<bool> {
        // SAFETY: ReadSchemaBinding compiled the decoder from the relation
        // layout used by this cursor and validated every destination against
        // the same slot width.
        let Some(row) = (unsafe {
            self.cursor.next_into_slot(out, |path| {
                // RelationMutationRegistry remains the sole file-path interner
                // and ID authority. Its transaction/relation-scoped mapping
                // guarantees that every registration of the same path returns
                // the same file ID.
                let source = IcebergFileSource::new(path);
                self.binding.register_identity_source(&source)
            })
        })?
        else {
            return Ok(false);
        };
        let tid =
            IcebergModifyQueryState::encode_row_identity(row.file_id, &row.position)?;
        out.set_tid(&tid);
        out.set_table_oid(self.table_oid);
        Ok(true)
    }
}
