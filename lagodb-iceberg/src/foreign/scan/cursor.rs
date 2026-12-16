//! Row-location-bearing cursor for writable foreign-table target scans.

use lagodb_core::fdw::{ForeignScanError, ScanSlotWriter};

use crate::scan::{PositionedBatches, PositionedSlotCursor};
use crate::write::{DataFileId, RelationMutationRegistry, SyntheticTid};

pub(super) struct ForeignMutationCursor {
    cursor: PositionedSlotCursor<DataFileId>,
    registry: RelationMutationRegistry,
}

impl ForeignMutationCursor {
    pub(super) fn new(
        batches: PositionedBatches,
        registry: RelationMutationRegistry,
    ) -> Self {
        Self {
            cursor: PositionedSlotCursor::new(batches),
            registry,
        }
    }

    pub(super) fn next_slot(
        &mut self,
        output: &mut ScanSlotWriter<'_>,
    ) -> Result<bool, ForeignScanError> {
        let row = {
            // SAFETY: `columns` is dropped before `write_item_pointer` stores
            // this row's synthetic TID in the same scan slot.
            let mut columns = unsafe { output.datum_columns() };
            // SAFETY: `PositionedBatches` compiled the decoder against the
            // target foreign relation layout and slot width.
            unsafe {
                self.cursor.next_into_slot(&mut columns, |path| {
                    self.registry
                        .register_file(path)
                        .map_err(ForeignScanError::from)
                })
            }?
        };
        let Some(row) = row else {
            return Ok(false);
        };
        let valid = SyntheticTid::encode(row.file_id, row.position)?;
        output.write_item_pointer(&valid);
        Ok(true)
    }

    /// Restart over a reopened row-location scan of the same planned tasks.
    /// Registry path-to-ID mappings survive rollback for the registry's
    /// lifetime, so the last-file cache stays valid.
    pub(super) fn reopen(&mut self, batches: PositionedBatches) {
        self.cursor.reopen(batches);
    }
}
