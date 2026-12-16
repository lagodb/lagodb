//! Row-location target scan and cursor for a foreign UPDATE or DELETE.

use lagodb_core::fdw::{ForeignScanError, ScanSlotWriter};

use super::super::ForeignTargetScanContext;
use crate::scan::{
    PositionedBatches, PositionedSlotCursor, PreparedScan, ReaderPredicate,
};
use crate::write::{DataFileId, RelationMutationRegistry, SyntheticTid};

/// Begun target scan whose tasks are planned. BeginForeignModify reads its
/// context before Start opens the cursor with the first dynamic predicates.
pub(super) struct PreparedMutationScan {
    prepared: PreparedScan,
    registry: RelationMutationRegistry,
    context: ForeignTargetScanContext,
}

impl PreparedMutationScan {
    pub(super) fn new(
        prepared: PreparedScan,
        registry: RelationMutationRegistry,
        context: ForeignTargetScanContext,
    ) -> Self {
        Self {
            prepared,
            registry,
            context,
        }
    }

    pub(super) fn context(&self) -> ForeignTargetScanContext {
        self.context.clone()
    }

    pub(super) fn start(
        self,
        predicate: ReaderPredicate,
    ) -> Result<MutationTargetScan, ForeignScanError> {
        let Self {
            mut prepared,
            registry,
            context,
        } = self;
        prepared.rebind_reader_filter(predicate);
        let cursor = ForeignMutationCursor::new(
            context.open_positioned_batches(&prepared)?,
            registry,
        );
        Ok(MutationTargetScan {
            cursor,
            prepared,
            context,
        })
    }
}

/// Started target scan producing rows with their synthetic TIDs.
pub(super) struct MutationTargetScan {
    cursor: ForeignMutationCursor,
    prepared: PreparedScan,
    context: ForeignTargetScanContext,
}

impl MutationTargetScan {
    pub(super) fn next_slot(
        &mut self,
        output: &mut ScanSlotWriter<'_>,
    ) -> Result<bool, ForeignScanError> {
        self.cursor.next_slot(output)
    }

    /// Reread the same planned tasks under the current reader predicate.
    pub(super) fn rescan(
        &mut self,
        replacement: Option<ReaderPredicate>,
    ) -> Result<(), ForeignScanError> {
        if let Some(predicate) = replacement {
            self.prepared.rebind_reader_filter(predicate);
        }
        self.cursor
            .reopen(self.context.open_positioned_batches(&self.prepared)?);
        Ok(())
    }
}

/// Row-location-bearing cursor for writable foreign-table target scans.
struct ForeignMutationCursor {
    cursor: PositionedSlotCursor<DataFileId>,
    registry: RelationMutationRegistry,
}

impl ForeignMutationCursor {
    fn new(batches: PositionedBatches, registry: RelationMutationRegistry) -> Self {
        Self {
            cursor: PositionedSlotCursor::new(batches),
            registry,
        }
    }

    fn next_slot(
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
    fn reopen(&mut self, batches: PositionedBatches) {
        self.cursor.reopen(batches);
    }
}
