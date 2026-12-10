//! Row-location target scan of a foreign UPDATE or DELETE.

use lagodb_core::fdw::{ForeignScanError, ScanSlotWriter};

use super::super::ForeignMutationScan;
use super::super::cursor::ForeignMutationCursor;
use crate::scan::{PreparedScan, ReaderPredicate};
use crate::write::RelationMutationRegistry;

/// Begun target scan whose tasks are planned. BeginForeignModify reads its
/// context before Start opens the cursor with the first dynamic predicates.
pub(super) struct PreparedMutationScan {
    prepared: PreparedScan,
    registry: RelationMutationRegistry,
    context: ForeignMutationScan,
}

impl PreparedMutationScan {
    pub(super) fn new(
        prepared: PreparedScan,
        registry: RelationMutationRegistry,
        context: ForeignMutationScan,
    ) -> Self {
        Self {
            prepared,
            registry,
            context,
        }
    }

    pub(super) fn context(&self) -> ForeignMutationScan {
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
    context: ForeignMutationScan,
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
