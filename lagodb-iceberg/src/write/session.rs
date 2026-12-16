//! Provider-neutral row/delete sinks and lifecycle session for one modify state.

use std::collections::BTreeSet;
use std::mem;

use iceberg_lite::expr::Predicate;
use iceberg_lite::spec::DataFile;
use iceberg_lite::transaction::{
    IsolationLevel, RowDeltaValidation, RowLevelCommand,
};
use lagodb_core::tuple::TupleSlotRow;
use pgrx::pg_sys;

use super::data::DataFileSink;
use super::delete::{DeleteSink, WrittenDeleteFile};
use super::transaction::{ActiveWriteGuard, StagedWrite};
use super::tuple::{MutationClaim, SyntheticTid};
use crate::error::{IcebergError, IcebergResult};

/// Materialized data and delete files produced by finalizing a [`MutationSession`].
pub(crate) struct MutationOutput {
    data_files: Vec<DataFile>,
    delete_files: Vec<WrittenDeleteFile>,
}

impl MutationOutput {
    pub(crate) fn has_delta(&self) -> bool {
        !self.data_files.is_empty() || !self.delete_files.is_empty()
    }

    pub(crate) fn referenced_data_files(&self) -> BTreeSet<String> {
        self.delete_files
            .iter()
            .flat_map(|output| output.referenced_data_files.iter().cloned())
            .collect()
    }

    pub(crate) fn into_staged_write(
        self,
        write_command_id: pg_sys::CommandId,
        validation: Option<RowDeltaValidation>,
    ) -> IcebergResult<StagedWrite> {
        StagedWrite::new(
            write_command_id,
            self.data_files,
            self.delete_files,
            validation,
        )
    }
}

/// Captured Iceberg row-delta conflict-validation parameters finalized into
/// [`RowDeltaValidation`] only when the mutation produced at least one file.
#[derive(Debug, PartialEq)]
pub(crate) struct RowDeltaValidationPlan {
    command: RowLevelCommand,
    starting_snapshot_id: Option<i64>,
    isolation_level: IsolationLevel,
    conflict_filter: Predicate,
}

impl RowDeltaValidationPlan {
    pub(crate) fn new(
        command: RowLevelCommand,
        starting_snapshot_id: Option<i64>,
        isolation_level: IsolationLevel,
        conflict_filter: Predicate,
    ) -> Self {
        Self {
            command,
            starting_snapshot_id,
            isolation_level,
            conflict_filter,
        }
    }

    pub(crate) fn build_validation(
        self,
        output: &MutationOutput,
    ) -> Option<RowDeltaValidation> {
        output.has_delta().then(|| {
            RowDeltaValidation::new(
                self.command,
                self.conflict_filter,
                self.isolation_level,
            )
            .with_starting_snapshot_id(self.starting_snapshot_id)
            .with_referenced_data_files(output.referenced_data_files())
        })
    }
}

enum SessionSinks {
    Rows(DataFileSink),
    RowsAndDeletes {
        rows: DataFileSink,
        deletes: DeleteSink,
    },
    Deletes(DeleteSink),
    Closed,
}

/// Validated active sink configuration used to initialize a [`MutationSession`].
pub(crate) struct MutationSinks(SessionSinks);

impl MutationSinks {
    pub(crate) fn new(
        rows: Option<DataFileSink>,
        deletes: Option<DeleteSink>,
    ) -> IcebergResult<Self> {
        let sinks = match (rows, deletes) {
            (Some(rows), None) => SessionSinks::Rows(rows),
            (Some(rows), Some(deletes)) => {
                SessionSinks::RowsAndDeletes { rows, deletes }
            }
            (None, Some(deletes)) => SessionSinks::Deletes(deletes),
            (None, None) => {
                return Err(IcebergError::InvariantViolated(
                    "mutation session has no row or delete sink",
                ));
            }
        };
        Ok(Self(sinks))
    }
}

/// Relation-local mutation execution state shared by managed and foreign adapters.
///
/// Owns both the active sinks and the unpublished-write guard directly so row
/// callbacks execute without per-row `Option` lifecycle checks, while finalization
/// and abort consume the active sinks atomically once.
pub(crate) struct MutationSession {
    sinks: SessionSinks,
    active_write: ActiveWriteGuard,
}

impl MutationSession {
    pub(crate) fn new(sinks: MutationSinks, active_write: ActiveWriteGuard) -> Self {
        Self {
            sinks: sinks.0,
            active_write,
        }
    }

    /// Append one inserted tuple-slot row and mark this session dirty.
    ///
    /// # Safety
    ///
    /// `row` must originate from a tuple slot matching the [`crate::schema::RelationLayout`]
    /// used to construct this session's [`DataFileSink`].
    #[inline]
    pub(crate) unsafe fn insert(
        &mut self,
        row: TupleSlotRow<'_>,
    ) -> IcebergResult<()> {
        let rows = self.rows_mut(
            "insert callback reached a finalized or delete-only mutation session",
        )?;
        // SAFETY: upheld by the caller at the relation-local callback boundary.
        unsafe { rows.append(row)? };
        self.active_write.mark_dirty()
    }

    /// Append a non-empty batch of inserted tuple-slot rows, resolving the row
    /// sink once before entering the per-row loop and marking the session dirty
    /// once for the batch.
    ///
    /// # Safety
    ///
    /// Every row yielded by `batch` must originate from a tuple slot matching
    /// the [`crate::schema::RelationLayout`] used to construct this session's
    /// [`DataFileSink`].
    pub(crate) unsafe fn insert_batch<'a>(
        &mut self,
        batch: impl IntoIterator<Item = TupleSlotRow<'a>>,
    ) -> IcebergResult<()> {
        let rows = self.rows_mut(
            "batch insert reached a finalized or delete-only mutation session",
        )?;
        for row in batch {
            // SAFETY: upheld by the caller for every slot in the batch.
            unsafe { rows.append(row)? };
        }
        self.active_write.mark_dirty()
    }

    /// Claim `tid` for deletion and, on first touch, append its replacement
    /// `row` to the data-file sink and mark this session dirty.
    ///
    /// # Safety
    ///
    /// `row` must originate from a tuple slot matching the [`crate::schema::RelationLayout`]
    /// used to construct this session's [`DataFileSink`].
    #[inline]
    pub(crate) unsafe fn update(
        &mut self,
        tid: SyntheticTid,
        row: TupleSlotRow<'_>,
    ) -> IcebergResult<MutationClaim> {
        let SessionSinks::RowsAndDeletes { rows, deletes } = &mut self.sinks else {
            return Err(IcebergError::InvariantViolated(
                "update callback reached a finalized or single-sink mutation session",
            ));
        };
        let claim = deletes.claim(tid.file_id(), tid.row_position())?;
        if matches!(claim, MutationClaim::FirstTouch) {
            // SAFETY: upheld by the caller at the relation-local callback boundary.
            unsafe { rows.append(row)? };
            self.active_write.mark_dirty()?;
        }
        Ok(claim)
    }

    /// Claim `tid` for deletion and, on first touch, mark this session dirty.
    #[inline]
    pub(crate) fn delete(
        &mut self,
        tid: SyntheticTid,
    ) -> IcebergResult<MutationClaim> {
        let deletes = match &mut self.sinks {
            SessionSinks::Deletes(deletes)
            | SessionSinks::RowsAndDeletes { deletes, .. } => deletes,
            SessionSinks::Rows(_) | SessionSinks::Closed => {
                return Err(IcebergError::InvariantViolated(
                    "delete callback reached a finalized or insert-only mutation session",
                ));
            }
        };
        let claim = deletes.claim(tid.file_id(), tid.row_position())?;
        if matches!(claim, MutationClaim::FirstTouch) {
            self.active_write.mark_dirty()?;
        }
        Ok(claim)
    }

    /// Finalize all buffered data and delete files atomically once.
    ///
    /// The unpublished-write guard remains registered until the caller stages
    /// the resulting [`super::StagedWrite`] and calls [`Self::complete`]; on
    /// any intervening error, [`Self::abort`] or `Drop` releases it.
    pub(crate) fn finish(&mut self) -> IcebergResult<MutationOutput> {
        match mem::replace(&mut self.sinks, SessionSinks::Closed) {
            SessionSinks::Rows(rows) => Ok(MutationOutput {
                data_files: rows.finish()?,
                delete_files: Vec::new(),
            }),
            SessionSinks::Deletes(deletes) => Ok(MutationOutput {
                data_files: Vec::new(),
                delete_files: deletes.finish()?,
            }),
            SessionSinks::RowsAndDeletes { rows, deletes } => {
                let data_files = rows.finish()?;
                let delete_files = deletes.finish()?;
                Ok(MutationOutput {
                    data_files,
                    delete_files,
                })
            }
            SessionSinks::Closed => Err(IcebergError::InvariantViolated(
                "mutation session was already finalized",
            )),
        }
    }

    /// Release the unpublished-write guard after the finalized write has been
    /// staged into the transaction action log.
    pub(crate) fn complete(&mut self) {
        self.active_write.release();
    }

    /// Best-effort in-memory cleanup for abort/drop paths; idempotent after
    /// [`Self::finish`] or an earlier [`Self::abort`].
    pub(crate) fn abort(&mut self) {
        match mem::replace(&mut self.sinks, SessionSinks::Closed) {
            SessionSinks::Rows(mut rows) => rows.abort(),
            SessionSinks::Deletes(mut deletes) => deletes.clear(),
            SessionSinks::RowsAndDeletes {
                mut rows,
                mut deletes,
            } => {
                rows.abort();
                deletes.clear();
            }
            SessionSinks::Closed => {}
        }
        self.active_write.release();
    }

    #[inline]
    fn rows_mut(
        &mut self,
        missing_sink_msg: &'static str,
    ) -> IcebergResult<&mut DataFileSink> {
        match &mut self.sinks {
            SessionSinks::Rows(rows) | SessionSinks::RowsAndDeletes { rows, .. } => {
                Ok(rows)
            }
            SessionSinks::Deletes(_) | SessionSinks::Closed => {
                Err(IcebergError::InvariantViolated(missing_sink_msg))
            }
        }
    }
}
