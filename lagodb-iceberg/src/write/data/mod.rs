//! PostgreSQL tuple-slot to rolling Parquet data-file pipeline.
//!
//! Transaction-local visibility does not require committing an Iceberg snapshot
//! or exposing rows to other transactions: completed files can already be read
//! through our transaction delta. What is absent during an ongoing statement is
//! a readable representation of rows still held by the unfinished writer.
//!
//! Visibility policy: managed-table and foreign-table adapters finalize files
//! through [`DataFileSink::finish`] and then stage them in their transaction
//! delta. Flushing the column buffer into the writer does not publish rows to
//! table scans.
//!
//! While an active modify or COPY session has accepted at least one row
//! mutation that has not yet been staged into the transaction delta, any nested
//! MVCC read of the same table generation whose snapshot `curcid` is strictly
//! greater than the writer's command ID is rejected at the read-view admission
//! boundary with `ERRCODE_FEATURE_NOT_SUPPORTED`. This covers target-table
//! queries from `BEFORE ROW` triggers, volatile defaults / `COPY WHERE`,
//! `AFTER ROW` `WHEN` clauses, and foreign-table `AFTER` trigger bodies (which
//! PostgreSQL runs before `EndForeignModify` / `EndForeignInsert`), preventing
//! nested queries or `WHEN` predicates from silently observing incomplete table
//! contents.
//!
//! Triggers and expressions that inspect only `NEW`/`OLD` or query other tables
//! are unaffected. Managed-table `ModifyTable` and `COPY` publish their staged
//! write before queued `AFTER` trigger bodies execute, so managed `AFTER`
//! trigger bodies can read the newly written rows normally.

mod writer;

use std::sync::Arc;

use iceberg_lite::io::FileIO;
use iceberg_lite::spec::{DataFile, Schema as IcebergSchema, TableMetadata};
use lagodb_arrow::SlotWriteBuffer;
use lagodb_core::batch::BatchBuffer;
use lagodb_core::prelude::TupleSlotRow;
use parquet::file::properties::WriterProperties;

use self::writer::TableDataWriter;
use crate::error::{IcebergError, IcebergResult};
use crate::schema::{IcebergTableKind, RelationLayout, WriteSchemaBinding};

/// Buffers PostgreSQL tuple slots into Arrow columns and turns them into
/// Iceberg [`DataFile`]s through a rolling Parquet writer.
///
/// A Rust-heap session field (never in a PG memory context), so per-tuple
/// context resets cannot clobber it. Exits via [`Self::finish`] (success) or
/// [`Self::abort`] (failure).
pub(crate) struct DataFileSink {
    /// Runtime encoders and source positions consumed from the schema binding.
    columns: SlotWriteBuffer,
    /// Row-buffer memory threshold for this modify state.
    flush_threshold_bytes: usize,
    /// Active table writer. Partitioned tables fan out to one rolling Parquet
    /// writer per touched partition; unpartitioned tables retain one writer.
    /// `None` only after [`Self::close_writer`] or [`Self::abort`] consumes it.
    writer: Option<TableDataWriter>,
}

impl DataFileSink {
    /// Resolve the write-side schema binding / buffer and build the table writer.
    /// Fails fast on unsupported columns, partition transforms, table write
    /// properties, or a column/field desync before any row is accepted.
    pub(crate) fn new(
        kind: IcebergTableKind,
        file_io: &FileIO,
        iceberg_schema: &Arc<IcebergSchema>,
        relation_layout: &RelationLayout,
        table_metadata: &TableMetadata,
        writer_properties: &WriterProperties,
        flush_threshold_bytes: usize,
    ) -> IcebergResult<Self> {
        let (arrow_schema, column_bindings) =
            WriteSchemaBinding::bind(kind, iceberg_schema, relation_layout)?
                .into_parts();
        let columns = SlotWriteBuffer::new(arrow_schema, column_bindings)?;
        let writer = TableDataWriter::new(
            file_io,
            iceberg_schema,
            table_metadata,
            writer_properties,
        )?;
        Ok(Self {
            columns,
            flush_threshold_bytes,
            writer: Some(writer),
        })
    }

    /// Append one tuple-slot row into the buffer, then flush if the memory
    /// threshold is reached. The borrowed slot view is consumed within this call.
    ///
    /// # Safety
    ///
    /// `row` must be a tuple slot from the same relation layout used to
    /// construct this sink. The mutation framework supplies that relation-local
    /// invariant at its callback boundary.
    #[inline]
    pub(super) unsafe fn append(
        &mut self,
        row: TupleSlotRow<'_>,
    ) -> IcebergResult<()> {
        // SAFETY: the caller's relation-local callback supplies the layout
        // captured by `WriteSchemaBinding::bind` during sink construction.
        unsafe { self.columns.append_slot_row(row)? };
        self.flush_if_needed()
    }

    /// Flush remaining rows and close the writer, returning every produced
    /// data file. If flushing fails, the writer is aborted and dropped
    /// immediately without completing an Arrow/Parquet footer or running
    /// object-store finalization, preserving the original flush error.
    pub(super) fn finish(mut self) -> IcebergResult<Vec<DataFile>> {
        if let Err(error) = self.flush_buffer() {
            self.abort();
            return Err(error);
        }
        self.close_writer()
    }

    /// Best-effort cleanup of in-memory state for the failure path. Persistent
    /// artifacts are unwound by the adapter's transaction resource cleanup.
    pub(super) fn abort(&mut self) {
        self.columns.clear();
        self.writer.take();
    }

    #[inline]
    fn flush_if_needed(&mut self) -> IcebergResult<()> {
        if self.columns.should_flush(self.flush_threshold_bytes) {
            self.flush_buffer()?;
        }
        Ok(())
    }

    /// Finish the buffered columns into a RecordBatch and write it to the writer.
    fn flush_buffer(&mut self) -> IcebergResult<()> {
        if self.columns.is_empty() {
            return Ok(());
        }

        // `finish_batch` resets the buffer, so it is cleared even if the write fails.
        let record_batch = self.columns.finish_batch()?;

        // `None` here means a tuple callback fired after abort — a framework
        // bug worth surfacing.
        match self.writer.as_mut() {
            Some(writer) => writer.write(record_batch)?,
            None => {
                return Err(IcebergError::InvariantViolated(
                    "tuple callback after writer close",
                ));
            }
        }

        Ok(())
    }

    fn close_writer(&mut self) -> IcebergResult<Vec<DataFile>> {
        match self.writer.take() {
            Some(writer) => Ok(writer.close()?),
            None => Ok(Vec::new()),
        }
    }
}
