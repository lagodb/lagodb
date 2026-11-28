//! Bound PostgreSQL-datum write buffers and single-array expression builder.
//!
//! Callers validate both their source layout and source OIDs; the buffers bind
//! every column's [`WriteBinding`] and [`ColumnWriter`] once, then append rows
//! through a single bound-writer slice. If a row append returns an error, the
//! buffer may hold partial column progress for that aborted row and must be
//! discarded or reset via [`BatchBuffer::clear`] before any further use.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use lagodb_core::batch::BatchBuffer;
use lagodb_core::datum::{ColumnDatumTarget, PgType};
use lagodb_core::tuple::{SlotDatumIndex, TupleSlotRow};
use pgrx::pg_sys;

use super::binding::{WriteBinding, WriteNodeKind, WriteRepresentation};
use super::writer::ColumnWriter;
use crate::error::{ArrowConversionError, ArrowConversionResult};

const DEFAULT_ROW_CAPACITY: usize = 1024;
const MAX_BUFFERED_ROWS: usize = 65_536;

/// A [`WriteBinding`] bound to one mandatory source slot position.
pub struct SlotWriteColumnBinding {
    index: SlotDatumIndex,
    binding: WriteBinding,
}

impl SlotWriteColumnBinding {
    /// Bind a mandatory source position, checked once against the slot width.
    pub fn bind(
        binding: WriteBinding,
        source_slot: usize,
        slot_width: usize,
    ) -> ArrowConversionResult<Self> {
        let index = SlotDatumIndex::new(source_slot, slot_width).ok_or(
            ArrowConversionError::InvariantViolated(
                "bound write source index is outside the relation slot width",
            ),
        )?;
        Ok(Self { index, binding })
    }
}

struct DatumColumnBatch {
    schema: Arc<Schema>,
    writers: Box<[ColumnWriter]>,
    rows: usize,
    estimated_bytes: usize,
}

impl DatumColumnBatch {
    fn bind(
        schema: Arc<Schema>,
        bindings: &[WriteBinding],
    ) -> ArrowConversionResult<Self> {
        if bindings.len() != schema.fields().len() {
            return Err(ArrowConversionError::InvariantViolated(
                "bound datum column and Arrow schema counts differ",
            ));
        }
        if bindings
            .iter()
            .any(WriteBinding::requires_utf8_server_encoding)
        {
            ColumnDatumTarget::validate_utf8_server_encoding()?;
        }
        let writers = bindings
            .iter()
            .map(|binding| ColumnWriter::from_binding(binding, DEFAULT_ROW_CAPACITY))
            .collect::<ArrowConversionResult<_>>()?;
        Ok(Self {
            schema,
            writers,
            rows: 0,
            estimated_bytes: 0,
        })
    }

    /// # Safety
    /// `values` yields one value per writer; each non-NULL datum is valid for
    /// its bound source OID and remains valid until this call returns.
    unsafe fn append_row(
        &mut self,
        values: impl Iterator<Item = Option<pg_sys::Datum>>,
    ) -> ArrowConversionResult<()> {
        for (writer, value) in self.writers.iter_mut().zip(values) {
            match value {
                Some(datum) => {
                    self.estimated_bytes += unsafe { writer.append(datum) }?;
                }
                None => writer.append_null(),
            }
        }
        self.rows += 1;
        Ok(())
    }
}

impl BatchBuffer for DatumColumnBatch {
    type Batch = RecordBatch;
    type Error = ArrowConversionError;

    fn finish_batch(&mut self) -> ArrowConversionResult<RecordBatch> {
        if self.rows == 0 {
            return Ok(RecordBatch::new_empty(Arc::clone(&self.schema)));
        }
        let rows = self.rows;
        let arrays = self
            .writers
            .iter_mut()
            .map(|writer| {
                assert_eq!(writer.len(), rows);
                writer.finish()
            })
            .collect::<ArrowConversionResult<Vec<_>>>()?;
        self.rows = 0;
        self.estimated_bytes = 0;
        Ok(RecordBatch::try_new(Arc::clone(&self.schema), arrays)?)
    }

    fn clear(&mut self) {
        for writer in &mut self.writers {
            writer.clear();
        }
        self.rows = 0;
        self.estimated_bytes = 0;
    }

    fn len(&self) -> usize {
        self.rows
    }

    fn estimated_size(&self) -> usize {
        self.estimated_bytes
    }

    fn should_flush(&self, max_bytes: usize) -> bool {
        self.estimated_bytes >= max_bytes || self.rows >= MAX_BUFFERED_ROWS
    }
}

/// A relation-bound Arrow batch buffer for tuple-slot mutation writes.
pub struct SlotWriteBuffer {
    batch: DatumColumnBatch,
    sources: Box<[SlotDatumIndex]>,
}

impl SlotWriteBuffer {
    pub fn new(
        schema: Arc<Schema>,
        columns: Box<[SlotWriteColumnBinding]>,
    ) -> ArrowConversionResult<Self> {
        let (sources, bindings): (Vec<_>, Vec<_>) = columns
            .into_vec()
            .into_iter()
            .map(|column| (column.index, column.binding))
            .unzip();
        Ok(Self {
            batch: DatumColumnBatch::bind(schema, &bindings)?,
            sources: sources.into_boxed_slice(),
        })
    }

    /// # Safety
    /// `row` must come from the same relation tuple layout used to create the
    /// column bindings, and remain valid for this call. If an error is
    /// returned, this buffer must be discarded or cleared via
    /// [`BatchBuffer::clear`] before further appends or
    /// [`BatchBuffer::finish_batch`].
    pub unsafe fn append_slot_row(
        &mut self,
        row: TupleSlotRow<'_>,
    ) -> ArrowConversionResult<()> {
        let datums = row.datums();
        let values = self.sources.iter().map(|&index| {
            let (raw, is_null) = unsafe { datums.datum_at_bound(index) };
            (!is_null).then_some(raw)
        });
        unsafe { self.batch.append_row(values) }
    }
}

/// Arrow batch buffer for an already-bound stream of PostgreSQL datums.
pub struct DatumWriteBuffer {
    batch: DatumColumnBatch,
}

impl DatumWriteBuffer {
    pub fn new(
        schema: Arc<Schema>,
        bindings: Box<[WriteBinding]>,
    ) -> ArrowConversionResult<Self> {
        Ok(Self {
            batch: DatumColumnBatch::bind(schema, &bindings)?,
        })
    }

    /// # Safety
    /// `values` must yield one value per bound column matching its source OID.
    /// If an error is returned, this buffer must be discarded or cleared via
    /// [`BatchBuffer::clear`] before further use.
    pub unsafe fn append_row_unchecked(
        &mut self,
        values: impl Iterator<Item = Option<pg_sys::Datum>>,
    ) -> ArrowConversionResult<()> {
        unsafe { self.batch.append_row(values) }
    }
}

macro_rules! delegate_batch_buffer {
    ($($buffer:ty),+) => {$(
        impl BatchBuffer for $buffer {
            type Batch = RecordBatch;
            type Error = ArrowConversionError;

            fn finish_batch(&mut self) -> ArrowConversionResult<RecordBatch> {
                self.batch.finish_batch()
            }

            fn clear(&mut self) {
                self.batch.clear();
            }

            fn len(&self) -> usize {
                self.batch.len()
            }

            fn estimated_size(&self) -> usize {
                self.batch.estimated_size()
            }

            fn should_flush(&self, max_bytes: usize) -> bool {
                self.batch.should_flush(max_bytes)
            }
        }
    )+};
}

delegate_batch_buffer!(SlotWriteBuffer, DatumWriteBuffer);

/// An Arrow output builder bound to a PostgreSQL scalar expression result type.
pub struct PgDatumArrayBuilder {
    writer: ColumnWriter,
}

impl PgDatumArrayBuilder {
    pub fn bind(
        data_type: &DataType,
        type_oid: pg_sys::Oid,
        representation: WriteRepresentation,
        capacity: usize,
    ) -> ArrowConversionResult<Self> {
        let field = Arc::new(Field::new("item", data_type.clone(), true));
        let binding =
            WriteBinding::bind(field, PgType::new(type_oid, -1), representation)?;
        if !matches!(binding.node, WriteNodeKind::Scalar(_)) {
            return Err(ArrowConversionError::unsupported_column(format!(
                "non-scalar expression result type {data_type:?}"
            )));
        }
        if binding.requires_utf8_server_encoding() {
            ColumnDatumTarget::validate_utf8_server_encoding()?;
        }
        Ok(Self {
            writer: ColumnWriter::from_binding(&binding, capacity)?,
        })
    }

    /// # Safety
    /// A present datum must be valid for the PostgreSQL OID supplied to
    /// [`Self::bind`], and any referenced storage must remain live until this
    /// call returns.
    #[inline]
    pub unsafe fn append(
        &mut self,
        value: Option<pg_sys::Datum>,
    ) -> ArrowConversionResult<()> {
        match value {
            Some(datum) => {
                unsafe { self.writer.append(datum) }?;
            }
            None => self.writer.append_null(),
        }
        Ok(())
    }

    pub fn finish(&mut self) -> ArrowConversionResult<ArrayRef> {
        self.writer.finish()
    }
}
