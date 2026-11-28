//! Scan-owned column decoders, batch-bound column handles, and single-array
//! expression readers.

use std::rc::Rc;
use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use arrow_schema::Field;
use lagodb_core::datum::{ColumnDatumTarget, PgType};
use lagodb_core::tuple::SlotDatumWriter;
use pgrx::pg_sys;

use super::binding::{ReadBinding, ReadNodeKind, ReadRepresentation};
use super::reader::{ArrayReader, ColumnRead};
use crate::error::{ArrowConversionError, ArrowConversionResult};

/// One mapped column binding: which Arrow batch column to read, its compiled
/// [`ColumnRead`] conversion state, and the destination slot index.
pub struct ReadColumnBinding {
    read: ColumnRead,
    src_col: usize,
    dest: usize,
    target_oid: pg_sys::Oid,
    requires_datum_context: bool,
}

impl ReadColumnBinding {
    /// Bind a [`ReadBinding`] to its source batch column and output slot index.
    ///
    /// # Safety
    /// - `dest` must have the binding's declared PostgreSQL type and remain
    ///   valid for every slot supplied to the enclosing [`ArrowColumnDecoder`].
    /// - Bindings using [`ReadRepresentation::Int32AsInt2`],
    ///   [`ReadRepresentation::Int64AsOid`], or
    ///   [`ReadRepresentation::IntervalStructI64`] (including inside containers)
    ///   require the producer to preserve the target PostgreSQL value domains.
    /// - Bindings using [`ReadRepresentation::PrevalidatedJsonText`] require
    ///   already-validated, NUL-free JSON text;
    ///   [`ReadRepresentation::PgTextInput`] requires NUL-free text matching
    ///   PostgreSQL's type output contract.
    pub unsafe fn bind(
        binding: ReadBinding,
        src_col: usize,
        dest: usize,
    ) -> ArrowConversionResult<Self> {
        if binding.requires_utf8_server_encoding() {
            ColumnDatumTarget::validate_utf8_server_encoding()?;
        }
        let target_oid = binding.pg_type_oid();
        let requires_datum_context = binding.requires_datum_context();
        let read = ColumnRead::from_binding(&binding)?;
        Ok(Self {
            read,
            src_col,
            dest,
            target_oid,
            requires_datum_context,
        })
    }

    pub fn target_oid(&self) -> pg_sys::Oid {
        self.target_oid
    }

    pub fn requires_datum_context(&self) -> bool {
        self.requires_datum_context
    }
}

/// Decodes Arrow column values into PostgreSQL slot datums.
#[derive(Clone)]
pub struct ArrowColumnDecoder {
    columns: Rc<[ReadColumnBinding]>,
}

impl ArrowColumnDecoder {
    pub fn new(columns: Vec<ReadColumnBinding>) -> Self {
        Self {
            columns: Rc::from(columns.into_boxed_slice()),
        }
    }

    /// # Safety
    /// Every mapped source column must exist in `batch` and satisfy its bound
    /// [`ReadBinding`], including nested field order, decimal precision/scale,
    /// fixed binary width, and required interval components.
    pub unsafe fn bind_batch_unchecked(&self, batch: RecordBatch) -> BoundBatch {
        let columns = self
            .columns
            .iter()
            .map(|col| {
                let array = batch.column(col.src_col).as_ref();
                BoundColumn {
                    reader: unsafe { col.read.bind_array_unchecked(array) },
                    dest: col.dest,
                }
            })
            .collect();
        BoundBatch {
            columns,
            num_rows: batch.num_rows(),
        }
    }

    /// # Safety
    /// `bound` must come from this decoder, `out` must match the validated slot
    /// layout, `row_idx < bound.num_rows()`, and the destination PostgreSQL row
    /// memory context must be active when `requires_datum_context()` holds.
    #[inline]
    pub unsafe fn write_row_unchecked(
        &self,
        bound: &BoundBatch,
        row_idx: usize,
        out: &mut SlotDatumWriter<'_>,
    ) -> ArrowConversionResult<()> {
        unsafe { bound.write_row_unchecked(row_idx, out) }
    }
}

/// Concrete Arrow column readers bound once for a single `RecordBatch`.
pub struct BoundBatch {
    columns: Box<[BoundColumn]>,
    num_rows: usize,
}

/// One batch column and its provider-bound destination slot index.
pub struct BoundColumn {
    reader: ArrayReader,
    dest: usize,
}

impl BoundBatch {
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    pub fn columns(&self) -> &[BoundColumn] {
        &self.columns
    }

    /// # Safety
    /// `row` must be within this batch, `out` must match the bound slot layout,
    /// and the active PostgreSQL memory context must own any pass-by-reference
    /// datums.
    pub unsafe fn write_row_unchecked(
        &self,
        row: usize,
        out: &mut SlotDatumWriter<'_>,
    ) -> ArrowConversionResult<()> {
        for column in &self.columns {
            let value = unsafe { column.read_datum_unchecked(row) }?;
            unsafe { out.set_datum_unchecked(column.dest, value) };
        }
        Ok(())
    }
}

impl BoundColumn {
    pub fn destination(&self) -> usize {
        self.dest
    }

    /// # Safety
    /// `row` must be within this column's batch and PostgreSQL must be active
    /// with the destination row memory context selected.
    pub unsafe fn read_datum_unchecked(
        &self,
        row: usize,
    ) -> ArrowConversionResult<Option<pg_sys::Datum>> {
        unsafe { self.reader.read_datum_unchecked(row) }
    }
}

/// One Arrow input array bound to a PostgreSQL scalar expression argument type.
pub struct PgDatumArrayReader {
    reader: ArrayReader,
}

impl PgDatumArrayReader {
    pub fn bind(
        array: &dyn Array,
        type_oid: pg_sys::Oid,
        representation: ReadRepresentation,
    ) -> ArrowConversionResult<Self> {
        let field = Arc::new(Field::new("item", array.data_type().clone(), true));
        let binding =
            ReadBinding::bind(field, PgType::new(type_oid, -1), representation)?;
        if !matches!(binding.node, ReadNodeKind::Scalar(_)) {
            return Err(ArrowConversionError::unsupported_column(format!(
                "non-scalar expression argument type {:?}",
                array.data_type()
            )));
        }
        if binding.requires_utf8_server_encoding() {
            ColumnDatumTarget::validate_utf8_server_encoding()?;
        }
        let read = ColumnRead::from_binding(&binding)?;
        let reader = unsafe { read.bind_array_unchecked(array) };
        Ok(Self { reader })
    }

    /// # Safety
    /// `row` must be within the array supplied to [`Self::bind`], PostgreSQL
    /// must be active with the destination memory context selected, and values
    /// decoded under producer-trusted representations (such as
    /// [`ReadRepresentation::Int32AsInt2`]) must satisfy their domain contract.
    #[inline]
    pub unsafe fn datum_unchecked(
        &self,
        row: usize,
    ) -> ArrowConversionResult<Option<pg_sys::Datum>> {
        unsafe { self.reader.read_datum_unchecked(row) }
    }
}
