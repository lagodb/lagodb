//! Arrow output binding for PostgreSQL query slots.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, FieldRef, SchemaRef, TimeUnit};
use lagodb_arrow::{
    ArrowColumnDecoder, ArrowConversionResult, BoundBatch, JsonbReadBinding,
    ReadBinding, ReadColumnBinding, ReadRepresentation,
};
use lagodb_core::datum::PgType;
use lagodb_core::tuple::SlotDatumWriter;
use pgrx::{PgMemoryContexts, pg_sys};

use crate::plan::QueryTupleLayout;

use super::super::error::QueryExecutionError;

/// Arrow output columns bound once to the plan's PostgreSQL slot layout.
pub(in crate::datafusion) struct QueryOutputDecoder {
    decoder: ArrowColumnDecoder,
    nullable: Box<[bool]>,
    width: usize,
    requires_datum_context: bool,
}

impl QueryOutputDecoder {
    /// The representation each output column reads with, checked without
    /// building its readers. Admission binds the planned output schema here,
    /// so an output no slot can read declines before execution, and
    /// execution builds its decoder from the same bindings.
    pub(in crate::datafusion) fn bind(
        layout: &QueryTupleLayout,
        schema: &SchemaRef,
    ) -> Result<Vec<ReadBinding>, QueryExecutionError> {
        if schema.fields().len() != layout.len() {
            return Err(QueryExecutionError::InvalidQueryOutput {
                columns: schema.fields().len(),
                rows: 0,
            });
        }
        schema
            .fields()
            .iter()
            .zip(layout.slots())
            .map(|(field, slot)| {
                let pg_type = PgType::new(slot.type_oid(), slot.typmod());
                let binding = Self::bind_output_column(field, pg_type)?;
                binding.validate_server_encoding()?;
                Ok(binding)
            })
            .collect()
    }

    pub(in crate::datafusion) fn try_new(
        layout: &QueryTupleLayout,
        schema: &SchemaRef,
    ) -> Result<Self, QueryExecutionError> {
        let bindings = Self::bind(layout, schema)?;
        let mut columns = Vec::with_capacity(bindings.len());
        for (position, binding) in bindings.into_iter().enumerate() {
            // SAFETY: the target list establishes the slot layout. Forwarded
            // JSON and TextIo strings originate from provider-validated
            // representations; widened int2/OID/interval representations come
            // from trusted table providers or checked query operators.
            let column =
                unsafe { ReadColumnBinding::bind(binding, position, position) }?;
            columns.push(column);
        }
        let requires_datum_context = columns
            .iter()
            .any(ReadColumnBinding::requires_datum_context);
        Ok(Self {
            decoder: ArrowColumnDecoder::new(columns),
            nullable: layout.slots().iter().map(|slot| slot.nullable()).collect(),
            width: layout.len(),
            requires_datum_context,
        })
    }

    fn bind_output_column(
        field: &FieldRef,
        pg_type: PgType,
    ) -> ArrowConversionResult<ReadBinding> {
        // Native numeric results that PostgreSQL types as NUMERIC: integer AVG
        // and variance return Float64, `extract(year ...)` returns Int32, and
        // a NUMERIC result wider than 38 digits, such as AVG over a NUMERIC
        // of 35 digits or more, is Decimal256.
        match (pg_type.oid, field.data_type()) {
            (pg_sys::NUMERICOID, DataType::Float64) => {
                return ReadBinding::bind(
                    Arc::clone(field),
                    pg_type,
                    ReadRepresentation::NumericFromFloat64,
                );
            }
            (pg_sys::NUMERICOID, DataType::Int32) => {
                return ReadBinding::bind(
                    Arc::clone(field),
                    pg_type,
                    ReadRepresentation::NumericFromInt32,
                );
            }
            (pg_sys::NUMERICOID, DataType::Decimal256(..)) => {
                return ReadBinding::bind(
                    Arc::clone(field),
                    pg_type,
                    ReadRepresentation::NumericFromDecimal256,
                );
            }
            _ => {}
        }

        if pg_type.oid == pg_sys::JSONBOID
            && matches!(
                field.data_type(),
                DataType::Struct(_) | DataType::List(_) | DataType::Map(_, _)
            )
        {
            return Ok(ReadBinding::from_jsonb(JsonbReadBinding::from_field(
                field,
            )?));
        }

        let base = pg_type.base();
        if let Some(element) = base.element() {
            let DataType::List(child) = field.data_type() else {
                return ReadBinding::bind(
                    Arc::clone(field),
                    pg_type,
                    ReadRepresentation::Canonical,
                );
            };
            let child_binding = Self::bind_output_column(child, element)?;
            return ReadBinding::list(Arc::clone(field), pg_type, child_binding);
        }

        if base.is_composite() {
            let DataType::Struct(children) = field.data_type() else {
                return ReadBinding::bind(
                    Arc::clone(field),
                    pg_type,
                    ReadRepresentation::Canonical,
                );
            };
            let attributes = base.composite_fields();
            if children.len() != attributes.len() {
                return ReadBinding::composite(
                    Arc::clone(field),
                    pg_type,
                    Box::new([]),
                );
            }
            let members = children
                .iter()
                .zip(attributes)
                .map(|(child, attr)| {
                    Ok((attr.index, Self::bind_output_column(child, attr.pg_type)?))
                })
                .collect::<ArrowConversionResult<Box<[_]>>>()?;
            return ReadBinding::composite(Arc::clone(field), pg_type, members);
        }

        let repr = match (base.oid, field.data_type()) {
            (pg_sys::INTERVALOID, DataType::Struct(_)) => {
                ReadRepresentation::IntervalStructI64
            }
            (_, DataType::Int64) if base.is_object_id() => {
                ReadRepresentation::Int64AsOid
            }
            (pg_sys::INT2OID, DataType::Int32) => ReadRepresentation::Int32AsInt2,
            (
                pg_sys::JSONOID | pg_sys::JSONBOID,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            ) => ReadRepresentation::PrevalidatedJsonText,
            (_, DataType::Timestamp(TimeUnit::Nanosecond, _)) => {
                ReadRepresentation::TimestampNanosFloor
            }
            (_, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
                if !Self::is_native_scalar(base) =>
            {
                ReadRepresentation::PgTextInput
            }
            _ => ReadRepresentation::Canonical,
        };
        ReadBinding::bind(Arc::clone(field), pg_type, repr)
    }

    fn is_native_scalar(base: PgType) -> bool {
        matches!(
            base.oid,
            pg_sys::BOOLOID
                | pg_sys::INT2OID
                | pg_sys::INT4OID
                | pg_sys::INT8OID
                | pg_sys::FLOAT4OID
                | pg_sys::FLOAT8OID
                | pg_sys::TEXTOID
                | pg_sys::VARCHAROID
                | pg_sys::BPCHAROID
                | pg_sys::NAMEOID
                | pg_sys::JSONOID
                | pg_sys::JSONBOID
                | pg_sys::BYTEAOID
                | pg_sys::UUIDOID
                | pg_sys::NUMERICOID
                | pg_sys::DATEOID
                | pg_sys::TIMEOID
                | pg_sys::TIMESTAMPOID
                | pg_sys::TIMESTAMPTZOID
                | pg_sys::INTERVALOID
        ) || base.is_object_id()
    }

    /// # Safety
    /// `batch` must come from the execution plan schema supplied to `try_new`.
    pub(super) unsafe fn bind_batch_unchecked(
        &self,
        batch: RecordBatch,
    ) -> BoundBatch {
        unsafe { self.decoder.bind_batch_unchecked(batch) }
    }

    /// # Safety
    /// `slot` must be the scan slot built by PostgreSQL from the same target
    /// list that produced this decoder's query layout.
    pub(super) unsafe fn write_row(
        &self,
        bound: &BoundBatch,
        row: usize,
        slot: *mut pg_sys::TupleTableSlot,
        datum_context: pg_sys::MemoryContext,
    ) -> ArrowConversionResult<()> {
        let mut columns = unsafe { SlotDatumWriter::new(slot, datum_context) };
        let mut write =
            || unsafe { self.decoder.write_row_unchecked(bound, row, &mut columns) };
        if self.requires_datum_context {
            unsafe { PgMemoryContexts::For(datum_context).switch_to(|_| write()) }
        } else {
            write()
        }
    }

    #[inline]
    pub(super) const fn width(&self) -> usize {
        self.width
    }

    pub(super) fn accepts_nulls(&self, batch: &RecordBatch) -> bool {
        batch
            .columns()
            .iter()
            .zip(self.nullable.iter())
            .all(|(column, nullable)| *nullable || column.null_count() == 0)
    }
}
