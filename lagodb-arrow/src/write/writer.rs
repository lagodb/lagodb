//! Single flattened runtime writer tree (`ColumnWriter`) for all scalar,
//! native-list, JSONB, and recursive PostgreSQL container types.

use std::mem;
use std::sync::Arc;

use arrow_array::builder::Int64Builder;
use arrow_array::types::{
    Date32Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
    Time64MicrosecondType,
};
use arrow_array::{ArrayRef, ListArray, StructArray};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer};
use arrow_schema::{DataType, FieldRef, Fields};
use lagodb_core::datum::{ArrayDatumLayout, CompositeDatumCodec};
use pgrx::pg_sys;

use super::binding::{
    NativeListElementKind, ScalarWriteKind, WriteBinding, WriteNodeKind,
};
use super::list::{
    BoundBoolListWriter, BoundFloat32ListWriter, BoundFloat64ListWriter,
    BoundInt2AsInt32ListWriter, BoundInt16ListWriter, BoundInt32ListWriter,
    BoundInt64ListWriter, BoundNameLargeUtf8ListWriter, BoundNameUtf8ListWriter,
    BoundVarlenaLargeUtf8ListWriter, BoundVarlenaUtf8ListWriter,
};
use super::scalar::{
    BinaryColumnWriter, BoolColumnWriter, Decimal128ColumnWriter,
    FixedBinaryColumnWriter, Micros, Nanos, PrimitiveColumnWriter,
    StringColumnWriter, TextIoColumnWriter, TimestampColumnWriter, UuidColumnWriter,
};
use crate::error::{ArrowConversionError, ArrowConversionResult};
use crate::jsonb::JsonbColumnWriter;
use crate::temporal::{arrow_days_from_pg_date, arrow_time_from_pg_time};

/// Single directional writer tree without mutual indirection.
pub(super) enum ColumnWriter {
    Bool(BoolColumnWriter),
    Int16(PrimitiveColumnWriter<Int16Type>),
    Int2AsInt32(PrimitiveColumnWriter<Int32Type>),
    Int32(PrimitiveColumnWriter<Int32Type>),
    Int64(PrimitiveColumnWriter<Int64Type>),
    OidAsInt64(PrimitiveColumnWriter<Int64Type>),
    Float32(PrimitiveColumnWriter<Float32Type>),
    Float64(PrimitiveColumnWriter<Float64Type>),
    Text(StringColumnWriter),
    Name(StringColumnWriter),
    TextIo(TextIoColumnWriter),
    Bytea(BinaryColumnWriter),
    FixedBytea(FixedBinaryColumnWriter),
    Uuid(UuidColumnWriter),
    Numeric(Decimal128ColumnWriter),
    Date(PrimitiveColumnWriter<Date32Type>),
    Time(PrimitiveColumnWriter<Time64MicrosecondType>),
    TimestampMicros(TimestampColumnWriter<Micros>),
    TimestampNanos(TimestampColumnWriter<Nanos>),
    NestedJsonb(Box<JsonbColumnWriter>),
    BoolList(BoundBoolListWriter),
    Int16List(BoundInt16ListWriter),
    Int2AsInt32List(BoundInt2AsInt32ListWriter),
    Int32List(BoundInt32ListWriter),
    Int64List(BoundInt64ListWriter),
    Float32List(BoundFloat32ListWriter),
    Float64List(BoundFloat64ListWriter),
    VarlenaUtf8List(BoundVarlenaUtf8ListWriter),
    VarlenaLargeUtf8List(BoundVarlenaLargeUtf8ListWriter),
    NameUtf8List(BoundNameUtf8ListWriter),
    NameLargeUtf8List(BoundNameLargeUtf8ListWriter),
    List {
        layout: ArrayDatumLayout,
        field: FieldRef,
        child: Box<ColumnWriter>,
        child_nullable: bool,
        offsets: Vec<i32>,
        nulls: NullBufferBuilder,
    },
    Struct {
        codec: CompositeDatumCodec,
        fields: Fields,
        children: Box<[(usize, ColumnWriter, bool)]>,
        nulls: NullBufferBuilder,
    },
    Interval {
        fields: Fields,
        parts: [Int64Builder; 3],
        nulls: NullBufferBuilder,
    },
}

impl ColumnWriter {
    pub(super) fn from_binding(
        binding: &WriteBinding,
        capacity: usize,
    ) -> ArrowConversionResult<Self> {
        Ok(match &binding.node {
            WriteNodeKind::Scalar(scalar) => match scalar {
                ScalarWriteKind::Bool => {
                    Self::Bool(BoolColumnWriter::with_capacity(capacity))
                }
                ScalarWriteKind::Int16 => {
                    Self::Int16(PrimitiveColumnWriter::with_capacity(capacity))
                }
                ScalarWriteKind::Int2AsInt32 => {
                    Self::Int2AsInt32(PrimitiveColumnWriter::with_capacity(capacity))
                }
                ScalarWriteKind::Int32 => {
                    Self::Int32(PrimitiveColumnWriter::with_capacity(capacity))
                }
                ScalarWriteKind::Int64 => {
                    Self::Int64(PrimitiveColumnWriter::with_capacity(capacity))
                }
                ScalarWriteKind::OidAsInt64 => {
                    Self::OidAsInt64(PrimitiveColumnWriter::with_capacity(capacity))
                }
                ScalarWriteKind::Float32 => {
                    Self::Float32(PrimitiveColumnWriter::with_capacity(capacity))
                }
                ScalarWriteKind::Float64 => {
                    Self::Float64(PrimitiveColumnWriter::with_capacity(capacity))
                }
                ScalarWriteKind::Text { large } => {
                    Self::Text(StringColumnWriter::with_capacity(*large, capacity))
                }
                ScalarWriteKind::Name { large } => {
                    Self::Name(StringColumnWriter::with_capacity(*large, capacity))
                }
                ScalarWriteKind::PgTextOutput { large } => {
                    Self::TextIo(TextIoColumnWriter::with_capacity(
                        binding.base_type,
                        *large,
                        capacity,
                    ))
                }
                ScalarWriteKind::Binary { large } => {
                    Self::Bytea(BinaryColumnWriter::with_capacity(*large, capacity))
                }
                ScalarWriteKind::FixedBinary { len } => Self::FixedBytea(
                    FixedBinaryColumnWriter::with_capacity(capacity, *len),
                ),
                ScalarWriteKind::Uuid => {
                    Self::Uuid(UuidColumnWriter::with_capacity(capacity))
                }
                ScalarWriteKind::Decimal128(codec) => Self::Numeric(
                    Decimal128ColumnWriter::with_capacity(capacity, *codec)?,
                ),
                ScalarWriteKind::Date32 => {
                    Self::Date(PrimitiveColumnWriter::with_capacity(capacity))
                }
                ScalarWriteKind::Time64Micros => {
                    Self::Time(PrimitiveColumnWriter::with_capacity(capacity))
                }
                ScalarWriteKind::Timestamp { nanos: false } => {
                    Self::TimestampMicros(TimestampColumnWriter::with_capacity(
                        capacity,
                        binding.field.data_type().clone(),
                    ))
                }
                ScalarWriteKind::Timestamp { nanos: true } => {
                    Self::TimestampNanos(TimestampColumnWriter::with_capacity(
                        capacity,
                        binding.field.data_type().clone(),
                    ))
                }
            },
            WriteNodeKind::NestedJsonb(jsonb) => {
                Self::NestedJsonb(Box::new(JsonbColumnWriter::new(jsonb, capacity)?))
            }
            WriteNodeKind::NativeList {
                element,
                field,
                element_oid,
            } => {
                let field = Arc::clone(field);
                let layout = ArrayDatumLayout::bind(*element_oid);
                match element {
                    NativeListElementKind::Bool => Self::BoolList(
                        BoundBoolListWriter::with_capacity(capacity, field, layout),
                    ),
                    NativeListElementKind::Int16 => Self::Int16List(
                        BoundInt16ListWriter::with_capacity(capacity, field, layout),
                    ),
                    NativeListElementKind::Int2AsInt32 => Self::Int2AsInt32List(
                        BoundInt2AsInt32ListWriter::with_capacity(
                            capacity, field, layout,
                        ),
                    ),
                    NativeListElementKind::Int32 => Self::Int32List(
                        BoundInt32ListWriter::with_capacity(capacity, field, layout),
                    ),
                    NativeListElementKind::Int64 => Self::Int64List(
                        BoundInt64ListWriter::with_capacity(capacity, field, layout),
                    ),
                    NativeListElementKind::Float32 => {
                        Self::Float32List(BoundFloat32ListWriter::with_capacity(
                            capacity, field, layout,
                        ))
                    }
                    NativeListElementKind::Float64 => {
                        Self::Float64List(BoundFloat64ListWriter::with_capacity(
                            capacity, field, layout,
                        ))
                    }
                    NativeListElementKind::VarlenaString { large: false } => {
                        Self::VarlenaUtf8List(
                            BoundVarlenaUtf8ListWriter::with_capacity(
                                capacity, field, layout,
                            ),
                        )
                    }
                    NativeListElementKind::VarlenaString { large: true } => {
                        Self::VarlenaLargeUtf8List(
                            BoundVarlenaLargeUtf8ListWriter::with_capacity(
                                capacity, field, layout,
                            ),
                        )
                    }
                    NativeListElementKind::NameString { large: false } => {
                        Self::NameUtf8List(BoundNameUtf8ListWriter::with_capacity(
                            capacity, field, layout,
                        ))
                    }
                    NativeListElementKind::NameString { large: true } => {
                        Self::NameLargeUtf8List(
                            BoundNameLargeUtf8ListWriter::with_capacity(
                                capacity, field, layout,
                            ),
                        )
                    }
                }
            }
            WriteNodeKind::List {
                element_oid,
                element,
            } => Self::List {
                layout: ArrayDatumLayout::bind(*element_oid),
                field: Arc::clone(&element.field),
                child_nullable: element.field.is_nullable(),
                child: Box::new(Self::from_binding(element, capacity)?),
                offsets: vec![0],
                nulls: NullBufferBuilder::new(capacity),
            },
            WriteNodeKind::Struct(members) => {
                let DataType::Struct(fields) = binding.field.data_type() else {
                    unreachable!("composite write binding requires Struct field")
                };
                Self::Struct {
                    codec: CompositeDatumCodec::bind(binding.base_type),
                    fields: fields.clone(),
                    children: members
                        .iter()
                        .map(|(index, child)| {
                            Ok((
                                *index,
                                Self::from_binding(child, capacity)?,
                                child.field.is_nullable(),
                            ))
                        })
                        .collect::<ArrowConversionResult<_>>()?,
                    nulls: NullBufferBuilder::new(capacity),
                }
            }
            WriteNodeKind::Interval => {
                let DataType::Struct(fields) = binding.field.data_type() else {
                    unreachable!("interval write binding requires Struct field")
                };
                Self::Interval {
                    fields: fields.clone(),
                    parts: std::array::from_fn(|_| {
                        Int64Builder::with_capacity(capacity)
                    }),
                    nulls: NullBufferBuilder::new(capacity),
                }
            }
        })
    }

    #[inline]
    unsafe fn append_nested(
        &mut self,
        value: Option<pg_sys::Datum>,
        nullable: bool,
    ) -> ArrowConversionResult<usize> {
        match value {
            Some(datum) => unsafe { self.append(datum) },
            None if nullable => {
                self.append_null();
                Ok(1)
            }
            None => Err(ArrowConversionError::invalid_input(
                "NULL in a required nested field",
            )),
        }
    }

    /// Append a non-NULL PostgreSQL datum matching this bound writer variant.
    ///
    /// # Safety
    /// `datum` must be a valid, non-NULL PostgreSQL datum for the bound source
    /// OID, and any bound `PG_UTF8` server-encoding invariant must hold.
    pub(super) unsafe fn append(
        &mut self,
        datum: pg_sys::Datum,
    ) -> ArrowConversionResult<usize> {
        let raw = datum.value();
        match self {
            Self::Bool(w) => Ok(w.append_value(raw != 0)),
            Self::Int16(w) => Ok(w.append_value(raw as i16)),
            Self::Int2AsInt32(w) => Ok(w.append_value(i32::from(raw as i16))),
            Self::Int32(w) => Ok(w.append_value(raw as i32)),
            Self::Int64(w) => Ok(w.append_value(raw as i64)),
            Self::OidAsInt64(w) => Ok(w.append_value(raw as u32 as i64)),
            Self::Float32(w) => Ok(w.append_value(f32::from_bits(raw as u32))),
            Self::Float64(w) => Ok(w.append_value(f64::from_bits(raw as u64))),
            Self::Text(w) => Ok(unsafe { w.append_text(datum) }),
            Self::Name(w) => Ok(unsafe { w.append_name(datum) }),
            Self::TextIo(w) => Ok(unsafe { w.append(datum) }),
            Self::Bytea(w) => Ok(unsafe { w.append_bytea(datum) }),
            Self::FixedBytea(w) => unsafe { w.append_bytea(datum) },
            Self::Uuid(w) => unsafe { w.append_uuid(datum) },
            Self::Numeric(w) => unsafe { w.append_numeric(datum) },
            Self::Date(w) => Ok(w.append_value(arrow_days_from_pg_date(raw as i32)?)),
            Self::Time(w) => Ok(w.append_value(arrow_time_from_pg_time(raw as i64)?)),
            Self::TimestampMicros(w) => unsafe { w.append(datum) },
            Self::TimestampNanos(w) => unsafe { w.append(datum) },
            Self::NestedJsonb(w) => unsafe { w.append(datum) },
            Self::BoolList(w) => unsafe { w.append(datum) },
            Self::Int16List(w) => unsafe { w.append(datum) },
            Self::Int2AsInt32List(w) => unsafe { w.append(datum) },
            Self::Int32List(w) => unsafe { w.append(datum) },
            Self::Int64List(w) => unsafe { w.append(datum) },
            Self::Float32List(w) => unsafe { w.append(datum) },
            Self::Float64List(w) => unsafe { w.append(datum) },
            Self::VarlenaUtf8List(w) => unsafe { w.append(datum) },
            Self::VarlenaLargeUtf8List(w) => unsafe { w.append(datum) },
            Self::NameUtf8List(w) => unsafe { w.append(datum) },
            Self::NameLargeUtf8List(w) => unsafe { w.append(datum) },
            Self::List {
                layout,
                child,
                child_nullable,
                offsets,
                nulls,
                ..
            } => {
                let values = unsafe { layout.values(datum) };
                if !values.is_linear() {
                    return Err(ArrowConversionError::unsupported_feature(
                        "Arrow lists require one-dimensional PostgreSQL arrays with lower bound 1",
                    ));
                }
                let mut bytes = 5;
                for value in values {
                    bytes += unsafe { child.append_nested(value, *child_nullable)? };
                }
                offsets.push(i32::try_from(child.len()).map_err(|_| {
                    ArrowConversionError::data_exception(
                        "Arrow list offset exceeds i32",
                    )
                })?);
                nulls.append_non_null();
                Ok(bytes)
            }
            Self::Struct {
                codec,
                children,
                nulls,
                ..
            } => {
                let bytes = unsafe {
                    codec.visit(datum, |values, attr_nulls| {
                        let mut bytes = 1;
                        for (index, child, nullable) in children {
                            bytes += child.append_nested(
                                (!attr_nulls[*index]).then_some(values[*index]),
                                *nullable,
                            )?;
                        }
                        Ok::<_, ArrowConversionError>(bytes)
                    })
                }?;
                nulls.append_non_null();
                Ok(bytes)
            }
            Self::Interval { parts, nulls, .. } => {
                let interval = unsafe { &*datum.cast_mut_ptr::<pg_sys::Interval>() };
                for (builder, value) in parts.iter_mut().zip([
                    i64::from(interval.month),
                    i64::from(interval.day),
                    interval.time,
                ]) {
                    builder.append_value(value);
                }
                nulls.append_non_null();
                Ok(24)
            }
        }
    }

    pub(super) fn append_null(&mut self) {
        match self {
            Self::Bool(w) => w.append_null(),
            Self::Int16(w) => w.append_null(),
            Self::Int2AsInt32(w) => w.append_null(),
            Self::Int32(w) => w.append_null(),
            Self::Int64(w) | Self::OidAsInt64(w) => w.append_null(),
            Self::Float32(w) => w.append_null(),
            Self::Float64(w) => w.append_null(),
            Self::Text(w) | Self::Name(w) => w.append_null(),
            Self::TextIo(w) => w.append_null(),
            Self::Bytea(w) => w.append_null(),
            Self::FixedBytea(w) => w.append_null(),
            Self::Uuid(w) => w.append_null(),
            Self::Numeric(w) => w.append_null(),
            Self::Date(w) => w.append_null(),
            Self::Time(w) => w.append_null(),
            Self::TimestampMicros(w) => w.append_null(),
            Self::TimestampNanos(w) => w.append_null(),
            Self::NestedJsonb(w) => w.append_null(),
            Self::BoolList(w) => w.append_null(),
            Self::Int16List(w) => w.append_null(),
            Self::Int2AsInt32List(w) => w.append_null(),
            Self::Int32List(w) => w.append_null(),
            Self::Int64List(w) => w.append_null(),
            Self::Float32List(w) => w.append_null(),
            Self::Float64List(w) => w.append_null(),
            Self::VarlenaUtf8List(w) => w.append_null(),
            Self::VarlenaLargeUtf8List(w) => w.append_null(),
            Self::NameUtf8List(w) => w.append_null(),
            Self::NameLargeUtf8List(w) => w.append_null(),
            Self::List { offsets, nulls, .. } => {
                offsets.push(*offsets.last().expect("list starts at zero"));
                nulls.append_null();
            }
            Self::Struct {
                children, nulls, ..
            } => {
                for (_, child, _) in children {
                    child.append_null();
                }
                nulls.append_null();
            }
            Self::Interval { parts, nulls, .. } => {
                for part in parts {
                    part.append_null();
                }
                nulls.append_null();
            }
        }
    }

    pub(super) fn finish(&mut self) -> ArrowConversionResult<ArrayRef> {
        Ok(match self {
            Self::Bool(w) => w.finish(),
            Self::Int16(w) => w.finish(),
            Self::Int2AsInt32(w) => w.finish(),
            Self::Int32(w) => w.finish(),
            Self::Int64(w) | Self::OidAsInt64(w) => w.finish(),
            Self::Float32(w) => w.finish(),
            Self::Float64(w) => w.finish(),
            Self::Text(w) | Self::Name(w) => w.finish(),
            Self::TextIo(w) => w.finish(),
            Self::Bytea(w) => w.finish(),
            Self::FixedBytea(w) => w.finish(),
            Self::Uuid(w) => w.finish(),
            Self::Numeric(w) => w.finish(),
            Self::Date(w) => w.finish(),
            Self::Time(w) => w.finish(),
            Self::TimestampMicros(w) => w.finish(),
            Self::TimestampNanos(w) => w.finish(),
            Self::NestedJsonb(w) => w.finish()?,
            Self::BoolList(w) => w.finish()?,
            Self::Int16List(w) => w.finish()?,
            Self::Int2AsInt32List(w) => w.finish()?,
            Self::Int32List(w) => w.finish()?,
            Self::Int64List(w) => w.finish()?,
            Self::Float32List(w) => w.finish()?,
            Self::Float64List(w) => w.finish()?,
            Self::VarlenaUtf8List(w) => w.finish()?,
            Self::VarlenaLargeUtf8List(w) => w.finish()?,
            Self::NameUtf8List(w) => w.finish()?,
            Self::NameLargeUtf8List(w) => w.finish()?,
            Self::List {
                field,
                child,
                offsets,
                nulls,
                ..
            } => Arc::new(ListArray::try_new(
                Arc::clone(field),
                OffsetBuffer::new(mem::replace(offsets, vec![0]).into()),
                child.finish()?,
                nulls.finish(),
            )?),
            Self::Struct {
                fields,
                children,
                nulls,
                ..
            } => {
                let len = nulls.len();
                let arrays = children
                    .iter_mut()
                    .map(|(_, child, _)| child.finish())
                    .collect::<ArrowConversionResult<Vec<_>>>()?;
                Arc::new(StructArray::try_new_with_length(
                    fields.clone(),
                    arrays,
                    nulls.finish(),
                    len,
                )?)
            }
            Self::Interval {
                fields,
                parts,
                nulls,
            } => {
                let len = nulls.len();
                let arrays = parts
                    .iter_mut()
                    .map(|part| Arc::new(part.finish()) as ArrayRef)
                    .collect();
                Arc::new(StructArray::try_new_with_length(
                    fields.clone(),
                    arrays,
                    nulls.finish(),
                    len,
                )?)
            }
        })
    }

    pub(super) fn clear(&mut self) {
        match self {
            Self::Bool(w) => w.clear(),
            Self::Int16(w) => w.clear(),
            Self::Int2AsInt32(w) => w.clear(),
            Self::Int32(w) => w.clear(),
            Self::Int64(w) | Self::OidAsInt64(w) => w.clear(),
            Self::Float32(w) => w.clear(),
            Self::Float64(w) => w.clear(),
            Self::Text(w) | Self::Name(w) => w.clear(),
            Self::TextIo(w) => w.clear(),
            Self::Bytea(w) => w.clear(),
            Self::FixedBytea(w) => w.clear(),
            Self::Uuid(w) => w.clear(),
            Self::Numeric(w) => w.clear(),
            Self::Date(w) => w.clear(),
            Self::Time(w) => w.clear(),
            Self::TimestampMicros(w) => w.clear(),
            Self::TimestampNanos(w) => w.clear(),
            Self::NestedJsonb(w) => w.clear(),
            Self::BoolList(w) => w.clear(),
            Self::Int16List(w) => w.clear(),
            Self::Int2AsInt32List(w) => w.clear(),
            Self::Int32List(w) => w.clear(),
            Self::Int64List(w) => w.clear(),
            Self::Float32List(w) => w.clear(),
            Self::Float64List(w) => w.clear(),
            Self::VarlenaUtf8List(w) => w.clear(),
            Self::VarlenaLargeUtf8List(w) => w.clear(),
            Self::NameUtf8List(w) => w.clear(),
            Self::NameLargeUtf8List(w) => w.clear(),
            Self::List {
                child,
                offsets,
                nulls,
                ..
            } => {
                child.clear();
                offsets.truncate(1);
                nulls.finish();
            }
            Self::Struct {
                children, nulls, ..
            } => {
                for (_, child, _) in children {
                    child.clear();
                }
                nulls.finish();
            }
            Self::Interval { parts, nulls, .. } => {
                for part in parts {
                    part.finish();
                }
                nulls.finish();
            }
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Bool(w) => w.len(),
            Self::Int16(w) => w.len(),
            Self::Int2AsInt32(w) => w.len(),
            Self::Int32(w) => w.len(),
            Self::Int64(w) | Self::OidAsInt64(w) => w.len(),
            Self::Float32(w) => w.len(),
            Self::Float64(w) => w.len(),
            Self::Text(w) | Self::Name(w) => w.len(),
            Self::TextIo(w) => w.len(),
            Self::Bytea(w) => w.len(),
            Self::FixedBytea(w) => w.len(),
            Self::Uuid(w) => w.len(),
            Self::Numeric(w) => w.len(),
            Self::Date(w) => w.len(),
            Self::Time(w) => w.len(),
            Self::TimestampMicros(w) => w.len(),
            Self::TimestampNanos(w) => w.len(),
            Self::NestedJsonb(w) => w.len(),
            Self::BoolList(w) => w.len(),
            Self::Int16List(w) => w.len(),
            Self::Int2AsInt32List(w) => w.len(),
            Self::Int32List(w) => w.len(),
            Self::Int64List(w) => w.len(),
            Self::Float32List(w) => w.len(),
            Self::Float64List(w) => w.len(),
            Self::VarlenaUtf8List(w) => w.len(),
            Self::VarlenaLargeUtf8List(w) => w.len(),
            Self::NameUtf8List(w) => w.len(),
            Self::NameLargeUtf8List(w) => w.len(),
            Self::List { nulls, .. }
            | Self::Struct { nulls, .. }
            | Self::Interval { nulls, .. } => nulls.len(),
        }
    }
}
