//! Decoder-owned column state (`ColumnRead`) and flattened batch-bound reader
//! (`ArrayReader`).

use std::cell::RefCell;
use std::mem::size_of;
use std::rc::Rc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int16Type,
    Int32Type, Int64Type, Time64MicrosecondType, TimestampMicrosecondType,
    TimestampNanosecondType,
};
use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, LargeBinaryArray, LargeStringArray, ListArray, StringArray,
    StructArray, Time64MicrosecondArray, TimestampMicrosecondArray,
    TimestampNanosecondArray,
};
use arrow_buffer::NullBuffer;
use arrow_schema::DataType;
use lagodb_core::datum::{
    ArrayDatumBuffer, ArrayDatumLayout, BoundColumnDatumCodec, ColumnDatumTarget,
    CompositeDatumCodec, Decimal128NumericCodec, Decimal256NumericCodec, PgTextIo,
    PgType,
};
use pgrx::{AnyNumeric, IntoDatum, pg_sys};

use super::binding::{ReadBinding, ReadNodeKind, ScalarReadKind};
use super::list::{NativeListRead, NativeListReader};
use super::scalar::{
    ValidatedJsonInput, bytea_datum_from_slice, copy_prevalidated_json_text,
    is_null_unchecked,
};
use crate::error::{ArrowConversionError, ArrowConversionResult};
use crate::jsonb::{JsonbArrayReader, JsonbReadBinding};
use crate::temporal::{
    pg_date_from_arrow_days, pg_time_micros_from_arrow,
    pg_timestamp_from_unix_micros, unix_micros_from_nanos,
};

const UUID_LEN: usize = 16;

pub(super) enum ColumnRead {
    Bool,
    Int16,
    Int32AsInt2,
    Int32,
    Int64,
    Int64AsOid,
    Float32,
    Float64,
    Date32,
    Time64Micros,
    Timestamp {
        nanos: bool,
    },
    Uuid,
    Text(BoundColumnDatumCodec),
    Name(BoundColumnDatumCodec),
    ValidatedJsonText(ValidatedJsonInput),
    PrevalidatedJsonCopy,
    PgTextInput(Rc<PgTextIo>),
    Bytea(pg_sys::Oid),
    Decimal128 {
        codec: Decimal128NumericCodec,
        typmod: i32,
    },
    NumericFromFloat64,
    NumericFromInt32,
    NumericFromDecimal256 {
        codec: Decimal256NumericCodec,
        typmod: i32,
    },
    NativeList(NativeListRead),
    NestedJsonb(Box<JsonbReadBinding>),
    List {
        buffer: Rc<RefCell<ArrayDatumBuffer>>,
        child: Box<ColumnRead>,
    },
    Struct {
        codec: Rc<RefCell<CompositeDatumCodec>>,
        children: Box<[(usize, ColumnRead)]>,
    },
    Interval,
}

impl ColumnRead {
    pub(super) fn from_binding(binding: &ReadBinding) -> ArrowConversionResult<Self> {
        let oid = binding.base_type.oid;
        Ok(match &binding.node {
            ReadNodeKind::Scalar(scalar) => match scalar {
                ScalarReadKind::Bool => Self::Bool,
                ScalarReadKind::Int16 => Self::Int16,
                ScalarReadKind::Int32AsInt2 => Self::Int32AsInt2,
                ScalarReadKind::Int32 => Self::Int32,
                ScalarReadKind::Int64 => Self::Int64,
                ScalarReadKind::Int64AsOid => Self::Int64AsOid,
                ScalarReadKind::Float32 => Self::Float32,
                ScalarReadKind::Float64 => Self::Float64,
                ScalarReadKind::Date32 => Self::Date32,
                ScalarReadKind::Time64Micros => Self::Time64Micros,
                ScalarReadKind::Timestamp { nanos } => {
                    Self::Timestamp { nanos: *nanos }
                }
                ScalarReadKind::Uuid => Self::Uuid,
                ScalarReadKind::Text => Self::Text(BoundColumnDatumCodec::bind(
                    ColumnDatumTarget::from_oid(oid),
                )?),
                ScalarReadKind::Name => Self::Name(BoundColumnDatumCodec::bind(
                    ColumnDatumTarget::from_oid(oid),
                )?),
                ScalarReadKind::ValidatedJsonText => {
                    Self::ValidatedJsonText(ValidatedJsonInput::bind(oid))
                }
                ScalarReadKind::PrevalidatedJsonText => {
                    if oid == pg_sys::JSONOID {
                        Self::PrevalidatedJsonCopy
                    } else {
                        Self::PgTextInput(Rc::new(PgTextIo::bind(PgType::new(
                            oid, -1,
                        ))))
                    }
                }
                ScalarReadKind::PgTextInput => {
                    Self::PgTextInput(Rc::new(PgTextIo::bind(binding.base_type)))
                }
                ScalarReadKind::Bytea => Self::Bytea(oid),
                ScalarReadKind::Decimal128 { codec, typmod } => Self::Decimal128 {
                    codec: *codec,
                    typmod: *typmod,
                },
                ScalarReadKind::NumericFromFloat64 => Self::NumericFromFloat64,
                ScalarReadKind::NumericFromInt32 => Self::NumericFromInt32,
                ScalarReadKind::NumericFromDecimal256 { codec, typmod } => {
                    Self::NumericFromDecimal256 {
                        codec: *codec,
                        typmod: *typmod,
                    }
                }
            },
            ReadNodeKind::NativeList {
                element,
                element_oid,
            } => Self::NativeList(NativeListRead::new(*element, *element_oid)?),
            ReadNodeKind::NestedJsonb(jsonb) => Self::NestedJsonb(jsonb.clone()),
            ReadNodeKind::List {
                element_oid,
                element,
            } => Self::List {
                buffer: Rc::new(RefCell::new(ArrayDatumBuffer::new(
                    ArrayDatumLayout::bind(*element_oid),
                ))),
                child: Box::new(Self::from_binding(element)?),
            },
            ReadNodeKind::Struct(members) => Self::Struct {
                codec: Rc::new(RefCell::new(CompositeDatumCodec::bind(
                    binding.base_type,
                ))),
                children: members
                    .iter()
                    .map(|(index, child)| Ok((*index, Self::from_binding(child)?)))
                    .collect::<ArrowConversionResult<_>>()?,
            },
            ReadNodeKind::Interval => Self::Interval,
        })
    }

    /// # Safety
    /// `array` must match the complete Arrow type tree `binding` was bound from.
    pub(super) unsafe fn bind_array_unchecked(
        &self,
        array: &dyn Array,
    ) -> ArrayReader {
        use ArrayReader as R;
        match self {
            Self::Bool => R::Bool(array.as_boolean().clone()),
            Self::Int16 => R::Int16(array.as_primitive::<Int16Type>().clone()),
            Self::Int32AsInt2 => {
                R::Int32AsInt2(array.as_primitive::<Int32Type>().clone())
            }
            Self::Int32 => R::Int32(array.as_primitive::<Int32Type>().clone()),
            Self::Int64 => R::Int64(array.as_primitive::<Int64Type>().clone()),
            Self::Int64AsOid => {
                R::Int64AsOid(array.as_primitive::<Int64Type>().clone())
            }
            Self::Float32 => R::Float32(array.as_primitive::<Float32Type>().clone()),
            Self::Float64 => R::Float64(array.as_primitive::<Float64Type>().clone()),
            Self::Date32 => R::Date32(array.as_primitive::<Date32Type>().clone()),
            Self::Time64Micros => {
                R::Time64Micros(array.as_primitive::<Time64MicrosecondType>().clone())
            }
            Self::Timestamp { nanos: false } => R::TimestampMicros(
                array.as_primitive::<TimestampMicrosecondType>().clone(),
            ),
            Self::Timestamp { nanos: true } => R::TimestampNanos(
                array.as_primitive::<TimestampNanosecondType>().clone(),
            ),
            Self::Uuid => R::Uuid(array.as_fixed_size_binary().clone()),
            Self::Text(codec) => match array.data_type() {
                DataType::LargeUtf8 => {
                    R::LargeText(array.as_string::<i64>().clone(), *codec)
                }
                _ => R::Text(array.as_string::<i32>().clone(), *codec),
            },
            Self::Name(codec) => match array.data_type() {
                DataType::LargeUtf8 => {
                    R::LargeName(array.as_string::<i64>().clone(), *codec)
                }
                _ => R::Name(array.as_string::<i32>().clone(), *codec),
            },
            Self::ValidatedJsonText(input) => match array.data_type() {
                DataType::LargeUtf8 => R::ValidatedLargeJsonText(
                    array.as_string::<i64>().clone(),
                    input.clone(),
                ),
                _ => R::ValidatedJsonText(
                    array.as_string::<i32>().clone(),
                    input.clone(),
                ),
            },
            Self::PrevalidatedJsonCopy => match array.data_type() {
                DataType::LargeUtf8 => {
                    R::PrevalidatedLargeJsonText(array.as_string::<i64>().clone())
                }
                _ => R::PrevalidatedJsonText(array.as_string::<i32>().clone()),
            },
            Self::PgTextInput(io) => match array.data_type() {
                DataType::LargeUtf8 => R::LargePgTextInput {
                    array: array.as_string::<i64>().clone(),
                    io: Rc::clone(io),
                },
                _ => R::PgTextInput {
                    array: array.as_string::<i32>().clone(),
                    io: Rc::clone(io),
                },
            },
            Self::Bytea(oid) => match array.data_type() {
                DataType::Binary => R::Binary(array.as_binary::<i32>().clone(), *oid),
                DataType::LargeBinary => {
                    R::LargeBinary(array.as_binary::<i64>().clone(), *oid)
                }
                _ => R::FixedBinary(array.as_fixed_size_binary().clone(), *oid),
            },
            Self::Decimal128 { codec, typmod } => R::Decimal128 {
                arr: array.as_primitive::<Decimal128Type>().clone(),
                codec: *codec,
                typmod: *typmod,
            },
            Self::NumericFromFloat64 => {
                R::NumericFromFloat64(array.as_primitive::<Float64Type>().clone())
            }
            Self::NumericFromInt32 => {
                R::NumericFromInt32(array.as_primitive::<Int32Type>().clone())
            }
            Self::NumericFromDecimal256 { codec, typmod } => {
                R::NumericFromDecimal256 {
                    arr: array.as_primitive::<Decimal256Type>().clone(),
                    codec: *codec,
                    typmod: *typmod,
                }
            }
            Self::NativeList(list) => {
                R::NativeList(Box::new(unsafe { list.bind(array) }))
            }
            Self::NestedJsonb(binding) => R::NestedJsonb(Box::new(unsafe {
                JsonbArrayReader::bind_unchecked(binding, array)
            })),
            Self::List { buffer, child } => {
                let list = array.as_list::<i32>();
                R::List {
                    child: Box::new(unsafe {
                        child.bind_array_unchecked(list.values().as_ref())
                    }),
                    array: list.clone(),
                    buffer: Rc::clone(buffer),
                }
            }
            Self::Struct { codec, children } => {
                let structure = array.as_struct();
                R::Struct {
                    children: children
                        .iter()
                        .zip(structure.columns())
                        .map(|((index, child), col)| {
                            (*index, unsafe {
                                child.bind_array_unchecked(col.as_ref())
                            })
                        })
                        .collect(),
                    array: structure.clone(),
                    codec: Rc::clone(codec),
                }
            }
            Self::Interval => {
                let structure = array.as_struct();
                let parts = [0, 1, 2]
                    .map(|i| structure.column(i).as_primitive::<Int64Type>().clone());
                R::Interval {
                    nulls: structure.nulls().cloned(),
                    parts,
                }
            }
        }
    }
}

pub(super) enum ArrayReader {
    Bool(BooleanArray),
    Int16(Int16Array),
    Int32AsInt2(Int32Array),
    Int32(Int32Array),
    Int64(Int64Array),
    Int64AsOid(Int64Array),
    Float32(Float32Array),
    Float64(Float64Array),
    Date32(Date32Array),
    Time64Micros(Time64MicrosecondArray),
    TimestampMicros(TimestampMicrosecondArray),
    TimestampNanos(TimestampNanosecondArray),
    Uuid(FixedSizeBinaryArray),
    Text(StringArray, BoundColumnDatumCodec),
    LargeText(LargeStringArray, BoundColumnDatumCodec),
    Name(StringArray, BoundColumnDatumCodec),
    LargeName(LargeStringArray, BoundColumnDatumCodec),
    ValidatedJsonText(StringArray, ValidatedJsonInput),
    ValidatedLargeJsonText(LargeStringArray, ValidatedJsonInput),
    PrevalidatedJsonText(StringArray),
    PrevalidatedLargeJsonText(LargeStringArray),
    PgTextInput {
        array: StringArray,
        io: Rc<PgTextIo>,
    },
    LargePgTextInput {
        array: LargeStringArray,
        io: Rc<PgTextIo>,
    },
    Binary(BinaryArray, pg_sys::Oid),
    LargeBinary(LargeBinaryArray, pg_sys::Oid),
    FixedBinary(FixedSizeBinaryArray, pg_sys::Oid),
    Decimal128 {
        arr: Decimal128Array,
        codec: Decimal128NumericCodec,
        typmod: i32,
    },
    NumericFromFloat64(Float64Array),
    NumericFromInt32(Int32Array),
    NumericFromDecimal256 {
        arr: Decimal256Array,
        codec: Decimal256NumericCodec,
        typmod: i32,
    },
    NativeList(Box<NativeListReader>),
    NestedJsonb(Box<JsonbArrayReader>),
    List {
        array: ListArray,
        child: Box<ArrayReader>,
        buffer: Rc<RefCell<ArrayDatumBuffer>>,
    },
    Struct {
        array: StructArray,
        children: Box<[(usize, ArrayReader)]>,
        codec: Rc<RefCell<CompositeDatumCodec>>,
    },
    Interval {
        nulls: Option<NullBuffer>,
        parts: [Int64Array; 3],
    },
}

impl ArrayReader {
    /// # Safety
    /// `row` must be within the bound `RecordBatch` (or parent list slice).
    /// PostgreSQL must be active with the destination memory context selected.
    #[inline]
    pub(super) unsafe fn read_datum_unchecked(
        &self,
        row: usize,
    ) -> ArrowConversionResult<Option<pg_sys::Datum>> {
        macro_rules! present {
            ($array:expr, |$value:ident| $datum:expr) => {{
                if unsafe { is_null_unchecked($array, row) } {
                    return Ok(None);
                }
                let $value = unsafe { $array.value_unchecked(row) };
                $datum
            }};
        }

        let datum = match self {
            Self::NativeList(reader) => return unsafe { reader.read_datum(row) },
            Self::NestedJsonb(reader) => return unsafe { reader.read_datum(row) },
            Self::Bool(a) => present!(a, |v| pg_sys::Datum::from(v)),
            Self::Int16(a) => present!(a, |v| pg_sys::Datum::from(v)),
            Self::Int32AsInt2(a) => present!(a, |v| pg_sys::Datum::from(v as i16)),
            Self::Int32(a) => present!(a, |v| pg_sys::Datum::from(v)),
            Self::Int64(a) => present!(a, |v| pg_sys::Datum::from(v)),
            Self::Int64AsOid(a) => present!(a, |v| pg_sys::Datum::from(v as u32)),
            Self::Float32(a) => present!(a, |v| pg_sys::Datum::from(v.to_bits())),
            Self::Float64(a) => present!(a, |v| pg_sys::Datum::from(v.to_bits())),
            Self::Date32(a) => {
                present!(a, |v| pg_sys::Datum::from(pg_date_from_arrow_days(v)?))
            }
            Self::Time64Micros(a) => {
                present!(a, |v| pg_sys::Datum::from(pg_time_micros_from_arrow(v)?))
            }
            Self::TimestampMicros(a) => {
                present!(a, |v| pg_sys::Datum::from(pg_timestamp_from_unix_micros(
                    v
                )?))
            }
            Self::TimestampNanos(a) => present!(a, |v| {
                pg_sys::Datum::from(pg_timestamp_from_unix_micros(
                    unix_micros_from_nanos(v),
                )?)
            }),
            Self::Uuid(a) => present!(a, |v| unsafe {
                let uuid = pg_sys::palloc(UUID_LEN).cast::<u8>();
                uuid.copy_from_nonoverlapping(v.as_ptr(), UUID_LEN);
                pg_sys::Datum::from(uuid)
            }),
            Self::Text(a, codec) => {
                present!(a, |v| unsafe { codec.text_datum_from_str_unchecked(v) }?)
            }
            Self::LargeText(a, codec) => {
                present!(a, |v| unsafe { codec.text_datum_from_str_unchecked(v) }?)
            }
            Self::Name(a, codec) => {
                present!(a, |v| unsafe { codec.name_datum_from_str_unchecked(v) }?)
            }
            Self::LargeName(a, codec) => {
                present!(a, |v| unsafe { codec.name_datum_from_str_unchecked(v) }?)
            }
            Self::ValidatedJsonText(a, input) => {
                present!(a, |v| unsafe { input.decode(v) }?)
            }
            Self::ValidatedLargeJsonText(a, input) => {
                present!(a, |v| unsafe { input.decode(v) }?)
            }
            Self::PrevalidatedJsonText(a) => {
                present!(a, |v| unsafe { copy_prevalidated_json_text(v) }?)
            }
            Self::PrevalidatedLargeJsonText(a) => {
                present!(a, |v| unsafe { copy_prevalidated_json_text(v) }?)
            }
            Self::PgTextInput { array, io } => {
                present!(array, |v| unsafe { io.input(v) })
            }
            Self::LargePgTextInput { array, io } => {
                present!(array, |v| unsafe { io.input(v) })
            }
            Self::Binary(a, oid) => {
                present!(a, |v| unsafe { bytea_datum_from_slice(v, *oid) }?)
            }
            Self::LargeBinary(a, oid) => {
                present!(a, |v| unsafe { bytea_datum_from_slice(v, *oid) }?)
            }
            Self::FixedBinary(a, oid) => {
                present!(a, |v| unsafe { bytea_datum_from_slice(v, *oid) }?)
            }
            Self::Decimal128 { arr, codec, typmod } => {
                present!(arr, |v| unsafe {
                    codec.decode_datum_with_typmod(v, *typmod)
                })
            }
            Self::NumericFromFloat64(a) => {
                present!(a, |v| numeric_datum(AnyNumeric::try_from(v)?)?)
            }
            Self::NumericFromInt32(a) => {
                present!(a, |v| numeric_datum(AnyNumeric::from(v))?)
            }
            Self::NumericFromDecimal256 { arr, codec, typmod } => {
                present!(arr, |v| unsafe {
                    codec.decode_datum_with_typmod(v.to_be_bytes(), *typmod)
                })
            }
            Self::List {
                array,
                child,
                buffer,
            } => {
                if unsafe { is_null_unchecked(array, row) } {
                    return Ok(None);
                }
                let offsets = array.value_offsets();
                let start = unsafe { *offsets.get_unchecked(row) } as usize;
                let end = unsafe { *offsets.get_unchecked(row + 1) } as usize;
                let mut buffer = buffer.borrow_mut();
                buffer.reset(end - start);
                for index in start..end {
                    buffer.push(unsafe { child.read_datum_unchecked(index)? });
                }
                unsafe { buffer.form() }
            }
            Self::Struct {
                array,
                children,
                codec,
            } => {
                if unsafe { is_null_unchecked(array, row) } {
                    return Ok(None);
                }
                let mut codec = codec.borrow_mut();
                for (index, child) in children {
                    codec.set(*index, unsafe { child.read_datum_unchecked(row)? });
                }
                unsafe { codec.form() }
            }
            Self::Interval { nulls, parts } => {
                if nulls.as_ref().is_some_and(|nulls| unsafe {
                    !nulls.inner().value_unchecked(row)
                }) {
                    return Ok(None);
                }
                let [month, day, time] = parts
                    .each_ref()
                    .map(|part| unsafe { part.value_unchecked(row) });
                let interval = pg_sys::Interval {
                    month: month as i32,
                    day: day as i32,
                    time,
                };
                let pointer =
                    unsafe { pg_sys::palloc(size_of::<pg_sys::Interval>()) }
                        .cast::<pg_sys::Interval>();
                unsafe { pointer.write(interval) };
                pg_sys::Datum::from(pointer)
            }
        };
        Ok(Some(datum))
    }
}

#[inline]
fn numeric_datum(value: AnyNumeric) -> ArrowConversionResult<pg_sys::Datum> {
    value
        .into_datum()
        .ok_or(ArrowConversionError::InvariantViolated(
            "conversion to NUMERIC returned SQL NULL",
        ))
}
