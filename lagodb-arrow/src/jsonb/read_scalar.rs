//! Read-side leaf binding and JSONB scalar emission, with no per-value Arrow
//! downcasts.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type,
    Time64MicrosecondType, TimestampMicrosecondType, TimestampNanosecondType,
};
use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Decimal128Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int32Array, Int64Array,
    LargeBinaryArray, LargeStringArray, StringArray, Time64MicrosecondArray,
    TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow_schema::DataType;
use lagodb_core::datum::{Decimal128NumericDecoder, JsonbBuilder, JsonbPosition};
use pgrx::pg_sys;
use uuid::Uuid;

use super::schema::JsonbScalarKind;
use crate::error::ArrowConversionResult;
use crate::temporal;

impl JsonbScalarKind {
    /// # Safety
    /// `array` must have the Arrow type this scalar kind was compiled from.
    pub(super) unsafe fn bind_reader(&self, array: &dyn Array) -> ScalarReader {
        match self {
            Self::Bool => ScalarReader::Bool(array.as_boolean().clone()),
            Self::I32 => ScalarReader::I32(array.as_primitive::<Int32Type>().clone()),
            Self::I64 => ScalarReader::I64(array.as_primitive::<Int64Type>().clone()),
            Self::F32 => {
                ScalarReader::F32(array.as_primitive::<Float32Type>().clone())
            }
            Self::F64 => {
                ScalarReader::F64(array.as_primitive::<Float64Type>().clone())
            }
            Self::String => match array.data_type() {
                DataType::Utf8 => {
                    ScalarReader::String(array.as_string::<i32>().clone())
                }
                _ => ScalarReader::LargeString(array.as_string::<i64>().clone()),
            },
            Self::Binary => match array.data_type() {
                DataType::Binary => {
                    ScalarReader::Binary(array.as_binary::<i32>().clone())
                }
                _ => ScalarReader::LargeBinary(array.as_binary::<i64>().clone()),
            },
            Self::FixedBinary(_) => {
                ScalarReader::FixedBinary(array.as_fixed_size_binary().clone())
            }
            Self::Uuid => ScalarReader::Uuid(array.as_fixed_size_binary().clone()),
            Self::Date => {
                ScalarReader::Date(array.as_primitive::<Date32Type>().clone())
            }
            Self::Time => ScalarReader::Time(
                array.as_primitive::<Time64MicrosecondType>().clone(),
            ),
            Self::Timestamp { nanos: false, tz } => ScalarReader::TimestampMicros(
                array.as_primitive::<TimestampMicrosecondType>().clone(),
                *tz,
            ),
            Self::Timestamp { nanos: true, tz } => ScalarReader::TimestampNanos(
                array.as_primitive::<TimestampNanosecondType>().clone(),
                *tz,
            ),
            // A JSONB numeric carries the Arrow column's own typmod.
            Self::Decimal(codec) => ScalarReader::Decimal(
                array.as_primitive::<Decimal128Type>().clone(),
                codec.decoder(codec.typmod()),
            ),
        }
    }
}

pub(super) enum ScalarReader {
    Bool(BooleanArray),
    I32(Int32Array),
    I64(Int64Array),
    F32(Float32Array),
    F64(Float64Array),
    String(StringArray),
    LargeString(LargeStringArray),
    Binary(BinaryArray),
    LargeBinary(LargeBinaryArray),
    FixedBinary(FixedSizeBinaryArray),
    Uuid(FixedSizeBinaryArray),
    Date(Date32Array),
    Time(Time64MicrosecondArray),
    TimestampMicros(TimestampMicrosecondArray, bool),
    TimestampNanos(TimestampNanosecondArray, bool),
    Decimal(Decimal128Array, Decimal128NumericDecoder),
}

impl ScalarReader {
    /// # Safety
    /// `row` is in bounds and non-null, the builder's scalar token is valid,
    /// and a PG backend/current row memory context is active.
    pub(super) unsafe fn append<'a>(
        &'a self,
        row: usize,
        position: JsonbPosition,
        out: &mut JsonbBuilder<'a>,
    ) -> ArrowConversionResult<()> {
        // SAFETY: arrays were bound to concrete types and the parent reader
        // established row/null/token validity. Borrowed strings outlive out.
        unsafe {
            match self {
                Self::Bool(a) => out.boolean(position, a.value_unchecked(row)),
                Self::I32(a) => {
                    out.integer(position, i64::from(a.value_unchecked(row)))
                }
                Self::I64(a) => out.integer(position, a.value_unchecked(row)),
                Self::F32(a) => {
                    out.float(position, f64::from(a.value_unchecked(row)), true)
                }
                Self::F64(a) => out.float(position, a.value_unchecked(row), false),
                Self::String(a) => out.string(position, a.value_unchecked(row))?,
                Self::LargeString(a) => {
                    out.string(position, a.value_unchecked(row))?
                }
                Self::Binary(a) => {
                    out.hex_string(position, a.value_unchecked(row))?
                }
                Self::LargeBinary(a) => {
                    out.hex_string(position, a.value_unchecked(row))?
                }
                Self::FixedBinary(a) => {
                    out.hex_string(position, a.value_unchecked(row))?
                }
                Self::Uuid(a) => {
                    // FixedSizeBinary(16) was established while binding.
                    let bytes = a.value_unchecked(row).try_into().unwrap_unchecked();
                    out.formatted_string(
                        position,
                        format_args!("{}", Uuid::from_bytes(bytes)),
                    )?;
                }
                Self::Decimal(a, decoder) => {
                    let datum = decoder.decode(a.value_unchecked(row));
                    out.numeric(position, datum);
                }
                Self::Date(a) => {
                    let pg_days =
                        temporal::pg_date_from_arrow_days(a.value_unchecked(row))?;
                    out.datetime(
                        position,
                        pg_sys::Datum::from(pg_days),
                        pg_sys::DATEOID,
                    );
                }
                Self::Time(a) => {
                    let micros =
                        temporal::pg_time_micros_from_arrow(a.value_unchecked(row))?;
                    out.datetime(
                        position,
                        pg_sys::Datum::from(micros),
                        pg_sys::TIMEOID,
                    );
                }
                Self::TimestampMicros(a, tz) => {
                    let pg_micros = temporal::pg_timestamp_from_unix_micros(
                        a.value_unchecked(row),
                    )?;
                    let oid = if *tz {
                        pg_sys::TIMESTAMPTZOID
                    } else {
                        pg_sys::TIMESTAMPOID
                    };
                    out.datetime(position, pg_sys::Datum::from(pg_micros), oid);
                }
                Self::TimestampNanos(a, tz) => {
                    out.timestamp_nanos(position, a.value_unchecked(row), *tz)?;
                }
            }
        }
        Ok(())
    }
}
