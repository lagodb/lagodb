//! Scalar Arrow column writers preserving exact physical `DataType` metadata.

use std::ffi::CStr;
use std::mem::size_of;
use std::slice;
use std::str;
use std::sync::Arc;

use arrow_array::builder::{
    ArrayBuilder, BinaryBuilder, BooleanBuilder, Decimal128Builder,
    FixedSizeBinaryBuilder, LargeBinaryBuilder, LargeStringBuilder, PrimitiveBuilder,
    StringBuilder, StringViewBuilder,
};
use arrow_array::types::{
    ArrowTimestampType, TimestampMicrosecondType, TimestampNanosecondType,
};
use arrow_array::{ArrayRef, ArrowPrimitiveType};
use arrow_schema::DataType;
use lagodb_core::datum::{
    Decimal128NumericCodec, PackedDetoastedVarlena, PgTextIo, PgType,
};
use pgrx::pg_sys;

use crate::error::{ArrowConversionError, ArrowConversionResult};
use crate::temporal::{unix_micros_from_timestamp, unix_nanos_from_timestamp};

const UUID_LEN: usize = 16;

pub(super) struct BoolColumnWriter {
    builder: BooleanBuilder,
}

impl BoolColumnWriter {
    pub(super) fn with_capacity(capacity: usize) -> Self {
        Self {
            builder: BooleanBuilder::with_capacity(capacity),
        }
    }

    #[inline]
    pub(super) fn append_value(&mut self, value: bool) -> usize {
        self.builder.append_value(value);
        size_of::<bool>()
    }

    pub(super) fn append_null(&mut self) {
        self.builder.append_null();
    }

    pub(super) fn finish(&mut self) -> ArrayRef {
        Arc::new(self.builder.finish())
    }

    pub(super) fn clear(&mut self) {
        self.builder.finish();
    }

    pub(super) fn len(&self) -> usize {
        self.builder.len()
    }
}

pub(super) struct PrimitiveColumnWriter<T: ArrowPrimitiveType> {
    builder: PrimitiveBuilder<T>,
}

impl<T: ArrowPrimitiveType> PrimitiveColumnWriter<T> {
    pub(super) fn with_capacity(capacity: usize) -> Self {
        Self {
            builder: PrimitiveBuilder::<T>::with_capacity(capacity),
        }
    }

    #[inline]
    pub(super) fn append_value(&mut self, value: T::Native) -> usize {
        self.builder.append_value(value);
        size_of::<T::Native>()
    }

    pub(super) fn append_null(&mut self) {
        self.builder.append_null();
    }

    pub(super) fn finish(&mut self) -> ArrayRef {
        Arc::new(self.builder.finish())
    }

    pub(super) fn clear(&mut self) {
        self.builder.finish();
    }

    pub(super) fn len(&self) -> usize {
        self.builder.len()
    }
}

/// Arrow's string layouts, as the target schema fixes one for its column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StringLayout {
    Utf8,
    LargeUtf8,
    Utf8View,
}

impl StringLayout {
    pub(super) const fn of(data_type: &DataType) -> Option<Self> {
        match data_type {
            DataType::Utf8 => Some(Self::Utf8),
            DataType::LargeUtf8 => Some(Self::LargeUtf8),
            DataType::Utf8View => Some(Self::Utf8View),
            _ => None,
        }
    }
}

/// UTF-8 Arrow builder of the target schema's [`StringLayout`].
pub(super) enum StringColumnWriter {
    Utf8(StringBuilder),
    LargeUtf8(LargeStringBuilder),
    Utf8View(StringViewBuilder),
}

impl StringColumnWriter {
    pub(super) fn with_capacity(layout: StringLayout, capacity: usize) -> Self {
        match layout {
            StringLayout::Utf8 => {
                Self::Utf8(StringBuilder::with_capacity(capacity, 1024))
            }
            StringLayout::LargeUtf8 => {
                Self::LargeUtf8(LargeStringBuilder::with_capacity(capacity, 1024))
            }
            StringLayout::Utf8View => {
                Self::Utf8View(StringViewBuilder::with_capacity(capacity))
            }
        }
    }

    #[inline]
    pub(super) fn append_str(&mut self, value: &str) -> usize {
        match self {
            Self::Utf8(builder) => builder.append_value(value),
            Self::LargeUtf8(builder) => builder.append_value(value),
            Self::Utf8View(builder) => builder.append_value(value),
        }
        value.len()
    }

    /// # Safety
    /// `datum` must be a valid, non-NULL text-family varlena Datum and the
    /// bound `PG_UTF8` server-encoding invariant must hold.
    pub(super) unsafe fn append_text(&mut self, datum: pg_sys::Datum) -> usize {
        let guard = unsafe { PackedDetoastedVarlena::from_datum(datum) };
        let value = unsafe { str::from_utf8_unchecked(guard.bytes()) };
        self.append_str(value)
    }

    /// # Safety
    /// `datum` must point to a valid, non-NULL PostgreSQL `NameData` and the
    /// bound `PG_UTF8` server-encoding invariant must hold.
    pub(super) unsafe fn append_name(&mut self, datum: pg_sys::Datum) -> usize {
        let bytes = unsafe {
            let name_ptr = datum.cast_mut_ptr::<pg_sys::NameData>();
            CStr::from_ptr((*name_ptr).data.as_ptr()).to_bytes()
        };
        let value = unsafe { str::from_utf8_unchecked(bytes) };
        self.append_str(value)
    }

    pub(super) fn append_null(&mut self) {
        match self {
            Self::Utf8(builder) => builder.append_null(),
            Self::LargeUtf8(builder) => builder.append_null(),
            Self::Utf8View(builder) => builder.append_null(),
        }
    }

    pub(super) fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Utf8(builder) => Arc::new(builder.finish()),
            Self::LargeUtf8(builder) => Arc::new(builder.finish()),
            Self::Utf8View(builder) => Arc::new(builder.finish()),
        }
    }

    pub(super) fn clear(&mut self) {
        match self {
            Self::Utf8(builder) => {
                builder.finish();
            }
            Self::LargeUtf8(builder) => {
                builder.finish();
            }
            Self::Utf8View(builder) => {
                builder.finish();
            }
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Utf8(builder) => builder.len(),
            Self::LargeUtf8(builder) => builder.len(),
            Self::Utf8View(builder) => builder.len(),
        }
    }
}

pub(super) struct TextIoColumnWriter {
    io: PgTextIo,
    builder: StringColumnWriter,
}

impl TextIoColumnWriter {
    pub(super) fn with_capacity(
        ty: PgType,
        layout: StringLayout,
        capacity: usize,
    ) -> Self {
        Self {
            io: PgTextIo::bind(ty),
            builder: StringColumnWriter::with_capacity(layout, capacity),
        }
    }

    /// # Safety
    /// `datum` must be valid for the bound PostgreSQL type and a backend memory
    /// context must be active.
    pub(super) unsafe fn append(&mut self, datum: pg_sys::Datum) -> usize {
        let builder = &mut self.builder;
        unsafe { self.io.with_output(datum, |text| builder.append_str(text)) }
    }

    pub(super) fn append_null(&mut self) {
        self.builder.append_null();
    }

    pub(super) fn finish(&mut self) -> ArrayRef {
        self.builder.finish()
    }

    pub(super) fn clear(&mut self) {
        self.builder.clear();
    }

    pub(super) fn len(&self) -> usize {
        self.builder.len()
    }
}

pub(super) enum BinaryColumnWriter {
    Binary(BinaryBuilder),
    LargeBinary(LargeBinaryBuilder),
}

impl BinaryColumnWriter {
    pub(super) fn with_capacity(large: bool, capacity: usize) -> Self {
        if large {
            Self::LargeBinary(LargeBinaryBuilder::with_capacity(capacity, 1024))
        } else {
            Self::Binary(BinaryBuilder::with_capacity(capacity, 1024))
        }
    }

    #[inline]
    pub(super) fn append_bytes(&mut self, bytes: &[u8]) -> usize {
        match self {
            Self::Binary(builder) => builder.append_value(bytes),
            Self::LargeBinary(builder) => builder.append_value(bytes),
        }
        bytes.len()
    }

    /// # Safety
    /// `datum` must be a valid, non-NULL PostgreSQL `bytea` varlena Datum.
    pub(super) unsafe fn append_bytea(&mut self, datum: pg_sys::Datum) -> usize {
        let guard = unsafe { PackedDetoastedVarlena::from_datum(datum) };
        self.append_bytes(guard.bytes())
    }

    pub(super) fn append_null(&mut self) {
        match self {
            Self::Binary(builder) => builder.append_null(),
            Self::LargeBinary(builder) => builder.append_null(),
        }
    }

    pub(super) fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Binary(builder) => Arc::new(builder.finish()),
            Self::LargeBinary(builder) => Arc::new(builder.finish()),
        }
    }

    pub(super) fn clear(&mut self) {
        match self {
            Self::Binary(builder) => {
                builder.finish();
            }
            Self::LargeBinary(builder) => {
                builder.finish();
            }
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Binary(builder) => builder.len(),
            Self::LargeBinary(builder) => builder.len(),
        }
    }
}

pub(super) struct FixedBinaryColumnWriter {
    builder: FixedSizeBinaryBuilder,
    len: usize,
}

impl FixedBinaryColumnWriter {
    pub(super) fn with_capacity(capacity: usize, len: usize) -> Self {
        Self {
            builder: FixedSizeBinaryBuilder::with_capacity(capacity, len as i32),
            len,
        }
    }

    /// # Safety
    /// `datum` must be a valid, non-NULL PostgreSQL `bytea` varlena Datum.
    pub(super) unsafe fn append_bytea(
        &mut self,
        datum: pg_sys::Datum,
    ) -> ArrowConversionResult<usize> {
        let guard = unsafe { PackedDetoastedVarlena::from_datum(datum) };
        let bytes = guard.bytes();
        // The builder checks the width; a length mismatch is its only error.
        self.builder.append_value(bytes).map_err(|_| {
            ArrowConversionError::FixedBinaryLength {
                actual: bytes.len(),
                expected: self.len,
            }
        })?;
        Ok(bytes.len())
    }

    pub(super) fn append_null(&mut self) {
        self.builder.append_null();
    }

    pub(super) fn finish(&mut self) -> ArrayRef {
        Arc::new(self.builder.finish())
    }

    pub(super) fn clear(&mut self) {
        self.builder.finish();
    }

    pub(super) fn len(&self) -> usize {
        self.builder.len()
    }
}

pub(super) struct UuidColumnWriter {
    builder: FixedSizeBinaryBuilder,
}

impl UuidColumnWriter {
    pub(super) fn with_capacity(capacity: usize) -> Self {
        Self {
            builder: FixedSizeBinaryBuilder::with_capacity(capacity, UUID_LEN as i32),
        }
    }

    /// # Safety
    /// `datum` must be a valid, non-NULL PostgreSQL `uuid` Datum.
    pub(super) unsafe fn append_uuid(
        &mut self,
        datum: pg_sys::Datum,
    ) -> ArrowConversionResult<usize> {
        let bytes =
            unsafe { slice::from_raw_parts(datum.cast_mut_ptr::<u8>(), UUID_LEN) };
        self.builder.append_value(bytes)?;
        Ok(UUID_LEN)
    }

    pub(super) fn append_null(&mut self) {
        self.builder.append_null();
    }

    pub(super) fn finish(&mut self) -> ArrayRef {
        Arc::new(self.builder.finish())
    }

    pub(super) fn clear(&mut self) {
        self.builder.finish();
    }

    pub(super) fn len(&self) -> usize {
        self.builder.len()
    }
}

pub(super) struct Decimal128ColumnWriter {
    builder: Decimal128Builder,
    codec: Decimal128NumericCodec,
}

impl Decimal128ColumnWriter {
    pub(super) fn with_capacity(
        capacity: usize,
        codec: Decimal128NumericCodec,
    ) -> ArrowConversionResult<Self> {
        let builder = Decimal128Builder::with_capacity(capacity)
            .with_precision_and_scale(codec.precision() as u8, codec.scale() as i8)?;
        Ok(Self { builder, codec })
    }

    /// # Safety
    /// `datum` must be a valid, non-NULL PostgreSQL `numeric` Datum.
    pub(super) unsafe fn append_numeric(
        &mut self,
        datum: pg_sys::Datum,
    ) -> ArrowConversionResult<usize> {
        let scaled = unsafe { self.codec.encode_bound_datum(datum) }?;
        self.builder.append_value(scaled);
        Ok(size_of::<i128>())
    }

    pub(super) fn append_null(&mut self) {
        self.builder.append_null();
    }

    pub(super) fn finish(&mut self) -> ArrayRef {
        Arc::new(self.builder.finish())
    }

    pub(super) fn clear(&mut self) {
        self.builder.finish();
    }

    pub(super) fn len(&self) -> usize {
        self.builder.len()
    }
}

pub(super) trait TimestampUnit {
    type Arrow: ArrowTimestampType;

    fn from_pg_micros(pg_micros: i64) -> ArrowConversionResult<i64>;
}

pub(super) struct Micros;

impl TimestampUnit for Micros {
    type Arrow = TimestampMicrosecondType;

    #[inline]
    fn from_pg_micros(pg_micros: i64) -> ArrowConversionResult<i64> {
        unix_micros_from_timestamp(pg_micros)
    }
}

pub(super) struct Nanos;

impl TimestampUnit for Nanos {
    type Arrow = TimestampNanosecondType;

    #[inline]
    fn from_pg_micros(pg_micros: i64) -> ArrowConversionResult<i64> {
        unix_nanos_from_timestamp(pg_micros)
    }
}

pub(super) struct TimestampColumnWriter<U: TimestampUnit> {
    builder: PrimitiveBuilder<U::Arrow>,
}

impl<U: TimestampUnit> TimestampColumnWriter<U> {
    pub(super) fn with_capacity(capacity: usize, data_type: DataType) -> Self {
        Self {
            builder: PrimitiveBuilder::<U::Arrow>::with_capacity(capacity)
                .with_data_type(data_type),
        }
    }

    /// # Safety
    /// `datum` must be a valid, non-NULL PostgreSQL `timestamp` or
    /// `timestamptz` Datum.
    #[inline]
    pub(super) unsafe fn append(
        &mut self,
        datum: pg_sys::Datum,
    ) -> ArrowConversionResult<usize> {
        let pg_micros = datum.value() as i64;
        self.builder.append_value(U::from_pg_micros(pg_micros)?);
        Ok(size_of::<i64>())
    }

    pub(super) fn append_null(&mut self) {
        self.builder.append_null();
    }

    pub(super) fn finish(&mut self) -> ArrayRef {
        Arc::new(self.builder.finish())
    }

    pub(super) fn clear(&mut self) {
        self.builder.finish();
    }

    pub(super) fn len(&self) -> usize {
        self.builder.len()
    }
}
