//! Monomorphized writers for flat one-dimensional PostgreSQL arrays.
//!
//! Element layout and physical Arrow builder (`Utf8` vs `LargeUtf8`, `Int16` vs
//! `Int32`) are bound once at binding construction so per-element loops contain
//! no type dispatch.

use std::ffi::CStr;
use std::marker::PhantomData;
use std::mem::{self, size_of};
use std::str;
use std::sync::Arc;

use arrow_array::builder::{
    ArrayBuilder, BooleanBuilder, Float32Builder, Float64Builder, Int16Builder,
    Int32Builder, Int64Builder, LargeStringBuilder, StringBuilder,
};
use arrow_array::{ArrayRef, ListArray};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer};
use arrow_schema::FieldRef;
use lagodb_core::datum::{ArrayDatumIter, ArrayDatumLayout};
use pgrx::pg_sys;
use pgrx::varlena::text_to_rust_str_unchecked;

use crate::error::{ArrowConversionError, ArrowConversionResult};

pub(super) trait BoundListElement {
    type Values: ArrayBuilder;

    fn new_values(capacity: usize) -> Self::Values;
    fn clear_values(values: &mut Self::Values);

    /// # Safety
    /// `array` must contain elements matching this bound element strategy, and
    /// string implementations require the bound `PG_UTF8` server encoding.
    unsafe fn append_values(
        values: &mut Self::Values,
        array: &mut ArrayDatumIter,
    ) -> usize;
}

macro_rules! primitive_list_element {
    ($marker:ident, $builder:ty, $width:expr, $map:expr) => {
        pub(super) struct $marker;

        impl BoundListElement for $marker {
            type Values = $builder;

            fn new_values(capacity: usize) -> Self::Values {
                <$builder>::with_capacity(capacity)
            }

            fn clear_values(values: &mut Self::Values) {
                values.finish();
            }

            unsafe fn append_values(
                values: &mut Self::Values,
                array: &mut ArrayDatumIter,
            ) -> usize {
                let start = values.len();
                for value in array {
                    values.append_option(value.map($map));
                }
                (values.len() - start) * $width
            }
        }
    };
}

primitive_list_element!(
    BoolArrayElement,
    BooleanBuilder,
    size_of::<bool>(),
    |value: pg_sys::Datum| value.value() != 0
);
primitive_list_element!(
    Int16ArrayElement,
    Int16Builder,
    size_of::<i16>(),
    |value: pg_sys::Datum| value.value() as i16
);
primitive_list_element!(
    Int2AsInt32ArrayElement,
    Int32Builder,
    size_of::<i32>(),
    |value: pg_sys::Datum| i32::from(value.value() as i16)
);
primitive_list_element!(
    Int32ArrayElement,
    Int32Builder,
    size_of::<i32>(),
    |value: pg_sys::Datum| value.value() as i32
);
primitive_list_element!(
    Int64ArrayElement,
    Int64Builder,
    size_of::<i64>(),
    |value: pg_sys::Datum| value.value() as i64
);
primitive_list_element!(
    Float32ArrayElement,
    Float32Builder,
    size_of::<f32>(),
    |value: pg_sys::Datum| f32::from_bits(value.value() as u32)
);
primitive_list_element!(
    Float64ArrayElement,
    Float64Builder,
    size_of::<f64>(),
    |value: pg_sys::Datum| f64::from_bits(value.value() as u64)
);

pub(super) trait StringValuesBuilder: ArrayBuilder {
    fn with_item_capacity(capacity: usize) -> Self;
    fn values_len(&self) -> usize;
    fn append_str(&mut self, value: &str);
    fn append_null_str(&mut self);
    fn reset_values(&mut self);
    const OFFSET_BYTES: usize;
}

impl StringValuesBuilder for StringBuilder {
    fn with_item_capacity(capacity: usize) -> Self {
        Self::with_capacity(capacity, capacity * 16)
    }

    fn values_len(&self) -> usize {
        self.values_slice().len()
    }

    #[inline]
    fn append_str(&mut self, value: &str) {
        self.append_value(value);
    }

    #[inline]
    fn append_null_str(&mut self) {
        self.append_null();
    }

    fn reset_values(&mut self) {
        self.finish();
    }

    const OFFSET_BYTES: usize = size_of::<i32>();
}

impl StringValuesBuilder for LargeStringBuilder {
    fn with_item_capacity(capacity: usize) -> Self {
        Self::with_capacity(capacity, capacity * 16)
    }

    fn values_len(&self) -> usize {
        self.values_slice().len()
    }

    #[inline]
    fn append_str(&mut self, value: &str) {
        self.append_value(value);
    }

    #[inline]
    fn append_null_str(&mut self) {
        self.append_null();
    }

    fn reset_values(&mut self) {
        self.finish();
    }

    const OFFSET_BYTES: usize = size_of::<i64>();
}

/// Shared flat-varlena UTF-8 element strategy for `text[]`, `varchar[]`,
/// `bpchar[]`, and `json[]`.
pub(super) struct VarlenaStringElement<B>(PhantomData<fn() -> B>);

impl<B: StringValuesBuilder> BoundListElement for VarlenaStringElement<B> {
    type Values = B;

    fn new_values(capacity: usize) -> Self::Values {
        B::with_item_capacity(capacity)
    }

    fn clear_values(values: &mut Self::Values) {
        values.reset_values();
    }

    unsafe fn append_values(
        values: &mut Self::Values,
        array: &mut ArrayDatumIter,
    ) -> usize {
        let start_len = values.len();
        let start_data_len = values.values_len();
        for value in array {
            match value {
                Some(datum) => {
                    let text =
                        unsafe { text_to_rust_str_unchecked(datum.cast_mut_ptr()) };
                    values.append_str(text);
                }
                None => values.append_null_str(),
            }
        }
        let added_elements = values.len() - start_len;
        let added_data_bytes = values.values_len() - start_data_len;
        added_data_bytes + added_elements * (B::OFFSET_BYTES + size_of::<u8>())
    }
}

/// Fixed-width `NameData` C-string element strategy for `name[]`.
pub(super) struct NameStringElement<B>(PhantomData<fn() -> B>);

impl<B: StringValuesBuilder> BoundListElement for NameStringElement<B> {
    type Values = B;

    fn new_values(capacity: usize) -> Self::Values {
        B::with_item_capacity(capacity)
    }

    fn clear_values(values: &mut Self::Values) {
        values.reset_values();
    }

    unsafe fn append_values(
        values: &mut Self::Values,
        array: &mut ArrayDatumIter,
    ) -> usize {
        let start_len = values.len();
        let start_data_len = values.values_len();
        for value in array {
            match value {
                Some(datum) => {
                    let text = unsafe {
                        str::from_utf8_unchecked(
                            CStr::from_ptr(datum.cast_mut_ptr()).to_bytes(),
                        )
                    };
                    values.append_str(text);
                }
                None => values.append_null_str(),
            }
        }
        let added_elements = values.len() - start_len;
        let added_data_bytes = values.values_len() - start_data_len;
        added_data_bytes + added_elements * (B::OFFSET_BYTES + size_of::<u8>())
    }
}

pub(super) struct BoundListWriter<E: BoundListElement> {
    values: E::Values,
    offsets: Vec<i32>,
    nulls: NullBufferBuilder,
    field: FieldRef,
    layout: ArrayDatumLayout,
    _element: PhantomData<fn() -> E>,
}

impl<E: BoundListElement> BoundListWriter<E> {
    pub(super) fn with_capacity(
        capacity: usize,
        field: FieldRef,
        layout: ArrayDatumLayout,
    ) -> Self {
        let mut offsets = Vec::with_capacity(capacity + 1);
        offsets.push(0);
        Self {
            values: E::new_values(capacity),
            offsets,
            nulls: NullBufferBuilder::new(capacity),
            field,
            layout,
            _element: PhantomData,
        }
    }

    /// # Safety
    /// `raw` must be a valid, non-NULL PostgreSQL array datum matching `layout`
    /// and `E`, and `PG_UTF8` must hold for string elements.
    pub(super) unsafe fn append(
        &mut self,
        raw: pg_sys::Datum,
    ) -> ArrowConversionResult<usize> {
        let mut array = unsafe { self.layout.values(raw) };
        if !array.is_linear() {
            return Err(ArrowConversionError::unsupported_feature(
                "Arrow lists require one-dimensional PostgreSQL arrays with lower bound 1",
            ));
        }
        let estimated_bytes =
            unsafe { E::append_values(&mut self.values, &mut array) };
        let offset = i32::try_from(self.values.len()).map_err(|_| {
            ArrowConversionError::data_exception("Arrow list offset exceeds i32")
        })?;
        self.offsets.push(offset);
        self.nulls.append_non_null();
        Ok(estimated_bytes)
    }

    pub(super) fn append_null(&mut self) {
        self.offsets
            .push(*self.offsets.last().expect("list starts at zero"));
        self.nulls.append_null();
    }

    pub(super) fn finish(&mut self) -> ArrowConversionResult<ArrayRef> {
        let values = self.values.finish();
        let nulls = self.nulls.finish();
        let offsets = mem::replace(&mut self.offsets, vec![0]);
        let offsets = unsafe { OffsetBuffer::new_unchecked(offsets.into()) };
        Ok(Arc::new(ListArray::try_new(
            Arc::clone(&self.field),
            offsets,
            values,
            nulls,
        )?))
    }

    pub(super) fn clear(&mut self) {
        E::clear_values(&mut self.values);
        self.nulls.finish();
        self.offsets.truncate(1);
    }

    pub(super) fn len(&self) -> usize {
        self.nulls.len()
    }
}

pub(super) type BoundBoolListWriter = BoundListWriter<BoolArrayElement>;
pub(super) type BoundInt16ListWriter = BoundListWriter<Int16ArrayElement>;
pub(super) type BoundInt2AsInt32ListWriter = BoundListWriter<Int2AsInt32ArrayElement>;
pub(super) type BoundInt32ListWriter = BoundListWriter<Int32ArrayElement>;
pub(super) type BoundInt64ListWriter = BoundListWriter<Int64ArrayElement>;
pub(super) type BoundFloat32ListWriter = BoundListWriter<Float32ArrayElement>;
pub(super) type BoundFloat64ListWriter = BoundListWriter<Float64ArrayElement>;
pub(super) type BoundVarlenaUtf8ListWriter =
    BoundListWriter<VarlenaStringElement<StringBuilder>>;
pub(super) type BoundVarlenaLargeUtf8ListWriter =
    BoundListWriter<VarlenaStringElement<LargeStringBuilder>>;
pub(super) type BoundNameUtf8ListWriter =
    BoundListWriter<NameStringElement<StringBuilder>>;
pub(super) type BoundNameLargeUtf8ListWriter =
    BoundListWriter<NameStringElement<LargeStringBuilder>>;
