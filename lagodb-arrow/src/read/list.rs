//! Direct-`Datum` native primitive and string list readers.

use std::cell::RefCell;
use std::rc::Rc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int16Type, Int32Type, Int64Type};
use arrow_array::{
    Array, BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, LargeStringArray, ListArray, StringArray,
};
use arrow_schema::DataType;
use lagodb_core::datum::{
    ArrayDatumBuffer, ArrayDatumLayout, BoundColumnDatumCodec, ColumnDatumTarget,
};
use pgrx::pg_sys;

use super::binding::NativeListElementKind;
use super::scalar::{
    ValidatedJsonInput, copy_prevalidated_json_text, is_null_unchecked,
};
use crate::ArrowConversionResult;

pub(super) struct NativeListRead {
    kind: NativeListReadKind,
    buffer: Rc<RefCell<ArrayDatumBuffer>>,
}

enum NativeListReadKind {
    Bool,
    Int16,
    Int32AsInt2,
    Int32,
    Int64,
    Float32,
    Float64,
    Text(BoundColumnDatumCodec),
    Name(BoundColumnDatumCodec),
    ValidatedJson(ValidatedJsonInput),
    PrevalidatedJson,
}

impl NativeListRead {
    pub(super) fn new(
        element: NativeListElementKind,
        element_oid: pg_sys::Oid,
    ) -> ArrowConversionResult<Self> {
        let kind = match element {
            NativeListElementKind::Bool => NativeListReadKind::Bool,
            NativeListElementKind::Int16 => NativeListReadKind::Int16,
            NativeListElementKind::Int32AsInt2 => NativeListReadKind::Int32AsInt2,
            NativeListElementKind::Int32 => NativeListReadKind::Int32,
            NativeListElementKind::Int64 => NativeListReadKind::Int64,
            NativeListElementKind::Float32 => NativeListReadKind::Float32,
            NativeListElementKind::Float64 => NativeListReadKind::Float64,
            NativeListElementKind::Text => {
                NativeListReadKind::Text(BoundColumnDatumCodec::bind(
                    ColumnDatumTarget::from_oid(element_oid),
                )?)
            }
            NativeListElementKind::Name => {
                NativeListReadKind::Name(BoundColumnDatumCodec::bind(
                    ColumnDatumTarget::from_oid(element_oid),
                )?)
            }
            NativeListElementKind::ValidatedJsonText => {
                NativeListReadKind::ValidatedJson(ValidatedJsonInput::bind(
                    element_oid,
                ))
            }
            NativeListElementKind::PrevalidatedJsonText => {
                NativeListReadKind::PrevalidatedJson
            }
        };
        let layout = ArrayDatumLayout::bind(element_oid);
        Ok(Self {
            kind,
            buffer: Rc::new(RefCell::new(ArrayDatumBuffer::new(layout))),
        })
    }

    /// # Safety
    /// `array` must be a `ListArray` whose element type matches the binding.
    pub(super) unsafe fn bind(&self, array: &dyn Array) -> NativeListReader {
        let array = array.as_list::<i32>();
        let values = array.values().as_ref();
        let is_large_str = matches!(values.data_type(), DataType::LargeUtf8);
        let values = match &self.kind {
            NativeListReadKind::Bool => {
                BoundListValues::Bool(values.as_boolean().clone())
            }
            NativeListReadKind::Int16 => {
                BoundListValues::Int16(values.as_primitive::<Int16Type>().clone())
            }
            NativeListReadKind::Int32AsInt2 => BoundListValues::Int32AsInt2(
                values.as_primitive::<Int32Type>().clone(),
            ),
            NativeListReadKind::Int32 => {
                BoundListValues::Int32(values.as_primitive::<Int32Type>().clone())
            }
            NativeListReadKind::Int64 => {
                BoundListValues::Int64(values.as_primitive::<Int64Type>().clone())
            }
            NativeListReadKind::Float32 => {
                BoundListValues::Float32(values.as_primitive::<Float32Type>().clone())
            }
            NativeListReadKind::Float64 => {
                BoundListValues::Float64(values.as_primitive::<Float64Type>().clone())
            }
            NativeListReadKind::Text(codec) if is_large_str => {
                BoundListValues::LargeText(values.as_string::<i64>().clone(), *codec)
            }
            NativeListReadKind::Text(codec) => {
                BoundListValues::Text(values.as_string::<i32>().clone(), *codec)
            }
            NativeListReadKind::Name(codec) if is_large_str => {
                BoundListValues::LargeName(values.as_string::<i64>().clone(), *codec)
            }
            NativeListReadKind::Name(codec) => {
                BoundListValues::Name(values.as_string::<i32>().clone(), *codec)
            }
            NativeListReadKind::ValidatedJson(input) if is_large_str => {
                BoundListValues::ValidatedLargeJson(
                    values.as_string::<i64>().clone(),
                    input.clone(),
                )
            }
            NativeListReadKind::ValidatedJson(input) => {
                BoundListValues::ValidatedJson(
                    values.as_string::<i32>().clone(),
                    input.clone(),
                )
            }
            NativeListReadKind::PrevalidatedJson if is_large_str => {
                BoundListValues::PrevalidatedLargeJson(
                    values.as_string::<i64>().clone(),
                )
            }
            NativeListReadKind::PrevalidatedJson => {
                BoundListValues::PrevalidatedJson(values.as_string::<i32>().clone())
            }
        };
        NativeListReader {
            array: array.clone(),
            values,
            buffer: Rc::clone(&self.buffer),
        }
    }
}

enum BoundListValues {
    Bool(BooleanArray),
    Int16(Int16Array),
    Int32AsInt2(Int32Array),
    Int32(Int32Array),
    Int64(Int64Array),
    Float32(Float32Array),
    Float64(Float64Array),
    Text(StringArray, BoundColumnDatumCodec),
    LargeText(LargeStringArray, BoundColumnDatumCodec),
    Name(StringArray, BoundColumnDatumCodec),
    LargeName(LargeStringArray, BoundColumnDatumCodec),
    ValidatedJson(StringArray, ValidatedJsonInput),
    ValidatedLargeJson(LargeStringArray, ValidatedJsonInput),
    PrevalidatedJson(StringArray),
    PrevalidatedLargeJson(LargeStringArray),
}

pub(super) struct NativeListReader {
    array: ListArray,
    values: BoundListValues,
    buffer: Rc<RefCell<ArrayDatumBuffer>>,
}

impl NativeListReader {
    /// # Safety
    /// `row` is within the bound batch and its destination PG memory context is
    /// active.
    pub(super) unsafe fn read_datum(
        &self,
        row: usize,
    ) -> ArrowConversionResult<Option<pg_sys::Datum>> {
        if unsafe { is_null_unchecked(&self.array, row) } {
            return Ok(None);
        }
        let offsets = self.array.value_offsets();
        let start = unsafe { *offsets.get_unchecked(row) } as usize;
        let end = unsafe { *offsets.get_unchecked(row + 1) } as usize;
        let mut buffer = self.buffer.borrow_mut();
        buffer.reset(end - start);
        unsafe { self.values.append_to(start, end, &mut buffer) }?;
        Ok(Some(unsafe { buffer.form() }))
    }
}

impl BoundListValues {
    unsafe fn append_to(
        &self,
        start: usize,
        end: usize,
        buffer: &mut ArrayDatumBuffer,
    ) -> ArrowConversionResult<()> {
        macro_rules! push_infallible {
            ($array:expr, |$v:ident| $datum:expr) => {{
                for index in start..end {
                    let datum = if unsafe { is_null_unchecked($array, index) } {
                        None
                    } else {
                        let $v = unsafe { $array.value_unchecked(index) };
                        Some($datum)
                    };
                    buffer.push(datum);
                }
            }};
        }
        macro_rules! push_fallible {
            ($array:expr, |$v:ident| $datum:expr) => {{
                for index in start..end {
                    let datum = if unsafe { is_null_unchecked($array, index) } {
                        None
                    } else {
                        let $v = unsafe { $array.value_unchecked(index) };
                        Some($datum?)
                    };
                    buffer.push(datum);
                }
            }};
        }

        match self {
            Self::Bool(a) => push_infallible!(a, |v| pg_sys::Datum::from(v)),
            Self::Int16(a) => push_infallible!(a, |v| pg_sys::Datum::from(v)),
            Self::Int32AsInt2(a) => {
                push_infallible!(a, |v| pg_sys::Datum::from(v as i16))
            }
            Self::Int32(a) => push_infallible!(a, |v| pg_sys::Datum::from(v)),
            Self::Int64(a) => push_infallible!(a, |v| pg_sys::Datum::from(v)),
            Self::Float32(a) => {
                push_infallible!(a, |v| pg_sys::Datum::from(v.to_bits()))
            }
            Self::Float64(a) => {
                push_infallible!(a, |v| pg_sys::Datum::from(v.to_bits()))
            }
            Self::Text(a, codec) => push_fallible!(a, |v| unsafe {
                codec.text_datum_from_str_unchecked(v)
            }),
            Self::LargeText(a, codec) => push_fallible!(a, |v| unsafe {
                codec.text_datum_from_str_unchecked(v)
            }),
            Self::Name(a, codec) => push_fallible!(a, |v| unsafe {
                codec.name_datum_from_str_unchecked(v)
            }),
            Self::LargeName(a, codec) => push_fallible!(a, |v| unsafe {
                codec.name_datum_from_str_unchecked(v)
            }),
            Self::ValidatedJson(a, input) => {
                push_fallible!(a, |v| unsafe { input.decode(v) })
            }
            Self::ValidatedLargeJson(a, input) => {
                push_fallible!(a, |v| unsafe { input.decode(v) })
            }
            Self::PrevalidatedJson(a) => {
                push_fallible!(a, |v| unsafe { copy_prevalidated_json_text(v) })
            }
            Self::PrevalidatedLargeJson(a) => {
                push_fallible!(a, |v| unsafe { copy_prevalidated_json_text(v) })
            }
        }
        Ok(())
    }
}
