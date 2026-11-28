//! Batch-bound nested traversal. Only the requested row/column is materialized.

use std::sync::Arc;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_buffer::{NullBuffer, OffsetBuffer};
use lagodb_core::datum::{JsonbBuilder, JsonbPosition};
use pgrx::pg_sys;

use super::JsonbReadBinding;
use super::read_scalar::ScalarReader;
use super::schema::{JsonbLayout, JsonbLayoutNode};
use crate::ArrowConversionResult;

pub(crate) struct JsonbArrayReader {
    nulls: Option<NullBuffer>,
    value: BoundValue,
}

enum BoundValue {
    Scalar(ScalarReader),
    Struct(Box<[(Arc<str>, JsonbArrayReader)]>),
    List {
        offsets: OffsetBuffer<i32>,
        element: Box<JsonbArrayReader>,
    },
    Map {
        offsets: OffsetBuffer<i32>,
        key: Box<JsonbArrayReader>,
        value: Box<JsonbArrayReader>,
        object: bool,
    },
}

impl JsonbArrayReader {
    /// # Safety
    /// `array` must have the Arrow type `binding` was compiled from, for the
    /// complete tree, as established by the producer's fixed projection schema.
    pub(crate) unsafe fn bind_unchecked(
        binding: &JsonbReadBinding,
        array: &dyn Array,
    ) -> Self {
        unsafe { Self::bind_layout_unchecked(binding.layout(), array) }
    }

    unsafe fn bind_layout_unchecked(layout: &JsonbLayout, array: &dyn Array) -> Self {
        let value = match &layout.node {
            // SAFETY: the parent contract includes this leaf's type.
            JsonbLayoutNode::Scalar(kind) => {
                BoundValue::Scalar(unsafe { kind.bind_reader(array) })
            }
            JsonbLayoutNode::Struct(fields) => {
                let array = array.as_struct();
                let fields = fields
                    .iter()
                    .zip(array.columns())
                    .map(|(field, column)| {
                        (
                            Arc::clone(&field.name),
                            // SAFETY: the parent contract includes field order
                            // and all child types.
                            unsafe {
                                Self::bind_layout_unchecked(
                                    &field.value,
                                    column.as_ref(),
                                )
                            },
                        )
                    })
                    .collect();
                BoundValue::Struct(fields)
            }
            JsonbLayoutNode::List(element) => {
                let array = array.as_list::<i32>();
                BoundValue::List {
                    offsets: array.offsets().clone(),
                    // SAFETY: the parent contract includes the element type.
                    element: Box::new(unsafe {
                        Self::bind_layout_unchecked(element, array.values().as_ref())
                    }),
                }
            }
            JsonbLayoutNode::Map { key, value, object } => {
                let array = array.as_map();
                BoundValue::Map {
                    offsets: array.offsets().clone(),
                    // SAFETY: the map contract includes key and value types.
                    key: Box::new(unsafe {
                        Self::bind_layout_unchecked(key, array.keys().as_ref())
                    }),
                    // SAFETY: the map contract includes key and value types.
                    value: Box::new(unsafe {
                        Self::bind_layout_unchecked(value, array.values().as_ref())
                    }),
                    object: *object,
                }
            }
        };
        Self {
            nulls: array.nulls().cloned(),
            value,
        }
    }

    /// # Safety
    /// `row` is in bounds; a backend and its destination row context are active.
    pub(crate) unsafe fn read_datum(
        &self,
        row: usize,
    ) -> ArrowConversionResult<Option<pg_sys::Datum>> {
        // SAFETY: the caller established the row bound.
        if unsafe { self.is_null(row) } {
            return Ok(None);
        }
        // SAFETY: the root is a non-null container and the bound traversal
        // emits balanced containers. Array buffers stay live through build.
        unsafe {
            JsonbBuilder::build(|out| {
                self.append_value(row, JsonbPosition::Value, out)
            })
        }
        .map(Some)
    }

    unsafe fn is_null(&self, row: usize) -> bool {
        self.nulls.as_ref().is_some_and(|nulls| {
            // SAFETY: parent offsets or the enclosing batch established row.
            !unsafe { nulls.inner().value_unchecked(row) }
        })
    }

    unsafe fn append<'a>(
        &'a self,
        row: usize,
        position: JsonbPosition,
        out: &mut JsonbBuilder<'a>,
    ) -> ArrowConversionResult<()> {
        // SAFETY: parent offsets establish the child row; token is schema-bound.
        unsafe {
            if self.is_null(row) {
                out.null(position);
                return Ok(());
            }
            self.append_value(row, position, out)
        }
    }

    unsafe fn append_value<'a>(
        &'a self,
        row: usize,
        position: JsonbPosition,
        out: &mut JsonbBuilder<'a>,
    ) -> ArrowConversionResult<()> {
        // SAFETY: each arm emits a valid sequence for its already-bound node.
        unsafe {
            match &self.value {
                BoundValue::Scalar(reader) => reader.append(row, position, out)?,
                BoundValue::Struct(fields) => {
                    out.begin_object();
                    for (name, field) in fields {
                        out.string_unchecked(JsonbPosition::Key, name);
                        field.append(row, JsonbPosition::Value, out)?;
                    }
                    out.end_object();
                }
                BoundValue::List { offsets, element } => {
                    out.begin_array();
                    let start = *offsets.get_unchecked(row) as usize;
                    let end = *offsets.get_unchecked(row + 1) as usize;
                    for index in start..end {
                        element.append(index, JsonbPosition::Element, out)?;
                    }
                    out.end_array();
                }
                BoundValue::Map {
                    offsets,
                    key,
                    value,
                    object,
                } => {
                    let start = *offsets.get_unchecked(row) as usize;
                    let end = *offsets.get_unchecked(row + 1) as usize;
                    if *object {
                        out.begin_object();
                        for index in start..end {
                            // Arrow map keys are required. No repeated null
                            // validation of this producer invariant is needed.
                            key.append_value(index, JsonbPosition::Key, out)?;
                            value.append(index, JsonbPosition::Value, out)?;
                        }
                        out.end_object();
                    } else {
                        out.begin_array();
                        for index in start..end {
                            out.begin_object();
                            out.string_unchecked(JsonbPosition::Key, "key");
                            key.append_value(index, JsonbPosition::Value, out)?;
                            out.string_unchecked(JsonbPosition::Key, "value");
                            value.append(index, JsonbPosition::Value, out)?;
                            out.end_object();
                        }
                        out.end_array();
                    }
                }
            }
        }
        Ok(())
    }
}
