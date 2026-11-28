//! Recursive JSONB writers sharing the column/batch write lifecycle.

use std::mem;
use std::sync::Arc;

use arrow_array::{ArrayRef, ListArray, StructArray};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer};
use arrow_schema::{DataType, FieldRef, Fields};
use lagodb_core::datum::{JsonbReader, JsonbRef};
use pgrx::pg_sys;

use super::schema::{JsonbLayout, JsonbLayoutNode};
use super::write_map::MapWriter;
use super::write_scalar::ScalarWriter;
use super::{JsonbWriteBinding, JsonbWriteDefault, JsonbWriteDefaults};
use crate::{ArrowConversionError, ArrowConversionResult};

pub(crate) struct JsonbColumnWriter {
    root: ValueWriter,
}

pub(super) struct ValueWriter {
    pub(super) node: WriteNode,
    nullable: bool,
    name: Arc<str>,
    default: Option<JsonbWriteDefault>,
}

pub(super) enum WriteNode {
    Scalar(ScalarWriter),
    Struct {
        fields: Fields,
        children: Box<[ValueWriter]>,
        nulls: NullBufferBuilder,
    },
    List {
        field: FieldRef,
        child: Box<ValueWriter>,
        offsets: Vec<i32>,
        nulls: NullBufferBuilder,
    },
    Map(MapWriter),
}

impl JsonbColumnWriter {
    pub(crate) fn new(
        binding: &JsonbWriteBinding,
        capacity: usize,
    ) -> ArrowConversionResult<Self> {
        Ok(Self {
            root: ValueWriter::new(
                binding.layout(),
                binding.defaults(),
                capacity,
                false,
            )?,
        })
    }

    /// # Safety
    /// A valid JSONB datum and a PG row context must be live. The enclosing
    /// bound write buffer has already validated UTF-8 server encoding.
    pub(crate) unsafe fn append(
        &mut self,
        datum: pg_sys::Datum,
    ) -> ArrowConversionResult<usize> {
        unsafe { JsonbReader::read(datum, |value| self.append_root(value)) }
    }

    pub(crate) fn clear(&mut self) {
        self.root.clear();
    }

    pub(crate) fn append_null(&mut self) {
        self.root.append_null();
    }

    pub(crate) fn finish(&mut self) -> ArrowConversionResult<ArrayRef> {
        self.root.finish()
    }

    pub(crate) fn len(&self) -> usize {
        self.root.len()
    }

    fn append_root(&mut self, value: JsonbRef<'_>) -> ArrowConversionResult<usize> {
        if matches!(value, JsonbRef::Null) {
            return Err(ArrowConversionError::invalid_input(
                "use SQL NULL for a null nested column, not JSON null",
            ));
        }
        self.root.append(value)
    }
}

impl ValueWriter {
    pub(super) fn new(
        layout: &JsonbLayout,
        defaults: Option<&JsonbWriteDefaults>,
        capacity: usize,
        map_key: bool,
    ) -> ArrowConversionResult<Self> {
        let mut child_defaults = defaults.map(|d| d.children.iter());
        let node = match (&layout.node, layout.field.data_type()) {
            (JsonbLayoutNode::Scalar(scalar), dt) => {
                WriteNode::Scalar(ScalarWriter::new(scalar, dt, capacity)?)
            }
            (JsonbLayoutNode::Struct(children), DataType::Struct(fields)) => {
                WriteNode::Struct {
                    fields: fields.clone(),
                    children: children
                        .iter()
                        .map(|f| {
                            let child_default =
                                child_defaults.as_mut().and_then(Iterator::next);
                            Self::new(&f.value, child_default, capacity, map_key)
                        })
                        .collect::<ArrowConversionResult<Box<[_]>>>()?,
                    nulls: NullBufferBuilder::new(capacity),
                }
            }
            (JsonbLayoutNode::List(child), DataType::List(field)) => {
                let child_default = child_defaults.as_mut().and_then(Iterator::next);
                WriteNode::List {
                    field: Arc::clone(field),
                    child: Box::new(Self::new(
                        child,
                        child_default,
                        capacity,
                        map_key,
                    )?),
                    offsets: vec![0],
                    nulls: NullBufferBuilder::new(capacity),
                }
            }
            (JsonbLayoutNode::Map { .. }, DataType::Map(_, _)) => {
                let key_default = child_defaults.as_mut().and_then(Iterator::next);
                let val_default = child_defaults.as_mut().and_then(Iterator::next);
                WriteNode::Map(MapWriter::new(
                    layout,
                    key_default,
                    val_default,
                    capacity,
                    map_key,
                )?)
            }
            _ => unreachable!("nested layout and its field are compiled together"),
        };
        Ok(Self {
            node,
            nullable: layout.field.is_nullable(),
            name: layout.field.name().as_str().into(),
            default: defaults.and_then(|d| d.value.clone()),
        })
    }

    pub(super) fn append(
        &mut self,
        value: JsonbRef<'_>,
    ) -> ArrowConversionResult<usize> {
        if matches!(value, JsonbRef::Null) {
            if !self.nullable {
                return Err(self.required());
            }
            self.append_null();
            return Ok(1);
        }
        match (&mut self.node, value) {
            (WriteNode::Scalar(scalar), value) => scalar.append(value),
            (
                WriteNode::Struct {
                    children, nulls, ..
                },
                JsonbRef::Object(object),
            ) => {
                let mut matched = 0;
                let mut bytes = 1;
                for child in children {
                    if let Some(value) = object.get(&child.name) {
                        matched += 1;
                        bytes += child.append(value)?;
                    } else {
                        bytes += child.append_missing()?;
                    }
                }
                if matched != object.len() {
                    return Err(ArrowConversionError::invalid_input(
                        "JSONB object contains fields absent from the target struct",
                    ));
                }
                nulls.append_non_null();
                Ok(bytes)
            }
            (
                WriteNode::List {
                    child,
                    offsets,
                    nulls,
                    ..
                },
                JsonbRef::Array(array),
            ) => {
                let mut bytes = 5;
                for value in array.values() {
                    bytes += child.append(value)?;
                }
                offsets.push(Self::offset(child.len())?);
                nulls.append_non_null();
                Ok(bytes)
            }
            (WriteNode::Map(map), value) => map.append(value),
            _ => Err(ArrowConversionError::invalid_input(format!(
                "JSONB container does not match target field {}",
                self.name
            ))),
        }
    }

    fn required(&self) -> ArrowConversionError {
        ArrowConversionError::invalid_input(format!(
            "required nested field {} cannot be null or missing",
            self.name
        ))
    }

    fn append_missing(&mut self) -> ArrowConversionResult<usize> {
        if let Some(default) = &self.default {
            self.node.append_default(default)
        } else {
            self.append(JsonbRef::Null)
        }
    }

    pub(super) fn append_default(
        &mut self,
        value: Option<&JsonbWriteDefault>,
    ) -> ArrowConversionResult<usize> {
        match value {
            Some(value) => self.node.append_default(value),
            None => self.append(JsonbRef::Null),
        }
    }

    /// Parent validity masks required struct children. These are placeholders,
    /// not user NULLs, so required checks belong in append/append_missing only.
    pub(super) fn append_null(&mut self) {
        match &mut self.node {
            WriteNode::Scalar(scalar) => scalar.append_null(),
            WriteNode::Struct {
                children, nulls, ..
            } => {
                for child in children {
                    child.append_null();
                }
                nulls.append_null();
            }
            WriteNode::List { offsets, nulls, .. } => {
                offsets.push(*offsets.last().expect("list has an initial offset"));
                nulls.append_null();
            }
            WriteNode::Map(map) => map.append_null(),
        }
    }

    pub(super) fn offset(len: usize) -> ArrowConversionResult<i32> {
        i32::try_from(len).map_err(|_| {
            ArrowConversionError::data_exception(
                "nested array exceeds Arrow's i32 offset range",
            )
        })
    }

    pub(super) fn len(&self) -> usize {
        match &self.node {
            WriteNode::Scalar(scalar) => scalar.len(),
            WriteNode::Struct { nulls, .. } | WriteNode::List { nulls, .. } => {
                nulls.len()
            }
            WriteNode::Map(map) => map.len(),
        }
    }

    pub(super) fn clear(&mut self) {
        // An input error may leave child lengths unequal. Discard builders
        // directly; constructing an array here would validate a partial row.
        match &mut self.node {
            WriteNode::Scalar(scalar) => {
                scalar.clear();
            }
            WriteNode::Struct {
                children, nulls, ..
            } => {
                for child in children {
                    child.clear();
                }
                nulls.finish();
            }
            WriteNode::List {
                child,
                offsets,
                nulls,
                ..
            } => {
                child.clear();
                offsets.truncate(1);
                nulls.finish();
            }
            WriteNode::Map(map) => map.clear(),
        }
    }

    pub(super) fn finish(&mut self) -> ArrowConversionResult<ArrayRef> {
        match &mut self.node {
            WriteNode::Scalar(scalar) => Ok(scalar.finish()),
            WriteNode::Struct {
                fields,
                children,
                nulls,
            } => {
                let len = nulls.len();
                let arrays = children
                    .iter_mut()
                    .map(Self::finish)
                    .collect::<ArrowConversionResult<Vec<_>>>()?;
                Ok(Arc::new(StructArray::try_new_with_length(
                    fields.clone(),
                    arrays,
                    nulls.finish(),
                    len,
                )?))
            }
            WriteNode::List {
                field,
                child,
                offsets,
                nulls,
            } => {
                let values = child.finish()?;
                let offsets =
                    OffsetBuffer::new(mem::replace(offsets, vec![0]).into());
                Ok(Arc::new(ListArray::try_new(
                    field.clone(),
                    offsets,
                    values,
                    nulls.finish(),
                )?))
            }
            WriteNode::Map(map) => map.finish(),
        }
    }
}

impl WriteNode {
    fn append_default(
        &mut self,
        value: &JsonbWriteDefault,
    ) -> ArrowConversionResult<usize> {
        match (self, value) {
            (Self::Scalar(scalar), value) => scalar.append_default(value),
            (
                Self::Struct {
                    children, nulls, ..
                },
                JsonbWriteDefault::Struct(values),
            ) => {
                let mut bytes = 1;
                if values.is_empty() {
                    for child in children {
                        bytes += child.append_missing()?;
                    }
                } else {
                    for (child, value) in children.iter_mut().zip(values) {
                        bytes += child.append_default(value.as_ref())?;
                    }
                }
                nulls.append_non_null();
                Ok(bytes)
            }
            (
                Self::List {
                    child,
                    offsets,
                    nulls,
                    ..
                },
                JsonbWriteDefault::List(values),
            ) => {
                let mut bytes = 5;
                for value in values {
                    bytes += child.append_default(value.as_ref())?;
                }
                offsets.push(ValueWriter::offset(child.len())?);
                nulls.append_non_null();
                Ok(bytes)
            }
            (Self::Map(map), JsonbWriteDefault::Map(values)) => {
                map.append_default(values)
            }
            _ => Err(ArrowConversionError::InvariantViolated(
                "write default does not match its container layout",
            )),
        }
    }
}
