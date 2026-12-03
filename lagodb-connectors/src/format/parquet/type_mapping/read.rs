//! Read admission before binding Arrow's representation codecs.

use std::sync::Arc;

use arrow_schema::{DataType, Field, FieldRef, TimeUnit};
use lagodb_arrow::{ReadBinding, ReadRepresentation};
use lagodb_core::datum::{PgType, numeric_typmod};
use pgrx::pg_sys;

use super::ParquetTypeMapping;
use crate::error::ConnectorError;
use crate::format::FormatKind;

/// A binding-time contract, never retained by a row reader.
#[derive(Clone, Copy)]
pub(crate) enum ParquetReadMode {
    /// Scans and ANALYZE restore values using the foreign table's established
    /// PG column types, whether explicitly supplied or inferred from Parquet.
    Declared,
    /// COPY validates JSON input and applies a top-level scalar/array typmod
    /// coercion after decoding.
    Copy,
    /// COPY cannot assign composite members; their typmods require schema proof.
    CopyMember,
}

impl ParquetTypeMapping {
    pub(in crate::format::parquet) fn bind(
        field: &FieldRef,
        target: PgType,
        mode: ParquetReadMode,
    ) -> Result<ReadBinding, ConnectorError> {
        Self::check_read_field(field.as_ref(), target, mode)?;
        Self::build_read_binding(Arc::clone(field), target, mode)
    }

    fn build_read_binding(
        field: FieldRef,
        target: PgType,
        mode: ParquetReadMode,
    ) -> Result<ReadBinding, ConnectorError> {
        if let Some(element) = target.element() {
            let DataType::List(child) = field.data_type() else {
                return Err(Self::incompatible(&field, target));
            };
            let child_binding =
                Self::build_read_binding(Arc::clone(child), element, mode)?;
            return Ok(ReadBinding::list(field, target, child_binding)?);
        }
        if target.is_composite() {
            let DataType::Struct(children) = field.data_type() else {
                return Err(Self::incompatible(&field, target));
            };
            let attributes = target.composite_fields();
            let member_mode = match mode {
                ParquetReadMode::Declared => ParquetReadMode::Declared,
                ParquetReadMode::Copy | ParquetReadMode::CopyMember => {
                    ParquetReadMode::CopyMember
                }
            };
            let members = children
                .iter()
                .zip(attributes)
                .map(|(child, attr)| {
                    Ok((
                        attr.index,
                        Self::build_read_binding(
                            Arc::clone(child),
                            attr.pg_type,
                            member_mode,
                        )?,
                    ))
                })
                .collect::<Result<Box<[_]>, ConnectorError>>()?;
            return Ok(ReadBinding::composite(field, target, members)?);
        }
        Self::bind_leaf_read(field, target, mode)
    }

    fn bind_leaf_read(
        field: FieldRef,
        target: PgType,
        mode: ParquetReadMode,
    ) -> Result<ReadBinding, ConnectorError> {
        let repr = match (target.oid, field.data_type(), mode) {
            (pg_sys::JSONOID | pg_sys::JSONBOID, _, ParquetReadMode::Declared) => {
                ReadRepresentation::PrevalidatedJsonText
            }
            (
                pg_sys::JSONOID | pg_sys::JSONBOID,
                _,
                ParquetReadMode::Copy | ParquetReadMode::CopyMember,
            ) => ReadRepresentation::ValidatedJsonText,
            (_, DataType::Timestamp(TimeUnit::Nanosecond, _), _) => {
                ReadRepresentation::TimestampNanosFloor
            }
            _ => ReadRepresentation::Canonical,
        };
        Ok(ReadBinding::bind(field, target, repr)?)
    }

    pub(in crate::format::parquet) fn check_read_field(
        field: &Field,
        target: PgType,
        mode: ParquetReadMode,
    ) -> Result<(), ConnectorError> {
        if target.oid != target.base().oid {
            return Err(ConnectorError::invalid_object_schema(
                FormatKind::Parquet,
                format!(
                    "column {:?}: domain read targets are not supported",
                    field.name(),
                ),
            ));
        }
        Self::check_array_type(target).require()?;
        if let Some(element) = target.element() {
            let DataType::List(child) = field.data_type() else {
                return Err(Self::incompatible(field, target));
            };
            return Self::check_read_field(child, element, mode);
        }
        if target.is_composite() {
            let DataType::Struct(children) = field.data_type() else {
                return Err(Self::incompatible(field, target));
            };
            let attributes = Self::composite_fields(target)?.require()?;
            if children.len() != attributes.len() {
                return Err(Self::incompatible(field, target));
            }
            let member_mode = match mode {
                ParquetReadMode::Declared => ParquetReadMode::Declared,
                ParquetReadMode::Copy | ParquetReadMode::CopyMember => {
                    ParquetReadMode::CopyMember
                }
            };
            for (child, attribute) in children.iter().zip(attributes) {
                if child.name() != &attribute.name {
                    return Err(Self::incompatible(field, target));
                }
                Self::check_read_field(child, attribute.pg_type, member_mode)?;
            }
            return Ok(());
        }
        if field.data_type().is_nested() {
            return Err(Self::incompatible(field, target));
        }
        Self::canonical(field)?;
        Self::bind_leaf_read(Arc::new(field.clone()), target, mode)?;

        let requires_schema_typmod = match mode {
            ParquetReadMode::Declared => !matches!(
                target.oid,
                pg_sys::VARCHAROID
                    | pg_sys::BPCHAROID
                    | pg_sys::TIMEOID
                    | pg_sys::TIMESTAMPOID
                    | pg_sys::TIMESTAMPTZOID
            ),
            ParquetReadMode::Copy => false,
            ParquetReadMode::CopyMember => true,
        };
        if requires_schema_typmod
            && target.typmod >= 0
            && !(target.oid == pg_sys::NUMERICOID
                && target.typmod == Self::schema_typmod(field))
        {
            return Err(ConnectorError::invalid_object_schema(
                FormatKind::Parquet,
                format!(
                    "column {:?}: declared typmod requires assignment not provided by Parquet decoding",
                    field.name(),
                ),
            ));
        }
        Ok(())
    }

    /// The NUMERIC typmod a field's Parquet decimal type declares, or -1.
    fn schema_typmod(field: &Field) -> i32 {
        match field.data_type() {
            DataType::Decimal128(precision, scale) => {
                numeric_typmod(u32::from(*precision), i32::from(*scale))
            }
            DataType::List(element) => Self::schema_typmod(element),
            _ => -1,
        }
    }

    /// Typmod the decoder already enforced on a COPY column of
    /// `target_typmod`, before COPY's target assignment. A decimal, or an
    /// array of them, decodes into the target typmod itself, so assignment
    /// must not apply it again.
    pub(crate) fn copy_decoded_typmod(field: &Field, target_typmod: i32) -> i32 {
        match field.data_type() {
            DataType::Decimal128(..) => target_typmod,
            DataType::List(element) => {
                Self::copy_decoded_typmod(element, target_typmod)
            }
            _ => -1,
        }
    }
}
