//! Schema-bound write bindings shared by FDW INSERT and COPY TO.

use std::ffi::CStr;
use std::sync::Arc;

use arrow_schema::{FieldRef, Schema};
use lagodb_arrow::{
    DatumWriteBuffer, SlotWriteBuffer, SlotWriteColumnBinding, WriteBinding,
};
use lagodb_core::datum::PgType;

use crate::error::ConnectorError;
use crate::format::FormatKind;

use super::type_mapping::ParquetTypeMapping;

pub(crate) struct ParquetWriteBinding {
    schema: Arc<Schema>,
    columns: Vec<(usize, WriteBinding)>,
}

impl ParquetWriteBinding {
    pub(crate) fn bind<'a>(
        columns: impl IntoIterator<Item = (&'a CStr, PgType, usize)>,
    ) -> Result<Self, ConnectorError> {
        let mut fields: Vec<FieldRef> = Vec::new();
        let mut bindings = Vec::new();
        for (name, ty, source) in columns {
            let name = name.to_str().map_err(|_| {
                ConnectorError::invalid_object_schema(
                    FormatKind::Parquet,
                    "PostgreSQL column names must be valid UTF-8 for Parquet",
                )
            })?;
            if fields.iter().any(|field| field.name() == name) {
                return Err(ConnectorError::invalid_object_schema(
                    FormatKind::Parquet,
                    "Parquet output column names must be unique",
                ));
            }
            let field = Arc::new(ParquetTypeMapping::write_field(name, ty)?);
            bindings.push((
                source,
                ParquetTypeMapping::bind_write(Arc::clone(&field), ty)?,
            ));
            fields.push(field);
        }
        Ok(Self {
            schema: Arc::new(Schema::new(fields)),
            columns: bindings,
        })
    }

    pub(crate) fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    pub(crate) fn into_slot_buffer(
        self,
        width: usize,
    ) -> Result<SlotWriteBuffer, ConnectorError> {
        let columns = self
            .columns
            .into_iter()
            .map(|(source, binding)| {
                SlotWriteColumnBinding::bind(binding, source, width)
            })
            .collect::<Result<Box<[_]>, _>>()?;
        Ok(SlotWriteBuffer::new(self.schema, columns)?)
    }

    /// COPY binds a newly generated schema in exactly its output layout order.
    pub(crate) fn into_datum_buffer(
        self,
    ) -> Result<DatumWriteBuffer, ConnectorError> {
        let bindings = self
            .columns
            .into_iter()
            .map(|(_, binding)| binding)
            .collect();
        Ok(DatumWriteBuffer::new(self.schema, bindings)?)
    }
}
