//! Plan-scoped identity for one loaded Iceberg table generation.

use iceberg_lite::spec::TableMetadata;
use lagodb_core::plan_data::{PlanDataReader, PlanDataWriter};
use uuid::{Uuid, fmt::Hyphenated};

use crate::error::IcebergError;
use crate::foreign::error::IcebergFdwError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlanSourceIdentity {
    table_uuid: Uuid,
    schema_id: i32,
}

impl PlanSourceIdentity {
    pub(crate) fn from_metadata(metadata: &TableMetadata) -> Self {
        Self {
            table_uuid: metadata.uuid(),
            schema_id: metadata.current_schema().schema_id(),
        }
    }

    pub(crate) fn encode(&self, writer: &mut PlanDataWriter) {
        let mut encoded_uuid = [0_u8; Hyphenated::LENGTH];
        writer
            .append_str(self.table_uuid.hyphenated().encode_lower(&mut encoded_uuid))
            .append_i32(self.schema_id);
    }

    pub(crate) fn decode(
        reader: &mut PlanDataReader<'_>,
    ) -> Result<Self, IcebergFdwError> {
        let table_uuid = Uuid::parse_str(&reader.read_str()?)
            .map_err(IcebergError::UuidConversionError)?;
        Ok(Self {
            table_uuid,
            schema_id: reader.read_i32()?,
        })
    }

    pub(crate) fn parts(&self) -> ([u8; 16], i32) {
        (*self.table_uuid.as_bytes(), self.schema_id)
    }

    pub(crate) fn from_parts(table_uuid: [u8; 16], schema_id: i32) -> Self {
        Self {
            table_uuid: Uuid::from_bytes(table_uuid),
            schema_id,
        }
    }
}
