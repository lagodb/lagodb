//! Shared planning and execution projection for query-offload scans.

use std::sync::Arc;

use arrow_schema::{Schema as ArrowSchema, SchemaRef};
use iceberg_lite::spec::Schema as IcebergSchema;
use lagodb_core::handles::RelationGuard;
use lagodb_core::plan_data::{PlanDataReader, PlanDataWriter};
use pgrx::pg_sys;

use crate::error::IcebergResult;
use crate::schema::{RelationLayout, StorageProjection};

use super::error::{Error, PlanError};

const PROJECTION_COUNT_ROWS: i32 = 1;
const PROJECTION_COLUMNS: i32 = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PlanProjection {
    CountRows,
    Columns(Box<[pg_sys::AttrNumber]>),
}

impl PlanProjection {
    pub(super) fn planned_schema(
        &self,
        relation_oid: pg_sys::Oid,
        source_schema: impl FnOnce() -> Result<Arc<IcebergSchema>, Error>,
    ) -> Result<SchemaRef, Error> {
        let Self::Columns(attnos) = self else {
            return Ok(Arc::new(ArrowSchema::empty()));
        };
        let schema = source_schema()?;
        let relation = RelationGuard::open_table(
            relation_oid,
            pg_sys::NoLock as pg_sys::LOCKMODE,
        )?;
        let layout = RelationLayout::from_relation(&relation.as_handle())?;
        let projection = StorageProjection::bind_relation_fields(
            schema,
            &layout,
            attnos.iter().copied(),
        )?;
        Ok(Arc::new(projection.to_engine_schema()?))
    }

    const fn plan_kind(&self) -> i32 {
        match self {
            Self::CountRows => PROJECTION_COUNT_ROWS,
            Self::Columns(_) => PROJECTION_COLUMNS,
        }
    }

    pub(super) fn encode(&self, writer: &mut PlanDataWriter) {
        writer.append_i32(self.plan_kind());
        if let Self::Columns(attnos) = self {
            writer.append_count(attnos.len());
            for attno in attnos {
                writer.append_i32(i32::from(*attno));
            }
        }
    }

    pub(super) fn decode(reader: &mut PlanDataReader<'_>) -> Result<Self, PlanError> {
        match reader.read_i32()? {
            PROJECTION_COUNT_ROWS => Ok(Self::CountRows),
            PROJECTION_COLUMNS => {
                // `encode` widened the nonempty user-attno projection.
                let count = reader.read_count()?;
                let attnos = (0..count)
                    .map(|_| Ok(reader.read_i32()? as pg_sys::AttrNumber))
                    .collect::<Result<Box<[_]>, PlanError>>()?;
                Ok(Self::Columns(attnos))
            }
            found => Err(PlanError::UnknownProjection { found }),
        }
    }

    pub(super) fn count_projection(schema: Arc<IcebergSchema>) -> StorageProjection {
        StorageProjection::empty(schema)
    }

    pub(super) fn column_projection(
        attnos: &[pg_sys::AttrNumber],
        schema: Arc<IcebergSchema>,
        layout: &RelationLayout,
    ) -> IcebergResult<StorageProjection> {
        StorageProjection::bind_relation_fields(
            schema,
            layout,
            attnos.iter().copied(),
        )
    }

    pub(super) fn projection_with_layout(
        &self,
        schema: Arc<IcebergSchema>,
        layout: &RelationLayout,
    ) -> IcebergResult<StorageProjection> {
        match self {
            Self::CountRows => Ok(Self::count_projection(schema)),
            Self::Columns(attnos) => Self::column_projection(attnos, schema, layout),
        }
    }
}
