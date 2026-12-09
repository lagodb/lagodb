//! Local Iceberg metadata catalog failures and their SQLSTATE classification.

use std::fmt::{Display, Formatter};

use lagodb_core::diag::{PgError, PgReportError, SqlStateError};
use pgrx::pg_sys;
use pgrx::prelude::PgSqlErrorCode;
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MetadataCatalogOperation {
    Access,
    Insert,
    Read,
    Update,
    Delete,
}

impl Display for MetadataCatalogOperation {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Access => f.write_str("access iceberg.iceberg_metadata"),
            Self::Insert => f.write_str("insert into iceberg.iceberg_metadata"),
            Self::Read => f.write_str("read iceberg.iceberg_metadata"),
            Self::Update => f.write_str("update iceberg.iceberg_metadata"),
            Self::Delete => f.write_str("delete from iceberg.iceberg_metadata"),
        }
    }
}

#[derive(Error, Debug)]
pub(crate) enum MetadataCatalogError {
    #[error("failed to {operation}")]
    Operation {
        operation: MetadataCatalogOperation,
        #[source]
        source: PgError,
    },

    #[error("metadata catalog record not found for relid: {0}")]
    NotFound(pg_sys::Oid),

    #[error("invalid metadata catalog record: {0}")]
    InvalidRecord(String),

    #[error("optimistic locking failed: metadata location changed concurrently")]
    Conflict,
}

impl SqlStateError for MetadataCatalogError {
    fn sql_error_code(&self) -> PgSqlErrorCode {
        match self {
            Self::Operation { source, .. } => source.sql_error_code(),
            Self::NotFound(_) => PgSqlErrorCode::ERRCODE_NO_DATA_FOUND,
            Self::InvalidRecord(_) => PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            Self::Conflict => PgSqlErrorCode::ERRCODE_T_R_SERIALIZATION_FAILURE,
        }
    }

    fn try_into_pg_report(self) -> Result<PgReportError, Self> {
        match self {
            Self::Operation { operation, source } => {
                Ok(PgReportError::from_pg_error(source).with_context_detail(
                    format_args!("Failed to {operation}."),
                    None,
                ))
            }
            error => Err(error),
        }
    }
}
