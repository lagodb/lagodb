//! Errors at the format-neutral object-cleanup boundary.

use std::fmt;

use crate::diag::{PgError, PgReportError, SqlStateError};
use pgrx::prelude::PgSqlErrorCode;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObjectCleanupCatalogOperation {
    Resolve,
    Open,
    Scan,
    Insert,
    Update,
    Delete,
}

impl fmt::Display for ObjectCleanupCatalogOperation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Resolve => "resolve the maintenance queue catalog",
            Self::Open => "open lagodb.maintenance_queue",
            Self::Scan => "scan lagodb.maintenance_queue",
            Self::Insert => "insert into lagodb.maintenance_queue",
            Self::Update => "update lagodb.maintenance_queue",
            Self::Delete => "delete from lagodb.maintenance_queue",
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ObjectCleanupError {
    #[error("failed to {operation}")]
    Catalog {
        operation: ObjectCleanupCatalogOperation,
        #[source]
        source: PgError,
    },

    #[error("maintenance queue is not installed")]
    QueueUnavailable,

    #[error("invalid maintenance queue record: {0}")]
    InvalidRecord(String),

    #[error("failed to notify maintenance worker")]
    WorkerNotification(#[source] crate::extension_worker::WorkerNotificationError),

    #[error("maintenance producer name must not be empty or exceed 128 bytes")]
    InvalidProducer,

    #[error("maintenance source name exceeds 256 bytes")]
    InvalidSourceName,

    #[error("maintenance batch exceeds the configured limit of {0} items")]
    BatchTooLarge(usize),
}

impl ObjectCleanupError {
    pub(crate) fn catalog(
        operation: ObjectCleanupCatalogOperation,
        source: PgError,
    ) -> Self {
        Self::Catalog { operation, source }
    }
}

impl SqlStateError for ObjectCleanupError {
    fn sql_error_code(&self) -> PgSqlErrorCode {
        match self {
            Self::InvalidProducer | Self::InvalidSourceName => {
                PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE
            }
            Self::BatchTooLarge(_) => PgSqlErrorCode::ERRCODE_PROGRAM_LIMIT_EXCEEDED,
            Self::Catalog { source, .. } => source.sql_error_code(),
            Self::QueueUnavailable => PgSqlErrorCode::ERRCODE_UNDEFINED_TABLE,
            Self::InvalidRecord(_) | Self::WorkerNotification(_) => {
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR
            }
        }
    }

    fn try_into_pg_report(self) -> Result<PgReportError, Self> {
        match self {
            Self::Catalog { operation, source } => Ok(PgReportError::from_pg_error(
                source,
            )
            .with_context_detail(format_args!("Failed to {operation}."), None)),
            error => Err(error),
        }
    }
}
