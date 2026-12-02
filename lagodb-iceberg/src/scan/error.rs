//! Catalog-independent Iceberg query and parallel-scan failures.

use std::borrow::Cow;

use bincode::Error as BinaryCodecError;
use iceberg_lite::Error as IcebergLiteError;
use lagodb_core::diag::{PgReportError, SqlStateError};
use lagodb_core::parallel_scan::ParallelScanError;
use lagodb_core::runtime_api::RuntimePredicateCodecError;
use pgrx::prelude::PgSqlErrorCode;

use crate::error::IcebergError;

use super::parallel::TaskGroupingError;

#[derive(Debug, thiserror::Error)]
pub(crate) enum ScanError {
    #[error(transparent)]
    Iceberg(#[from] IcebergError),
    #[error("invalid runtime pruning predicate")]
    RuntimePredicate(#[from] RuntimePredicateCodecError),
    #[error("invalid Iceberg parallel scan configuration")]
    ParallelScanConfiguration(#[from] TaskGroupingError),
    #[error("invalid Iceberg worker source payload: {0}")]
    WorkerPayload(Cow<'static, str>),
    #[error("invalid PostgreSQL parallel scan state")]
    ParallelCoordinator(#[from] ParallelScanError),
}

impl ScanError {
    pub(crate) fn worker_payload(message: impl Into<Cow<'static, str>>) -> Self {
        Self::WorkerPayload(message.into())
    }
}

impl From<IcebergLiteError> for ScanError {
    fn from(error: IcebergLiteError) -> Self {
        Self::Iceberg(error.into())
    }
}

impl From<BinaryCodecError> for ScanError {
    fn from(error: BinaryCodecError) -> Self {
        Self::Iceberg(error.into())
    }
}

impl SqlStateError for ScanError {
    fn sql_error_code(&self) -> PgSqlErrorCode {
        match self {
            Self::Iceberg(error) => error.sql_error_code(),
            Self::ParallelScanConfiguration(_) => {
                PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE
            }
            Self::RuntimePredicate(_)
            | Self::WorkerPayload(_)
            | Self::ParallelCoordinator(_) => PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
        }
    }

    fn pg_report_transparent_source(&self) -> Option<&dyn SqlStateError> {
        match self {
            Self::Iceberg(error) => Some(error),
            _ => None,
        }
    }

    fn try_into_pg_report(self) -> Result<PgReportError, Self> {
        match self {
            Self::Iceberg(error) => error.try_into_pg_report().map_err(Self::Iceberg),
            error => Err(error),
        }
    }
}
