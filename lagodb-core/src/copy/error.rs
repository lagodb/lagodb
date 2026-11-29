//! Errors for format-neutral COPY byte adapters.

use std::borrow::Cow;
use std::error::Error as StdError;

use lagodb_storage::StorageError;
use pgrx::prelude::PgSqlErrorCode;
use thiserror::Error;

use crate::diag::{PgError, PgReportError, SqlStateError};
use crate::runtime_api::RuntimeApiError;

#[derive(Debug, Error)]
pub enum CopyError {
    #[error("COPY data callback failed")]
    Provider {
        sqlerrcode: PgSqlErrorCode,
        #[source]
        source: Box<dyn SqlStateError>,
    },

    #[error(transparent)]
    Storage(#[from] StorageError),

    #[error(
        "COPY data callback returned {actual} bytes; expected EOF or at most {max} bytes"
    )]
    InvalidByteCount { actual: usize, max: usize },

    #[error(
        "COPY data callback was invoked without an installed source or destination"
    )]
    MissingCallbackState,

    #[error("invalid PostgreSQL COPY column layout: {0}")]
    InvalidColumnLayout(&'static str),

    #[error("COPY row encoder was used after finish")]
    EncoderFinished,

    #[error("COPY raw-field reader was used after finish")]
    RawFieldReaderFinished,

    #[error("COPY text-input validator was used after finish")]
    TextInputValidatorFinished,

    #[error(transparent)]
    Postgres(#[from] PgReportError),

    #[error(transparent)]
    Runtime(#[from] RuntimeApiError),
}

impl CopyError {
    pub fn provider<E>(error: E) -> Self
    where
        E: SqlStateError + StdError + Send + Sync + 'static,
    {
        match error.try_into_pg_report() {
            Ok(report) => report.into(),
            Err(error) => Self::Provider {
                sqlerrcode: error.sql_error_code(),
                source: Box::new(error),
            },
        }
    }

    pub(crate) fn invalid_byte_count(actual: usize, max: usize) -> Self {
        Self::InvalidByteCount { actual, max }
    }

    pub fn storage(error: StorageError) -> Self {
        Self::Storage(error)
    }

    pub const fn invalid_column_layout(reason: &'static str) -> Self {
        Self::InvalidColumnLayout(reason)
    }

    pub(crate) const fn encoder_finished() -> Self {
        Self::EncoderFinished
    }
}

impl From<PgError> for CopyError {
    fn from(error: PgError) -> Self {
        Self::Postgres(PgReportError::from_pg_error(error))
    }
}

impl SqlStateError for CopyError {
    fn sql_error_code(&self) -> PgSqlErrorCode {
        match self {
            Self::Provider { sqlerrcode, .. } => *sqlerrcode,
            Self::Storage(error) => error.sql_error_code(),
            Self::InvalidByteCount { .. }
            | Self::MissingCallbackState
            | Self::InvalidColumnLayout(_)
            | Self::EncoderFinished
            | Self::RawFieldReaderFinished
            | Self::TextInputValidatorFinished => {
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR
            }
            Self::Postgres(error) => error.sql_error_code(),
            Self::Runtime(_) => {
                PgSqlErrorCode::ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE
            }
        }
    }

    fn pg_report_message(&self) -> Cow<'_, str> {
        match self {
            Self::Provider { source, .. } => source.pg_report_message(),
            Self::Storage(error) => error.pg_report_message(),
            Self::Postgres(error) => Cow::Borrowed(error.message()),
            Self::Runtime(error) => Cow::Owned(error.to_string()),
            error => Cow::Owned(error.to_string()),
        }
    }

    fn append_pg_report_details(&self, details: &mut Vec<String>) {
        match self {
            Self::Provider { source, .. } => {
                source.append_pg_report_details(details);
                details.push("The COPY data callback failed.".to_owned());
            }
            Self::Storage(error) => error.append_pg_report_details(details),
            Self::Postgres(_) | Self::Runtime(_) => {}
            error => error.append_untyped_pg_report_details(details),
        }
    }

    fn pg_report_transparent_source(&self) -> Option<&dyn SqlStateError> {
        match self {
            Self::Storage(error) => Some(error),
            _ => None,
        }
    }

    fn try_into_pg_report(self) -> Result<PgReportError, Self> {
        match self {
            Self::Postgres(error) => Ok(error),
            error => Err(error),
        }
    }
}
