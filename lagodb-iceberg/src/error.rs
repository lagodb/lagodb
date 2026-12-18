//! Shared Iceberg domain errors.
//!
//! Keep shared scan, schema, predicate, write and storage logic on
//! [`IcebergResult<T>`] and [`IcebergError`]. This type carries no adapter
//! policy: managed-table and FDW errors wrap it transparently in their own
//! adapter error types, and delegate [`SqlStateError`] to it for every wrapped
//! shared failure.
//!
//! Core framework boundaries own the final conversion to PostgreSQL. A
//! captured PostgreSQL report leaves through
//! [`SqlStateError::try_into_pg_report`] with its structured fields intact.
//! Avoid adding `try_*` callback wrappers or scattered
//! `.map_err(Into::into)` / `.into()` conversions in access-method code. If
//! third-party errors need adaptation, keep that inside meaningful Iceberg
//! object methods returning [`IcebergResult<T>`].

use std::borrow::Cow;
use std::error::Error as StdError;
use std::io;
use std::iter;
use std::sync::Arc;

use iceberg_lite::catalog::rest::{RestError, RestErrorKind};
use iceberg_lite::{Error as IcebergLiteError, ErrorKind as IcebergLiteErrorKind};
use lagodb_core::diag::{ErrorChain, PgError, PgReportError, SqlStateError};
use lagodb_storage::{StorageError, StorageErrorKind};
use pgrx::prelude::PgSqlErrorCode;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum IcebergError {
    #[error(
        "Iceberg mutation exceeds the synthetic ctid limit of {max_files} data files per transaction and relation"
    )]
    FileIdLimitExceeded { max_files: usize },

    #[error("Iceberg tuple position exceeds the synthetic ctid capacity")]
    SyntheticTidLimitExceeded,

    #[error("unknown Iceberg file ID {file_id}")]
    UnknownFileId { file_id: u32 },

    #[error("cannot find Iceberg scan task metadata for deletion target {path}")]
    MutationTaskNotFound { path: String },

    #[error(transparent)]
    StorageError(#[from] StorageError),

    /// A captured PostgreSQL report. Boundary conversions take it back out
    /// through [`SqlStateError::try_into_pg_report`].
    #[error(transparent)]
    Postgres(PgReportError),

    #[error(transparent)]
    ArrowConversion(#[from] lagodb_arrow::ArrowConversionError),

    #[error("schema build error: {0}")]
    SchemaBuildError(String),

    #[error("column {0} is not found in source")]
    ColumnNotFound(String),

    #[error("column '{0}' data type is not supported")]
    UnsupportedColumnType(String),

    #[error(transparent)]
    UuidConversionError(#[from] uuid::Error),

    #[error(transparent)]
    IcebergLiteError(#[from] IcebergLiteError),

    #[error("Iceberg schema evolution conflicts with the current table schema")]
    SchemaEvolutionConflict {
        #[source]
        source: IcebergLiteError,
    },

    #[error(transparent)]
    ArrowError(#[from] arrow_schema::ArrowError),

    #[error("arrow type mismatch: expected {0}")]
    ArrowTypeMismatch(String),

    #[error(transparent)]
    BinaryCodecError(#[from] bincode::Error),

    /// Iceberg integration-internal invariant violation. Used for branches
    /// where a runtime guard remains because the type system does not yet
    /// encode the invariant. Surfacing one of these in production is a bug
    /// in `iceberg`, not a user error.
    ///
    /// Prefer expressing invariants directly in the type system (for
    /// example, an enum-based state machine) over guarding with this
    /// variant when the unreachable case can be made unrepresentable.
    #[error("invariant violation in iceberg: {0}")]
    InvariantViolated(&'static str),

    #[error(
        "cannot read an Iceberg table while earlier unpublished writes to it are still active in the same transaction"
    )]
    UnpublishedWriteReadUnsupported,

    #[error("{0}")]
    NotImplemented(&'static str),
}

impl SqlStateError for IcebergError {
    fn sql_error_code(&self) -> PgSqlErrorCode {
        match self {
            IcebergError::StorageError(error) => storage_sql_error_code(error),

            IcebergError::Postgres(error) => error.sql_error_code(),

            IcebergError::ArrowConversion(conv) => conv.sql_error_code(),

            IcebergError::FileIdLimitExceeded { .. }
            | IcebergError::SyntheticTidLimitExceeded => {
                PgSqlErrorCode::ERRCODE_PROGRAM_LIMIT_EXCEEDED
            }

            IcebergError::UnknownFileId { .. }
            | IcebergError::MutationTaskNotFound { .. } => {
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR
            }

            IcebergError::SchemaBuildError(_) => {
                PgSqlErrorCode::ERRCODE_INVALID_OBJECT_DEFINITION
            }

            IcebergError::ColumnNotFound(_) => {
                PgSqlErrorCode::ERRCODE_UNDEFINED_COLUMN
            }

            IcebergError::UnsupportedColumnType(_) => {
                PgSqlErrorCode::ERRCODE_DATATYPE_MISMATCH
            }

            IcebergError::UuidConversionError(_) => {
                PgSqlErrorCode::ERRCODE_DATA_EXCEPTION
            }

            IcebergError::IcebergLiteError(error) => {
                iceberg_lite_sql_error_code(error)
            }

            IcebergError::SchemaEvolutionConflict { .. } => {
                PgSqlErrorCode::ERRCODE_T_R_SERIALIZATION_FAILURE
            }

            IcebergError::ArrowError(_)
            | IcebergError::ArrowTypeMismatch(_)
            | IcebergError::BinaryCodecError(_) => {
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR
            }

            IcebergError::InvariantViolated(_) => {
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR
            }

            IcebergError::UnpublishedWriteReadUnsupported
            | IcebergError::NotImplemented(_) => {
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED
            }
        }
    }

    fn pg_report_message(&self) -> Cow<'_, str> {
        match self {
            Self::StorageError(error) => error.pg_report_message(),
            Self::ArrowConversion(error) => error.pg_report_message(),
            Self::Postgres(error) => Cow::Borrowed(error.message()),
            Self::UuidConversionError(error) => Cow::Owned(error.to_string()),
            Self::IcebergLiteError(error) => {
                if let Some(report) = Self::pg_report_cause(error) {
                    Cow::Borrowed(report.message())
                } else if let Some(storage) = Self::storage_bridge(error) {
                    storage.pg_report_message()
                } else {
                    Cow::Borrowed(error.message())
                }
            }
            Self::ArrowError(error) => Cow::Owned(error.to_string()),
            Self::BinaryCodecError(error) => Cow::Owned(error.to_string()),
            error => Cow::Owned(error.to_string()),
        }
    }

    fn append_pg_report_details(&self, details: &mut Vec<String>) {
        match self {
            Self::StorageError(error) => error.append_pg_report_details(details),
            Self::ArrowConversion(error) => error.append_pg_report_details(details),
            Self::Postgres(_) => {}
            Self::IcebergLiteError(error) => {
                if let Some(report) = Self::pg_report_cause(error) {
                    if let Some(detail) = report.detail() {
                        details.push(detail.to_owned());
                    }
                } else if let Some(storage) = Self::storage_bridge(error) {
                    storage.append_pg_report_details(details);
                } else {
                    details.extend(Self::iceberg_lite_lines(error));
                }
            }
            Self::SchemaEvolutionConflict { source } => {
                details.extend(Self::iceberg_lite_lines(source))
            }
            Self::UuidConversionError(_)
            | Self::ArrowError(_)
            | Self::BinaryCodecError(_) => {}
            error => error.append_untyped_pg_report_details(details),
        }
    }

    fn try_into_pg_report(self) -> Result<PgReportError, Self> {
        match self {
            Self::Postgres(error) => Ok(error),
            Self::ArrowConversion(error) => {
                error.try_into_pg_report().map_err(Self::ArrowConversion)
            }
            Self::IcebergLiteError(ref error)
                if let Some(report) = Self::pg_report_cause(error) =>
            {
                Ok(PgReportError::from_parts(
                    report.sql_error_code(),
                    report.message().to_owned(),
                    report.detail().map(str::to_owned),
                    report.hint().map(str::to_owned),
                ))
            }
            error => Err(error),
        }
    }
}

impl From<PgError> for IcebergError {
    fn from(error: PgError) -> Self {
        Self::Postgres(error.into())
    }
}

impl From<PgReportError> for IcebergError {
    fn from(error: PgReportError) -> Self {
        Self::Postgres(error)
    }
}

pub type IcebergResult<T> = Result<T, IcebergError>;

impl IcebergError {
    pub fn schema_evolution_conflict(source: IcebergLiteError) -> Self {
        Self::SchemaEvolutionConflict { source }
    }

    /// The storage failure an outermost [`storage_error_to_iceberg_lite`]
    /// layer carries, which reports as that error would on its own.
    fn storage_bridge(error: &IcebergLiteError) -> Option<&StorageError> {
        if !error.message().is_empty() {
            return None;
        }
        StdError::source(error)?.downcast_ref::<StorageError>()
    }

    /// A structured [`PgReportError`] carried through an Iceberg reader
    /// callback (for example, an external row filter error wrapped by Parquet
    /// and Arrow layers).
    fn pg_report_cause(error: &IcebergLiteError) -> Option<&PgReportError> {
        ErrorChain::causes(error)
            .find_map(|cause| cause.downcast_ref::<PgReportError>())
    }

    /// The report lines of an iceberg-lite error chain, outermost first: each
    /// layer's `Display`.
    ///
    /// iceberg-lite keeps a layer's kind and context only in its `Display`,
    /// and that `Display` ends with `, source: {source}`, so each line already
    /// holds every line after it. Two iceberg-lite layers over a storage
    /// profile error report the profile text three times:
    ///
    /// ```text
    /// Unexpected => Failed to load manifest list in cache, source: DataInvalid => failed to resolve ..., source: storage profile ... is ambiguous ...
    /// DataInvalid => failed to resolve ..., source: storage profile ... is ambiguous ...
    /// storage profile ... is ambiguous ...
    /// ```
    ///
    /// The repetition is accepted: iceberg-lite is not changed here, its
    /// context has no getter, and dropping the layers its `Display` embeds
    /// would make these lines depend on that upstream format, so a later
    /// release that stops embedding the source would silently lose causes.
    /// The one layer left out is [`storage_error_to_iceberg_lite`]'s, whose
    /// empty message marks a bridge to the `StorageError` that follows it. Its
    /// object cache hands a failed load to every waiter as a shared
    /// `Arc<Error>`, which wraps the same layer.
    pub(crate) fn iceberg_lite_lines(
        error: &IcebergLiteError,
    ) -> impl Iterator<Item = String> {
        let error: &(dyn StdError + 'static) = error;
        iter::once(error)
            .chain(ErrorChain::causes(error))
            .filter(|layer| {
                let iceberg =
                    layer.downcast_ref::<IcebergLiteError>().or_else(|| {
                        layer
                            .downcast_ref::<Arc<IcebergLiteError>>()
                            .map(Arc::as_ref)
                    });
                iceberg.is_none_or(|iceberg| !iceberg.message().is_empty())
            })
            .map(ToString::to_string)
    }
}

/// Carry a storage failure through iceberg-lite's error type.
///
/// The layer adds no message of its own: the `StorageError` source supplies
/// the text and stays typed for SQLSTATE mapping, so repeating its `Display`
/// as the message would report it twice.
pub(crate) fn storage_error_to_iceberg_lite(error: StorageError) -> IcebergLiteError {
    let kind = match error.kind() {
        StorageErrorKind::Unsupported => IcebergLiteErrorKind::FeatureUnsupported,
        _ => IcebergLiteErrorKind::IoError,
    };
    IcebergLiteError::new(kind, String::new()).with_source(error)
}

fn storage_sql_error_code(error: &StorageError) -> PgSqlErrorCode {
    match error.kind() {
        StorageErrorKind::InvalidPath | StorageErrorKind::Configuration => {
            PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE
        }
        StorageErrorKind::NotFound => PgSqlErrorCode::ERRCODE_UNDEFINED_OBJECT,
        StorageErrorKind::Unsupported => {
            PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED
        }
        StorageErrorKind::Busy => PgSqlErrorCode::ERRCODE_LOCK_NOT_AVAILABLE,
        StorageErrorKind::ResourceExhausted => {
            PgSqlErrorCode::ERRCODE_CONFIGURATION_LIMIT_EXCEEDED
        }
        StorageErrorKind::Io
        | StorageErrorKind::Backend
        | StorageErrorKind::Cache
        | StorageErrorKind::CacheFillAborted => PgSqlErrorCode::ERRCODE_IO_ERROR,
        StorageErrorKind::Protocol
        | StorageErrorKind::ClosedHandle
        | StorageErrorKind::ExpiredCursor
        | StorageErrorKind::Conflict => PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
        StorageErrorKind::Ambiguous => PgSqlErrorCode::ERRCODE_IO_ERROR,
    }
}

fn iceberg_lite_sql_error_code(error: &IcebergLiteError) -> PgSqlErrorCode {
    let mut current = error.source();
    while let Some(source) = current {
        if let Some(rest_error) = source.downcast_ref::<RestError>() {
            return match rest_error.kind() {
                RestErrorKind::Unauthenticated => {
                    PgSqlErrorCode::ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION
                }
                RestErrorKind::Forbidden => {
                    PgSqlErrorCode::ERRCODE_INSUFFICIENT_PRIVILEGE
                }
                RestErrorKind::CommitConflict | RestErrorKind::Conflict => {
                    PgSqlErrorCode::ERRCODE_T_R_SERIALIZATION_FAILURE
                }
                RestErrorKind::RateLimited => {
                    PgSqlErrorCode::ERRCODE_CONFIGURATION_LIMIT_EXCEEDED
                }
                RestErrorKind::Server
                | RestErrorKind::Client
                | RestErrorKind::CommitStateUnknown
                | RestErrorKind::Unexpected => PgSqlErrorCode::ERRCODE_FDW_ERROR,
            };
        }
        if let Some(pg_error) = source.downcast_ref::<PgReportError>() {
            return pg_error.sql_error_code();
        }
        if let Some(storage_error) = source.downcast_ref::<StorageError>() {
            return storage_sql_error_code(storage_error);
        }
        if let Some(io_error) = source.downcast_ref::<io::Error>()
            && let Some(storage_error) = io_error
                .get_ref()
                .and_then(|inner| inner.downcast_ref::<StorageError>())
        {
            return storage_sql_error_code(storage_error);
        }
        current = source.source();
    }

    match error.kind() {
        IcebergLiteErrorKind::FeatureUnsupported => {
            PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED
        }
        // Object-store / file IO failure surfacing from the scan or writer.
        IcebergLiteErrorKind::IoError => PgSqlErrorCode::ERRCODE_IO_ERROR,
        // Unparseable or corrupted Iceberg metadata / data files.
        IcebergLiteErrorKind::DataInvalid => PgSqlErrorCode::ERRCODE_DATA_CORRUPTED,
        // Optimistic catalog commit lost the race to a concurrent update;
        // matches how managed-transaction commit conflicts are classified so the
        // executor can retry.
        IcebergLiteErrorKind::CatalogCommitConflicts => {
            PgSqlErrorCode::ERRCODE_T_R_SERIALIZATION_FAILURE
        }
        // Optimistic row-level validation found concurrent data changes. The
        // same Iceberg commit must not be retried transparently; PostgreSQL
        // aborts the transaction and lets the client rebuild it.
        IcebergLiteErrorKind::DataConflict => {
            PgSqlErrorCode::ERRCODE_T_R_SERIALIZATION_FAILURE
        }
        IcebergLiteErrorKind::TableNotFound => {
            PgSqlErrorCode::ERRCODE_UNDEFINED_TABLE
        }
        IcebergLiteErrorKind::TableAlreadyExists => {
            PgSqlErrorCode::ERRCODE_DUPLICATE_TABLE
        }
        IcebergLiteErrorKind::NamespaceNotFound => {
            PgSqlErrorCode::ERRCODE_INVALID_SCHEMA_NAME
        }
        IcebergLiteErrorKind::NamespaceAlreadyExists => {
            PgSqlErrorCode::ERRCODE_DUPLICATE_SCHEMA
        }
        IcebergLiteErrorKind::PreconditionFailed => {
            PgSqlErrorCode::ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE
        }
        // `Unexpected` and any future `#[non_exhaustive]` kind: an opaque
        // internal error with no more specific SQLSTATE.
        _ => PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
    }
}
