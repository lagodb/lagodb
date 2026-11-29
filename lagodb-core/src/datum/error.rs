//! Errors shared by semantic values and PostgreSQL Datum codecs.

use std::error::Error;
use std::ffi::CStr;
use std::fmt;

use pgrx::pg_sys::{self, Oid};
use pgrx::prelude::PgSqlErrorCode;

use crate::diag::{PgError, PgReportError, SqlStateError};

/// A conversion failure that is distinct from SQL NULL.
///
/// `target` is PostgreSQL's spelling of the destination type, rendered where
/// the error is raised as `ereport` renders it with `format_type_be`.
#[derive(Debug)]
pub enum DatumConversionError {
    /// The Cell variant cannot represent the destination attribute.
    IncompatibleType { target: String },
    /// A numeric source cannot be narrowed to the target width.
    OutOfRange { target: String },
    /// Text input contains an invalid value for the destination input path.
    InvalidInput { target: String },
    /// A Cell row does not match the destination layout it was bound to.
    LayoutMismatch,
    /// The bound semantic conversion requires UTF-8 server encoding.
    UnsupportedServerEncoding { encoding: i32 },
    /// PostgreSQL raised an error while parsing or constructing a datum.
    Postgres(PgError),
}

/// The database encoding cannot satisfy a semantic UTF-8 conversion contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Utf8ServerEncodingError {
    pub(super) encoding: i32,
}

impl Utf8ServerEncodingError {
    #[inline]
    pub const fn encoding(self) -> i32 {
        self.encoding
    }
}

impl fmt::Display for Utf8ServerEncodingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "semantic UTF-8 conversion requires UTF-8 server encoding, found encoding {}",
            self.encoding
        )
    }
}

impl Error for Utf8ServerEncodingError {}

impl SqlStateError for Utf8ServerEncodingError {
    fn sql_error_code(&self) -> PgSqlErrorCode {
        PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED
    }
}

/// Constructors take the catalog type OID on the backend thread that raises
/// the error and look its name up then, so they belong on a failure path only:
/// build them lazily (`ok_or_else`), never as an eagerly evaluated argument.
impl DatumConversionError {
    #[inline]
    pub fn incompatible(target: Oid) -> Self {
        Self::IncompatibleType {
            target: Self::type_name(target),
        }
    }

    #[inline]
    pub fn out_of_range(target: Oid) -> Self {
        Self::OutOfRange {
            target: Self::type_name(target),
        }
    }

    #[inline]
    pub fn invalid_input(target: Oid) -> Self {
        Self::InvalidInput {
            target: Self::type_name(target),
        }
    }

    fn type_name(target: Oid) -> String {
        // SAFETY: the caller raises the error on the backend thread for a
        // bound catalog type; PostgreSQL returns a current-context C string
        // that is copied now.
        let name = unsafe { pg_sys::format_type_be(target) };
        unsafe { CStr::from_ptr(name) }
            .to_string_lossy()
            .into_owned()
    }
}

impl fmt::Display for DatumConversionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IncompatibleType { target } => {
                write!(f, "Cell cannot be represented by PostgreSQL type {target}")
            }
            Self::OutOfRange { target } => {
                write!(f, "Cell value is out of range for PostgreSQL type {target}")
            }
            Self::InvalidInput { target } => {
                write!(f, "Cell text is invalid for PostgreSQL type {target}")
            }
            Self::LayoutMismatch => f.write_str(
                "Cell row does not match the destination layout it was bound to",
            ),
            Self::UnsupportedServerEncoding { encoding } => write!(
                f,
                "semantic UTF-8 conversion requires UTF-8 server encoding, found encoding {}",
                encoding
            ),
            Self::Postgres(error) => error.fmt(f),
        }
    }
}

impl Error for DatumConversionError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Postgres(error) => Some(error),
            _ => None,
        }
    }
}

impl From<PgError> for DatumConversionError {
    #[inline]
    fn from(error: PgError) -> Self {
        Self::Postgres(error)
    }
}

impl From<Utf8ServerEncodingError> for DatumConversionError {
    #[inline]
    fn from(error: Utf8ServerEncodingError) -> Self {
        Self::UnsupportedServerEncoding {
            encoding: error.encoding(),
        }
    }
}

impl SqlStateError for DatumConversionError {
    fn sql_error_code(&self) -> PgSqlErrorCode {
        match self {
            Self::IncompatibleType { .. } => {
                PgSqlErrorCode::ERRCODE_DATATYPE_MISMATCH
            }
            Self::OutOfRange { .. } => {
                PgSqlErrorCode::ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE
            }
            Self::InvalidInput { .. } => {
                PgSqlErrorCode::ERRCODE_INVALID_TEXT_REPRESENTATION
            }
            Self::UnsupportedServerEncoding { .. } => {
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED
            }
            Self::LayoutMismatch => PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            Self::Postgres(error) => error.sql_error_code(),
        }
    }

    fn try_into_pg_report(self) -> Result<PgReportError, Self> {
        match self {
            Self::Postgres(error) => Ok(PgReportError::from_pg_error(error)),
            error => Err(error),
        }
    }
}
