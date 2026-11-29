//! Conversion error model.

use std::borrow::Cow;

use arrow_schema::ArrowError;
use lagodb_core::datum::{
    DatumConversionError, DecimalCodecError, JsonValueError, Utf8ServerEncodingError,
};
use lagodb_core::diag::{PgReportError, SqlStateError};
use pgrx::datum::numeric_support::error::Error as PgNumericError;
use pgrx::prelude::PgSqlErrorCode;
use thiserror::Error;
use uuid::Error as UuidError;

/// Format-neutral conversion error, classified for SQLSTATE reporting through
/// [`SqlStateError`].
#[derive(Error, Debug)]
pub enum ArrowConversionError {
    /// A nested value cannot be represented as PostgreSQL JSONB.
    #[error(transparent)]
    JsonValue(#[from] JsonValueError),

    /// The column's Arrow `DataType` is not one this layer can materialize.
    #[error("column data type is not supported: {0}")]
    UnsupportedColumnType(Cow<'static, str>),

    /// The column's Arrow `DataType` is recognized but incompatible with the
    /// target PostgreSQL type (or the requested precision/scale/width).
    #[error("column data type '{0}' is incompatible: {1}")]
    IncompatibleColumnType(Cow<'static, str>, Cow<'static, str>),

    /// The physical Arrow array did not match the resolved column binding.
    #[error("arrow type mismatch: expected {0}")]
    ArrowTypeMismatch(Cow<'static, str>),

    /// A valid PostgreSQL value uses a feature this Arrow mapping does not
    /// support (such as multidimensional or non-1 lower-bound PostgreSQL arrays).
    #[error("unsupported conversion feature: {0}")]
    UnsupportedFeature(Cow<'static, str>),

    /// An error originating from the Arrow library itself.
    #[error(transparent)]
    ArrowError(#[from] ArrowError),

    /// A value could not be converted to/from its PostgreSQL datum form.
    #[error(transparent)]
    DatumConversion(DatumConversionError),

    /// Arrow or PostgreSQL input rejected a semantic value.
    #[error("invalid conversion input: {0}")]
    InvalidInput(Cow<'static, str>),

    /// A runtime value violated a data-domain constraint (such as varlena
    /// allocation limit or list offset bounds). Numeric codec ranges use
    /// [`Self::DecimalCodec`] to retain PostgreSQL's numeric SQLSTATE.
    #[error("{0}")]
    DataException(Cow<'static, str>),

    /// A binary value's length differs from its fixed-width target, reported
    /// as PostgreSQL reports a `bit(n)` length mismatch (`varbit.c`).
    #[error(
        "binary value has length {actual}, but the target fixed-width binary column requires {expected} bytes"
    )]
    FixedBinaryLength { actual: usize, expected: usize },

    /// A conversion-layer invariant violation. Surfacing one of these in
    /// production is a bug in `lagodb_arrow` or an unchecked caller contract
    /// violation, not a user data error.
    #[error("invariant violation in lagodb-arrow: {0}")]
    InvariantViolated(&'static str),

    /// A NUMERIC codec error. Its SQLSTATE is selected from the structured
    /// error rather than from a formatted message.
    #[error(transparent)]
    DecimalCodec(DecimalCodecError),

    /// A date/time value has no representation on the other side: outside
    /// PostgreSQL's range, outside the Arrow range, or an infinity. Reported
    /// with PostgreSQL's datetime out-of-range SQLSTATE.
    #[error("datetime value out of range: {0}")]
    DatetimeValueOutOfRange(Cow<'static, str>),

    /// A NUMERIC value could not be parsed or constructed.
    #[error(transparent)]
    NumericError(#[from] PgNumericError),

    /// A UUID value could not be constructed from its bytes.
    #[error(transparent)]
    UuidConversionError(#[from] UuidError),
}

/// Result alias for the conversion surface.
pub type ArrowConversionResult<T> = Result<T, ArrowConversionError>;

impl ArrowConversionError {
    #[inline]
    pub(crate) fn unsupported_column(msg: impl Into<Cow<'static, str>>) -> Self {
        Self::UnsupportedColumnType(msg.into())
    }

    #[inline]
    pub(crate) fn incompatible_column(
        arrow_type: impl Into<Cow<'static, str>>,
        reason: impl Into<Cow<'static, str>>,
    ) -> Self {
        Self::IncompatibleColumnType(arrow_type.into(), reason.into())
    }

    #[inline]
    pub(crate) fn unsupported_feature(msg: impl Into<Cow<'static, str>>) -> Self {
        Self::UnsupportedFeature(msg.into())
    }

    #[inline]
    pub(crate) fn invalid_input(msg: impl Into<Cow<'static, str>>) -> Self {
        Self::InvalidInput(msg.into())
    }

    #[inline]
    pub(crate) fn data_exception(msg: impl Into<Cow<'static, str>>) -> Self {
        Self::DataException(msg.into())
    }

    #[inline]
    pub(crate) fn datetime_out_of_range(msg: impl Into<Cow<'static, str>>) -> Self {
        Self::DatetimeValueOutOfRange(msg.into())
    }
}

impl SqlStateError for ArrowConversionError {
    fn sql_error_code(&self) -> PgSqlErrorCode {
        match self {
            Self::JsonValue(error) => error.sql_error_code(),
            Self::UnsupportedColumnType(_)
            | Self::IncompatibleColumnType(_, _)
            | Self::ArrowTypeMismatch(_) => PgSqlErrorCode::ERRCODE_DATATYPE_MISMATCH,
            Self::UnsupportedFeature(_) => {
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED
            }
            Self::DatumConversion(source) => source.sql_error_code(),
            Self::InvalidInput(_) => {
                PgSqlErrorCode::ERRCODE_INVALID_TEXT_REPRESENTATION
            }
            Self::DataException(_)
            | Self::NumericError(_)
            | Self::UuidConversionError(_) => PgSqlErrorCode::ERRCODE_DATA_EXCEPTION,
            Self::FixedBinaryLength { .. } => {
                PgSqlErrorCode::ERRCODE_STRING_DATA_LENGTH_MISMATCH
            }
            // 22008, which PostgreSQL also names
            // ERRCODE_DATETIME_VALUE_OUT_OF_RANGE; pgrx keeps one name per code.
            Self::DatetimeValueOutOfRange(_) => {
                PgSqlErrorCode::ERRCODE_DATETIME_FIELD_OVERFLOW
            }
            Self::ArrowError(_) | Self::InvariantViolated(_) => {
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR
            }
            Self::DecimalCodec(error) => match error {
                DecimalCodecError::ValueOutOfRange { .. } => {
                    PgSqlErrorCode::ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE
                }
                DecimalCodecError::InvalidBinaryRepresentation { .. } => {
                    PgSqlErrorCode::ERRCODE_INTERNAL_ERROR
                }
                DecimalCodecError::PrecisionOutOfRange { .. }
                | DecimalCodecError::ScaleOutOfRange { .. } => {
                    PgSqlErrorCode::ERRCODE_DATATYPE_MISMATCH
                }
            },
        }
    }

    fn pg_report_message(&self) -> Cow<'_, str> {
        match self {
            Self::JsonValue(error) => error.pg_report_message(),
            Self::DatumConversion(error) => error.pg_report_message(),
            Self::ArrowError(error) => Cow::Owned(error.to_string()),
            Self::DecimalCodec(error) => Cow::Owned(error.to_string()),
            Self::NumericError(error) => Cow::Owned(error.to_string()),
            Self::UuidConversionError(error) => Cow::Owned(error.to_string()),
            error => Cow::Owned(error.to_string()),
        }
    }

    fn append_pg_report_details(&self, details: &mut Vec<String>) {
        match self {
            Self::JsonValue(error) => error.append_pg_report_details(details),
            Self::DatumConversion(error) => error.append_pg_report_details(details),
            Self::ArrowError(_)
            | Self::DecimalCodec(_)
            | Self::NumericError(_)
            | Self::UuidConversionError(_) => {}
            error => error.append_untyped_pg_report_details(details),
        }
    }

    fn try_into_pg_report(self) -> Result<PgReportError, Self> {
        match self {
            Self::DatumConversion(error) => {
                error.try_into_pg_report().map_err(Self::DatumConversion)
            }
            error => Err(error),
        }
    }
}

impl From<DatumConversionError> for ArrowConversionError {
    fn from(error: DatumConversionError) -> Self {
        Self::DatumConversion(error)
    }
}

impl From<Utf8ServerEncodingError> for ArrowConversionError {
    fn from(error: Utf8ServerEncodingError) -> Self {
        Self::DatumConversion(error.into())
    }
}

/// Routes a [`DecimalCodecError`] to the conversion layer that matches its
/// cause: an unmappable column shape becomes a datatype mismatch, numeric
/// out-of-range data retains the numeric SQLSTATE, and malformed wire bytes
/// remain a codec error.
impl From<DecimalCodecError> for ArrowConversionError {
    fn from(err: DecimalCodecError) -> Self {
        match err {
            error @ DecimalCodecError::PrecisionOutOfRange { precision } => {
                Self::incompatible_column(
                    format!("decimal(precision={precision})"),
                    error.to_string(),
                )
            }
            error @ DecimalCodecError::ScaleOutOfRange { precision, scale } => {
                Self::incompatible_column(
                    format!("decimal({precision}, {scale})"),
                    error.to_string(),
                )
            }
            error @ (DecimalCodecError::ValueOutOfRange { .. }
            | DecimalCodecError::InvalidBinaryRepresentation { .. }) => {
                Self::DecimalCodec(error)
            }
        }
    }
}
