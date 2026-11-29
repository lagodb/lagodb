use pgrx::{
    PgTryBuilder,
    pg_sys::{
        self,
        panic::{CaughtError, ErrorReport, ErrorReportWithLevel, ErrorReportable},
    },
    prelude::*,
};
use std::borrow::Cow;
use std::fmt::{Display, Formatter};
use std::panic::AssertUnwindSafe;
use thiserror::Error;

use super::chain::ErrorChain;

/// Small owning handle for a PostgreSQL [`ErrorReport`].
///
/// `ErrorReport` is too large to use directly as the `Err` variant of public
/// callback results. This wrapper boxes the report and keeps a single outer
/// [`PgSqlErrorCode`] in sync with [`Self::into_report`] / [`Self::report`].
///
/// The boxed report retains message, DETAIL, and HINT. File/line location from
/// the original construction is not preserved across [`Self::into_report`];
/// reporting uses a fresh caller location from the rebuild.
#[derive(Debug)]
pub struct PgReportError {
    sqlerrcode: PgSqlErrorCode,
    report: Box<ErrorReport>,
}

impl PgReportError {
    /// Preserve an error caught by a provider-owned `PgTryBuilder` so it can
    /// travel through the provider Result path to the single outer report.
    pub fn from_caught(err: CaughtError) -> Self {
        Self::from_pg_error(PgError::from_caught(err))
    }

    /// Run a PostgreSQL operation and return any ERROR it raises as a value.
    ///
    /// `errfinish` clears `InterruptHoldoffCount` on the assumption that the
    /// handler sits outside every holdoff. This caller keeps running inside the
    /// holdoff it entered with, so the count is restored before returning.
    pub fn capture<T>(operation: impl FnOnce() -> T) -> Result<T, Self> {
        // SAFETY: the counter is backend-local and read on the backend thread.
        let holdoff = unsafe { pg_sys::InterruptHoldoffCount };
        PgTryBuilder::new(AssertUnwindSafe(|| Ok(operation())))
            .catch_others(|error| {
                // SAFETY: as above; this is the value the caller entered with.
                unsafe { pg_sys::InterruptHoldoffCount = holdoff };
                Err(Self::from_caught(error))
            })
            .execute()
    }

    /// Build from a domain error. A PostgreSQL report captured below `err`
    /// keeps its structured fields; any other error uses its SQLSTATE, its
    /// explicit report projection as the message and DETAIL source chain.
    pub fn from_domain_error<E>(err: E) -> Self
    where
        E: SqlStateError + std::error::Error + std::fmt::Display,
    {
        err.try_into_pg_report().unwrap_or_else(|err| {
            super::report::PgReportParts::from_domain_error(&err)
                .into_pg_report_error()
        })
    }

    /// Build from a primary message only (no DETAIL).
    #[inline]
    pub fn from_message(
        sqlerrcode: PgSqlErrorCode,
        message: impl Into<String>,
    ) -> Self {
        Self::from_parts(sqlerrcode, message, None, None)
    }

    /// Build with optional PostgreSQL DETAIL/HINT lines.
    #[inline]
    pub fn from_parts(
        sqlerrcode: PgSqlErrorCode,
        message: impl Into<String>,
        detail: Option<String>,
        hint: Option<String>,
    ) -> Self {
        let mut report = ErrorReport::new(sqlerrcode, message.into(), "");
        if let Some(detail) = detail {
            report = report.set_detail(detail);
        }
        if let Some(hint) = hint {
            report = report.set_hint(hint);
        }
        Self {
            sqlerrcode,
            report: Box::new(report),
        }
    }

    #[inline]
    pub fn sql_error_code(&self) -> PgSqlErrorCode {
        self.sqlerrcode
    }

    #[inline]
    pub fn message(&self) -> &str {
        self.report.message()
    }

    #[inline]
    pub fn detail(&self) -> Option<&str> {
        self.report.detail()
    }

    #[inline]
    pub fn hint(&self) -> Option<&str> {
        self.report.hint()
    }

    /// Rebuild the report using the outer SQLSTATE so reporting and hook conversion stay consistent.
    #[inline]
    pub fn into_report(self) -> ErrorReport {
        let Self { sqlerrcode, report } = self;
        let mut out = ErrorReport::new(sqlerrcode, report.message().to_string(), "");
        if let Some(detail) = report.detail() {
            out = out.set_detail(detail.to_string());
        }
        if let Some(hint) = report.hint() {
            out = out.set_hint(hint.to_string());
        }
        out
    }

    /// Add complete PostgreSQL DETAIL sentences without changing a captured
    /// primary message, SQLSTATE, or HINT.
    pub fn with_context_detail(
        self,
        context_detail: impl Display,
        cleanup_detail: Option<String>,
    ) -> Self {
        let sqlerrcode = self.sql_error_code();
        let report = self.into_report();
        let detail = join_error_details([
            report.detail().map(str::to_owned),
            Some(context_detail.to_string()),
            cleanup_detail,
        ]);
        Self::from_parts(
            sqlerrcode,
            report.message().to_owned(),
            detail,
            report.hint().map(str::to_owned),
        )
    }

    #[inline]
    pub fn report(self) -> ! {
        Self::raise(self.into_report())
    }

    /// Raise an already-structured report at a core-owned PostgreSQL boundary.
    #[inline]
    pub(crate) fn raise(report: ErrorReport) -> ! {
        report.report(PgLogLevel::ERROR);
        // pgrx guarantees that ERROR reporting does not return, but its
        // `ErrorReport::report` signature is `()` rather than `!`.
        unreachable!()
    }

    /// Preserve a PostgreSQL error's structured SQLSTATE, DETAIL, and HINT.
    pub fn from_pg_error(error: PgError) -> Self {
        match error {
            PgError::PostgresError(report) => Self::from_parts(
                report.sql_error_code(),
                report.message().to_owned(),
                report.detail().map(str::to_owned),
                report.hint().map(str::to_owned),
            ),
            PgError::NulError(error) => Self::from_message(
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                error.to_string(),
            ),
        }
    }
}

impl<E> From<E> for PgReportError
where
    E: SqlStateError + std::error::Error + std::fmt::Display,
{
    #[inline]
    fn from(value: E) -> Self {
        Self::from_domain_error(value)
    }
}

impl From<PgError> for PgReportError {
    #[inline]
    fn from(error: PgError) -> Self {
        Self::from_pg_error(error)
    }
}

impl Display for PgReportError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(self.report.as_ref(), f)
    }
}

impl std::error::Error for PgReportError {}

/// Format the full `std::error::Error::source` chain (excluding the top-level error).
pub fn error_source_chain_detail<E>(err: &E) -> Option<String>
where
    E: std::error::Error + ?Sized,
{
    let lines: Vec<String> =
        ErrorChain::causes(err).map(ToString::to_string).collect();
    (!lines.is_empty()).then(|| lines.join("\n"))
}

/// Join optional DETAIL fragments with newlines, skipping `None` and empty strings.
pub fn join_error_details(
    parts: impl IntoIterator<Item = Option<String>>,
) -> Option<String> {
    let lines: Vec<String> = parts
        .into_iter()
        .flatten()
        .filter(|line| !line.is_empty())
        .collect();
    (!lines.is_empty()).then(|| lines.join("\n"))
}

/// Build a PostgreSQL [`ErrorReport`] from a domain error, as
/// [`PgReportError::from_domain_error`] does.
pub fn domain_error_report<E>(err: E) -> ErrorReport
where
    E: SqlStateError + std::error::Error + std::fmt::Display,
{
    PgReportError::from_domain_error(err).into_report()
}

/// Error types that can choose the PostgreSQL SQLSTATE used when reporting.
pub trait SqlStateError: std::error::Error + Send + Sync + 'static {
    fn sql_error_code(&self) -> PgSqlErrorCode {
        PgSqlErrorCode::ERRCODE_INTERNAL_ERROR
    }

    /// Primary PostgreSQL message for this error.
    ///
    /// Transparent adapters override this by delegating to their source.
    /// Non-transparent errors keep their own factual [`Display`] output.
    fn pg_report_message(&self) -> Cow<'_, str> {
        self.pg_report_transparent_source().map_or_else(
            || Cow::Owned(self.to_string()),
            |source| source.pg_report_message(),
        )
    }

    /// Domain source represented transparently by this adapter, if any.
    ///
    /// Returning it delegates both primary and DETAIL projection without
    /// relying on equality or substring comparisons between formatted text.
    fn pg_report_transparent_source(&self) -> Option<&dyn SqlStateError> {
        None
    }

    /// Append the causes represented in PostgreSQL DETAIL.
    ///
    /// A transparent adapter delegates to its source's projection; any other
    /// error contributes its plain `source` chain. Override only for a source
    /// whose `Display` cannot be used as is, and keep delegating transparent
    /// sources from the override.
    fn append_pg_report_details(&self, details: &mut Vec<String>) {
        if let Some(source) = self.pg_report_transparent_source() {
            source.append_pg_report_details(details);
        } else {
            self.append_untyped_pg_report_details(details);
        }
    }

    /// Append a plain [`std::error::Error`] source chain when no nested
    /// [`SqlStateError`] projection is available.
    fn append_untyped_pg_report_details(&self, details: &mut Vec<String>) {
        details.extend(ErrorChain::causes(self).map(ToString::to_string));
    }

    /// Hand back a PostgreSQL report captured below this error, or return the
    /// error unchanged.
    ///
    /// Every core boundary conversion asks this first, so a captured report
    /// keeps its SQLSTATE, message, DETAIL and HINT as structured fields. Any
    /// other error uses [`Self::pg_report_message`] and
    /// [`Self::append_pg_report_details`]. Domain variants implement it only
    /// when they carry a captured report, and may extract only when their
    /// SQLSTATE is that report's. Framework carriers may return the report
    /// produced by their structured boundary assembler.
    fn try_into_pg_report(self) -> Result<PgReportError, Self>
    where
        Self: Sized,
    {
        Err(self)
    }
}

/// A boxed domain error is an error, as std's `Box<T: Error>` impl provides
/// for sized `T`: it renders and continues its chain as the boxed error, so a
/// framework carrier can keep a provider error typed as `#[source]`.
impl std::error::Error for Box<dyn SqlStateError> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        (**self).source()
    }
}

#[derive(Debug)]
pub enum PgErrorSource {
    Postgres,
    ErrorReport,
    RustPanic,
}

impl Display for PgErrorSource {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Postgres => f.write_str("postgres"),
            Self::ErrorReport => f.write_str("error_report"),
            Self::RustPanic => f.write_str("rust_panic"),
        }
    }
}

/// Owned PostgreSQL error data captured at the FFI boundary.
#[derive(Debug)]
pub struct PgErrorReport {
    source: PgErrorSource,
    level: PgLogLevel,
    sql_error_code: PgSqlErrorCode,
    message: String,
    detail: Option<String>,
    hint: Option<String>,
    file: String,
    line: u32,
    function_name: Option<String>,
}

impl PgErrorReport {
    pub(crate) fn from_caught(err: CaughtError) -> Self {
        match err {
            CaughtError::PostgresError(report) => {
                Self::from_error_report(PgErrorSource::Postgres, report)
            }
            CaughtError::ErrorReport(report) => {
                Self::from_error_report(PgErrorSource::ErrorReport, report)
            }
            CaughtError::RustPanic { ereport, .. } => {
                Self::from_error_report(PgErrorSource::RustPanic, ereport)
            }
        }
    }

    fn from_error_report(
        source: PgErrorSource,
        report: ErrorReportWithLevel,
    ) -> Self {
        Self {
            source,
            level: report.level(),
            sql_error_code: report.sql_error_code(),
            message: report.message().to_string(),
            detail: report.detail().map(str::to_string),
            hint: report.hint().map(str::to_string),
            file: report.file().to_string(),
            line: report.line_number(),
            function_name: report.function_name().map(str::to_string),
        }
    }

    #[inline]
    pub fn sql_error_code(&self) -> PgSqlErrorCode {
        self.sql_error_code
    }

    #[inline]
    pub fn message(&self) -> &str {
        &self.message
    }

    #[inline]
    pub fn detail(&self) -> Option<&str> {
        self.detail.as_deref()
    }

    #[inline]
    pub fn hint(&self) -> Option<&str> {
        self.hint.as_deref()
    }

    #[inline]
    pub(crate) fn is_tuple_concurrency_conflict(&self) -> bool {
        // PostgreSQL's `simple_heap_update` reports TM_Updated/TM_Deleted from
        // the `CatalogTupleUpdate` path as generic ERRORs without a dedicated
        // SQLSTATE. While we keep the structured error report, the message is
        // still the only discriminator available unless we replace this path
        // with a lower-level catalog update implementation that preserves
        // constraints and index maintenance.
        matches!(
            self.message.as_str(),
            "tuple concurrently updated" | "tuple concurrently deleted"
        )
    }
}

impl Display for PgErrorReport {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} {:?} {}: {}",
            self.source, self.level, self.sql_error_code, self.message
        )?;

        if let Some(detail) = &self.detail {
            write!(f, "\nDETAIL: {detail}")?;
        }
        if let Some(hint) = &self.hint {
            write!(f, "\nHINT: {hint}")?;
        }

        write!(f, "\nLOCATION: {}", self.file)?;
        if self.line != 0 {
            write!(f, ":{}", self.line)?;
        }
        if let Some(function_name) = &self.function_name {
            write!(f, " {function_name}")?;
        }

        Ok(())
    }
}

/// PostgreSQL diagnostics captured at the FFI boundary.
///
/// This is not a domain error, so it deliberately does not implement
/// [`SqlStateError`]: the blanket conversions for that trait would format the
/// captured report into a new primary message. It converts to [`PgReportError`]
/// instead, which keeps PostgreSQL's own message.
#[derive(Error, Debug)]
pub enum PgError {
    #[error("invalid string contains a NUL byte")]
    NulError(#[from] std::ffi::NulError),

    #[error("Postgres error: {0}")]
    PostgresError(Box<PgErrorReport>),
}

impl PgError {
    #[inline]
    pub(crate) fn from_caught(err: CaughtError) -> Self {
        Self::PostgresError(Box::new(PgErrorReport::from_caught(err)))
    }

    #[inline]
    pub fn sql_error_code(&self) -> PgSqlErrorCode {
        match self {
            Self::PostgresError(report) => report.sql_error_code(),
            Self::NulError(_) => PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
        }
    }

    #[inline]
    pub(crate) fn is_tuple_concurrency_conflict(&self) -> bool {
        match self {
            Self::PostgresError(report) => report.is_tuple_concurrency_conflict(),
            Self::NulError(_) => false,
        }
    }
}

/// Capture a PostgreSQL error caught by `PgTryBuilder` as [`PgError`].
///
/// The report constructor remains private; dependent crates only need this
/// stable diagnostic bridge and must not construct or reclassify reports.
impl From<CaughtError> for PgError {
    #[inline]
    fn from(err: CaughtError) -> Self {
        Self::from_caught(err)
    }
}

pub trait ReportableError {
    type Output;

    fn report_unwrap(self) -> Self::Output;
}

impl<T, E: Into<ErrorReport>> ReportableError for Result<T, E> {
    type Output = T;

    fn report_unwrap(self) -> Self::Output {
        self.map_err(|e| e.into()).unwrap_or_report()
    }
}

impl<T> ReportableError for Result<T, PgReportError> {
    type Output = T;

    fn report_unwrap(self) -> Self::Output {
        match self {
            Ok(value) => value,
            Err(error) => error.report(),
        }
    }
}
