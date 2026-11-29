//! PostgreSQL report projection for structured framework errors.

use std::borrow::Cow;
use std::error::Error as StdError;
use std::ffi::CStr;
use std::fmt::{Display, Formatter};

use pgrx::pg_sys::panic::ErrorReport;
use pgrx::prelude::PgSqlErrorCode;

use super::chain::ErrorChain;
use super::error::{PgReportError, SqlStateError, join_error_details};

/// Owned fields that can cross from a domain error into PostgreSQL's report
/// type.
///
/// Domain errors keep their own kind and source chain. This type only owns the
/// structured fields that PostgreSQL can receive at the FFI boundary, so the
/// boundary conversion is shared without creating a global domain-error enum.
#[derive(Debug)]
pub(crate) struct PgReportParts {
    pub(crate) sqlerrcode: PgSqlErrorCode,
    pub(crate) message: String,
    pub(crate) detail: Option<String>,
    pub(crate) hint: Option<String>,
}

impl PgReportParts {
    #[inline]
    pub(crate) fn new(
        sqlerrcode: PgSqlErrorCode,
        message: impl Into<String>,
        detail: Option<String>,
        hint: Option<String>,
    ) -> Self {
        Self {
            sqlerrcode,
            message: message.into(),
            detail,
            hint,
        }
    }

    #[inline]
    pub(crate) fn from_pg_report_error(error: PgReportError) -> Self {
        let sqlerrcode = error.sql_error_code();
        let report = error.into_report();
        Self::new(
            sqlerrcode,
            report.message().to_owned(),
            report.detail().map(str::to_owned),
            report.hint().map(str::to_owned),
        )
    }

    pub(crate) fn from_domain_error(error: &dyn SqlStateError) -> Self {
        let message = error.pg_report_message().into_owned();
        let mut details = Vec::new();
        error.append_pg_report_details(&mut details);
        let detail = join_error_details(details.into_iter().map(Some));
        Self::new(error.sql_error_code(), message, detail, None)
    }

    #[inline]
    pub(crate) fn into_error_report(self) -> ErrorReport {
        let Self {
            sqlerrcode,
            message,
            detail,
            hint,
        } = self;
        let mut report = ErrorReport::new(sqlerrcode, message, "");
        if let Some(detail) = detail {
            report = report.set_detail(detail);
        }
        if let Some(hint) = hint {
            report = report.set_hint(hint);
        }
        report
    }

    /// Flatten into one message for a boundary that takes no DETAIL: the
    /// primary message followed by each DETAIL line, as `message: detail`.
    /// HINT is left out.
    pub(crate) fn into_message_line(self) -> String {
        let Self {
            mut message,
            detail,
            ..
        } = self;
        for line in detail.iter().flat_map(|detail| detail.lines()) {
            message.push_str(": ");
            message.push_str(line);
        }
        message
    }

    #[inline]
    pub(crate) fn into_pg_report_error(self) -> PgReportError {
        let Self {
            sqlerrcode,
            message,
            detail,
            hint,
        } = self;
        PgReportError::from_parts(sqlerrcode, message, detail, hint)
    }
}

impl Display for PgReportParts {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

/// Value exposed as the primary PostgreSQL message by a structured error.
pub(crate) enum PgReportSubject<'a> {
    /// A message already owned by the error.
    Message(&'a str),
    /// A provider/domain error with an explicit PostgreSQL projection.
    Domain(&'a dyn SqlStateError),
    /// A framework-private leaf error whose display is the primary message.
    Error(&'a (dyn StdError + 'static)),
    /// Another framework carrier that already selected its report subject.
    Nested(&'a dyn PgReportableError),
}

impl<'a> PgReportSubject<'a> {
    fn message(self) -> Cow<'a, str> {
        match self {
            Self::Message(message) => Cow::Borrowed(message),
            Self::Domain(error) => error.pg_report_message(),
            Self::Error(error) => Cow::Owned(error.to_string()),
            Self::Nested(error) => error.report_message(),
        }
    }

    fn append_details(self, details: &mut Vec<String>) {
        match self {
            Self::Message(_) => {}
            Self::Domain(error) => error.append_pg_report_details(details),
            Self::Error(error) => {
                details.extend(ErrorChain::causes(error).map(ToString::to_string))
            }
            Self::Nested(error) => error.append_report_subject_details(details),
        }
    }
}

/// Framework context rendered into PostgreSQL DETAIL until pgrx exposes a
/// structured CONTEXT setter.
pub(crate) struct ReportContextFrame<'a> {
    component: ReportComponent,
    provider: &'a CStr,
    activity: &'static str,
}

enum ReportComponent {
    ForeignDataWrapper,
    CustomScan,
    TableMaintenance,
}

impl<'a> ReportContextFrame<'a> {
    pub(crate) const fn foreign_data_wrapper(
        provider: &'a CStr,
        activity: &'static str,
    ) -> Self {
        Self {
            component: ReportComponent::ForeignDataWrapper,
            provider,
            activity,
        }
    }

    pub(crate) const fn custom_scan(
        provider: &'a CStr,
        activity: &'static str,
    ) -> Self {
        Self {
            component: ReportComponent::CustomScan,
            provider,
            activity,
        }
    }

    pub(crate) const fn table_maintenance(
        provider: &'a CStr,
        activity: &'static str,
    ) -> Self {
        Self {
            component: ReportComponent::TableMaintenance,
            provider,
            activity,
        }
    }

    pub(crate) fn into_detail(self) -> String {
        let component = match self.component {
            ReportComponent::ForeignDataWrapper => "Foreign-data wrapper",
            ReportComponent::CustomScan => "Custom scan provider",
            ReportComponent::TableMaintenance => "Table-maintenance provider",
        };
        format!(
            "{component} {:?} failed while {}.",
            self.provider, self.activity
        )
    }
}

/// Shared PostgreSQL-boundary reporting behavior for structured errors.
///
/// Domain errors provide their structured PostgreSQL projection through
/// [`SqlStateError`]. Framework carriers select a [`PgReportSubject`] and add
/// callback metadata through [`Self::append_report_context`]. This keeps
/// framework context out of the primary message without discarding the typed
/// error hierarchy.
pub(crate) trait PgReportableError: SqlStateError + Display {
    fn report_subject(&self) -> PgReportSubject<'_>;

    fn report_message(&self) -> Cow<'_, str> {
        self.report_subject().message()
    }

    fn append_report_subject_details(&self, details: &mut Vec<String>) {
        self.report_subject().append_details(details);
    }

    fn append_nested_report_extras(
        &self,
        _details: &mut Vec<String>,
        _hints: &mut Vec<String>,
    ) {
    }

    fn append_report_context(&self, _details: &mut Vec<String>) {}

    fn append_report_details(
        &self,
        details: &mut Vec<String>,
        hints: &mut Vec<String>,
    ) {
        self.append_report_subject_details(details);
        self.append_nested_report_extras(details, hints);
        self.append_report_context(details);
    }

    fn report_parts(&self) -> PgReportParts {
        let message = self.report_message();
        let mut details = Vec::new();
        let mut hints = Vec::new();
        self.append_report_details(&mut details, &mut hints);

        PgReportParts::new(
            self.sql_error_code(),
            message.into_owned(),
            join_error_details(details.into_iter().map(Some)),
            join_error_details(hints.into_iter().map(Some)),
        )
    }

    fn into_error_report(self) -> ErrorReport
    where
        Self: Sized,
    {
        self.report_parts().into_error_report()
    }
}
