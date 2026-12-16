//! Generic decoding and primitive parsing helpers for PostgreSQL foreign
//! options.

use lagodb_core::storage::foreign::{ForeignOption, ForeignOptionView};

use crate::foreign::error::IcebergFdwError;

pub(super) struct OptionParser;

impl OptionParser {
    pub(super) fn decode_option<'a>(
        option: ForeignOption<'a>,
    ) -> Result<(&'a str, &'a str), IcebergFdwError> {
        let name =
            option
                .name()
                .to_str()
                .map_err(|_| IcebergFdwError::InvalidUtf8 {
                    subject: "foreign option name",
                })?;
        let value = option
            .value_str()
            .map_err(|_| IcebergFdwError::InvalidUtf8 {
                subject: "foreign option value",
            })?;
        Ok((name, value))
    }

    pub(super) fn ensure_non_empty(
        name: &str,
        value: &str,
    ) -> Result<(), IcebergFdwError> {
        if value.is_empty() {
            return Err(IcebergFdwError::invalid_option(name, "must not be empty"));
        }
        Ok(())
    }

    pub(super) fn duplicate_error(name: &str) -> IcebergFdwError {
        IcebergFdwError::invalid_option(name, "must not be specified more than once")
    }

    pub(super) fn parse_bool(
        name: &str,
        value: &str,
    ) -> Result<bool, IcebergFdwError> {
        if value.eq_ignore_ascii_case("true") {
            Ok(true)
        } else if value.eq_ignore_ascii_case("false") {
            Ok(false)
        } else {
            Err(IcebergFdwError::invalid_option(
                name,
                "must be true or false",
            ))
        }
    }

    pub(super) fn parse_schema_id(
        name: &str,
        value: &str,
    ) -> Result<i32, IcebergFdwError> {
        match value.parse::<i32>() {
            Ok(id) if id >= 0 => Ok(id),
            _ => Err(IcebergFdwError::invalid_option(
                name,
                "must be a non-negative 32-bit integer",
            )),
        }
    }

    pub(super) fn reject_all(
        options: ForeignOptionView<'_>,
    ) -> Result<(), IcebergFdwError> {
        if let Some(option) = options.iter().next() {
            let (name, _value) = Self::decode_option(option)?;
            return Err(IcebergFdwError::unsupported_option(name));
        }
        Ok(())
    }
}
