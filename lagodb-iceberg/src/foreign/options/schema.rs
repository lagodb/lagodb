use std::collections::HashMap;

use http::header::{HeaderName, HeaderValue};
use iceberg_lite::catalog::sqlite::SqliteCatalogBuilder;
use lagodb_core::storage::foreign::{ForeignOption, ForeignOptionView};
use pgrx::pg_sys;
use url::Url;

use super::super::error::IcebergFdwError;
use super::catalog_type::{CatalogType, REQUEST_VENDED_CREDENTIALS};
use super::table::{ForeignImportOptions, ForeignTableCreateOptions};

pub(super) const TABLE: &str = "table";
pub(super) const SCHEMA_ID: &str = "schema_id";
pub(super) const CREATE_REMOTE_IF_MISSING: &str = "create_remote_if_missing";
pub(super) const STRICT: &str = "strict";

#[derive(Clone, Copy)]
pub(in crate::foreign) enum OptionLayer {
    Wrapper,
    Server,
    Mapping,
    Table,
    Column,
    Import,
}

impl OptionLayer {
    pub(super) fn from_catalog(catalog: Option<pg_sys::Oid>) -> Self {
        match catalog {
            Some(oid) if oid == pg_sys::ForeignDataWrapperRelationId => Self::Wrapper,
            Some(oid) if oid == pg_sys::ForeignServerRelationId => Self::Server,
            Some(oid) if oid == pg_sys::UserMappingRelationId => Self::Mapping,
            Some(oid) if oid == pg_sys::ForeignTableRelationId => Self::Table,
            Some(oid) if oid == pg_sys::AttributeRelationId => Self::Column,
            None => Self::Import,
            Some(_) => Self::Wrapper,
        }
    }

    pub(super) fn accepts(self, name: &str) -> bool {
        match self {
            Self::Wrapper | Self::Column => false,
            Self::Import => name == STRICT,
            Self::Server => {
                CatalogType::Rest.accepts_server_option(name)
                    || CatalogType::Sqlite.accepts_server_option(name)
            }
            Self::Mapping => {
                matches!(
                    name,
                    "token"
                        | "credential"
                        | "oauth2-server-uri"
                        | "scope"
                        | "audience"
                        | "resource"
                ) || name.starts_with("header.")
            }
            Self::Table => {
                matches!(name, TABLE | SCHEMA_ID | CREATE_REMOTE_IF_MISSING)
            }
        }
    }

    pub(super) fn validate(
        self,
        options: ForeignOptionView<'_>,
    ) -> Result<(), IcebergFdwError> {
        match self {
            Self::Table => {
                ForeignTableCreateOptions::from_view(options)?;
            }
            Self::Import => {
                ForeignImportOptions::from_view(options)?;
            }
            _ => {
                ParsedOptions::from_view(self, options)?;
            }
        }
        Ok(())
    }
}

#[derive(Default)]
pub(in crate::foreign) struct ParsedOptions {
    pub(in crate::foreign) values: HashMap<String, String>,
}

impl ParsedOptions {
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

    fn validate_value(name: &str, value: &str) -> Result<(), IcebergFdwError> {
        match name {
            "uri" if CatalogType::from_uri(value) == CatalogType::Sqlite => {
                SqliteCatalogBuilder::database_path(value)?;
            }
            "uri" | "oauth2-server-uri" => {
                let url = Url::parse(value).map_err(|_| {
                    IcebergFdwError::invalid_option(name, "must be an absolute URL")
                })?;
                if !matches!(url.scheme(), "http" | "https") {
                    return Err(IcebergFdwError::invalid_option(
                        name,
                        "must use the http or https scheme",
                    ));
                }
                if !url.username().is_empty() || url.password().is_some() {
                    return Err(IcebergFdwError::invalid_option(
                        name,
                        "must not contain URI userinfo credentials",
                    ));
                }
            }
            "rest.auth.type"
                if !value.eq_ignore_ascii_case("none")
                    && !value.eq_ignore_ascii_case("oauth2") =>
            {
                return Err(IcebergFdwError::invalid_option(
                    name,
                    "must be none or oauth2",
                ));
            }
            REQUEST_VENDED_CREDENTIALS => {
                Self::parse_bool(name, value)?;
            }
            _ if name.starts_with("header.") => {
                HeaderName::from_bytes(&name.as_bytes()["header.".len()..]).map_err(
                    |_| {
                        IcebergFdwError::invalid_option(
                            name,
                            "has an invalid HTTP header name",
                        )
                    },
                )?;
                HeaderValue::from_str(value).map_err(|_| {
                    IcebergFdwError::invalid_option(
                        name,
                        "has an invalid HTTP header value",
                    )
                })?;
            }
            _ => {}
        }
        Ok(())
    }

    pub(in crate::foreign) fn from_view(
        layer: OptionLayer,
        options: ForeignOptionView<'_>,
    ) -> Result<Self, IcebergFdwError> {
        let mut parsed = Self::default();
        for option in options.iter() {
            let (name, value) = Self::decode_option(option)?;
            parsed.set(layer, name, value)?;
        }
        parsed.validate_required(layer)?;
        Ok(parsed)
    }

    fn set(
        &mut self,
        layer: OptionLayer,
        name: &str,
        value: &str,
    ) -> Result<(), IcebergFdwError> {
        if !layer.accepts(name) {
            return Err(IcebergFdwError::unsupported_option(name));
        }
        Self::ensure_non_empty(name, value)?;
        if name == "header." {
            return Err(IcebergFdwError::invalid_option(
                name,
                "must include a header name after header.",
            ));
        }
        Self::validate_value(name, value)?;
        let stored_name = if name.starts_with("header.") {
            name.to_ascii_lowercase()
        } else {
            name.to_owned()
        };
        if self.values.insert(stored_name, value.to_owned()).is_some() {
            return Err(Self::duplicate_error(name));
        }
        Ok(())
    }

    fn validate_required(&self, layer: OptionLayer) -> Result<(), IcebergFdwError> {
        let required: &[&str] = match layer {
            OptionLayer::Server => &["uri"],
            OptionLayer::Table => &[TABLE],
            OptionLayer::Wrapper
            | OptionLayer::Mapping
            | OptionLayer::Column
            | OptionLayer::Import => &[],
        };
        for &name in required {
            if !self.values.contains_key(name) {
                return Err(IcebergFdwError::MissingOption { name });
            }
        }
        Ok(())
    }
}
