//! Server and user-mapping option parsing shared by DDL validation and runtime
//! catalog binding.

use std::collections::HashMap;

use http::header::{HeaderName, HeaderValue};
use iceberg_lite::catalog::sqlite::SqliteCatalogBuilder;
use iceberg_lite::io::Storage;
use lagodb_core::storage::foreign::ForeignOptionView;
use url::Url;

use super::catalog_type::{CatalogType, REQUEST_VENDED_CREDENTIALS};
use super::parse::OptionParser;
use crate::foreign::error::IcebergFdwError;
use crate::storage::LocalStorage;

const VENDED_CREDENTIALS_HEADER: &str = "header.x-iceberg-access-delegation";

/// Non-secret server options shared by DDL validation and runtime binding.
/// PostgreSQL identity and user-mapping credentials belong to `ResolvedCatalogConfig`.
pub(in crate::foreign) struct CatalogServerOptions {
    catalog_type: CatalogType,
    properties: HashMap<String, String>,
}

impl CatalogServerOptions {
    pub(in crate::foreign) fn from_view(
        options: ForeignOptionView<'_>,
    ) -> Result<Self, IcebergFdwError> {
        let mut properties = HashMap::new();
        for option in options.iter() {
            let (name, value) = OptionParser::decode_option(option)?;
            if !Self::accepts_any_server_option(name) {
                return Err(IcebergFdwError::unsupported_option(name));
            }
            OptionParser::ensure_non_empty(name, value)?;
            Self::validate_value(name, value)?;
            if properties
                .insert(name.to_owned(), value.to_owned())
                .is_some()
            {
                return Err(OptionParser::duplicate_error(name));
            }
        }
        if !properties.contains_key("uri") {
            return Err(IcebergFdwError::MissingOption { name: "uri" });
        }
        // Individual value checks already accepted either a sqlite: URI or an
        // HTTP(S) URL. Classify it without reparsing or changing the string.
        let catalog_type = CatalogType::from_uri(&properties["uri"]);
        for name in properties.keys() {
            if !catalog_type.accepts_server_option(name) {
                return Err(IcebergFdwError::unsupported_option(name.as_str()));
            }
        }
        if catalog_type == CatalogType::Sqlite {
            for name in ["catalog_name", "warehouse"] {
                if !properties.contains_key(name) {
                    return Err(IcebergFdwError::MissingOption { name });
                }
            }
            if properties["catalog_name"].trim().is_empty() {
                return Err(IcebergFdwError::invalid_option(
                    "catalog_name",
                    "must not be blank",
                ));
            }
            // Use the same path rules as the catalog's local storage adapter.
            // Resolving a URI performs no filesystem I/O.
            LocalStorage::with_wal(false)
                .with_absolute_paths()
                .resolve_uri(&properties["warehouse"])?;
        }
        Ok(Self {
            catalog_type,
            properties,
        })
    }

    pub(super) fn catalog_type(&self) -> CatalogType {
        self.catalog_type
    }

    /// The FDW validator receives options and the PG catalog OID, not server TYPE.
    /// Runtime binding checks TYPE against the same parsed configuration.
    pub(in crate::foreign) fn validate_type(
        &self,
        expected: CatalogType,
    ) -> Result<(), IcebergFdwError> {
        if self.catalog_type != expected {
            let reason = match expected {
                CatalogType::Rest => "REST server requires an HTTP or HTTPS URI",
                CatalogType::Sqlite => "SQLite server requires a sqlite: URI",
            };
            return Err(IcebergFdwError::invalid_option("uri", reason));
        }
        Ok(())
    }

    pub(in crate::foreign) fn into_properties(mut self) -> HashMap<String, String> {
        if self.catalog_type == CatalogType::Rest {
            let request_vended_credentials = self
                .properties
                .remove(REQUEST_VENDED_CREDENTIALS)
                .is_none_or(|value| value.eq_ignore_ascii_case("true"));
            if request_vended_credentials {
                self.properties.insert(
                    VENDED_CREDENTIALS_HEADER.to_owned(),
                    "vended-credentials".to_owned(),
                );
            }
        }
        self.properties
    }

    pub(super) fn accepts_mapping_option(name: &str) -> bool {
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

    pub(in crate::foreign) fn parse_mapping_properties(
        options: ForeignOptionView<'_>,
    ) -> Result<HashMap<String, String>, IcebergFdwError> {
        let mut properties = HashMap::new();
        for option in options.iter() {
            let (name, value) = OptionParser::decode_option(option)?;
            if !Self::accepts_mapping_option(name) {
                return Err(IcebergFdwError::unsupported_option(name));
            }
            OptionParser::ensure_non_empty(name, value)?;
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
            if properties.insert(stored_name, value.to_owned()).is_some() {
                return Err(OptionParser::duplicate_error(name));
            }
        }
        Ok(properties)
    }

    fn accepts_any_server_option(name: &str) -> bool {
        CatalogType::Rest.accepts_server_option(name)
            || CatalogType::Sqlite.accepts_server_option(name)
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
                OptionParser::parse_bool(name, value)?;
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
}
