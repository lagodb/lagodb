//! Server catalog types, option membership, privilege checks, and credential
//! rules shared by DDL and runtime binding.

use std::collections::HashMap;
use std::ffi::CStr;

use pgrx::pg_sys;

use crate::foreign::error::IcebergFdwError;

pub(super) const REQUEST_VENDED_CREDENTIALS: &str = "request_vended_credentials";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::foreign) enum CatalogType {
    Rest,
    Sqlite,
}

impl CatalogType {
    fn server_type(
        server: &pg_sys::ForeignServer,
    ) -> Result<Option<&str>, IcebergFdwError> {
        if server.servertype.is_null() {
            return Ok(None);
        }
        // SAFETY: GetForeignServer supplies a live, terminated type string.
        unsafe { CStr::from_ptr(server.servertype) }
            .to_str()
            .map(Some)
            .map_err(|_| IcebergFdwError::InvalidUtf8 {
                subject: "foreign server type",
            })
    }

    fn from_name(name: &str) -> Option<Self> {
        match name {
            "rest" => Some(Self::Rest),
            "sqlite" => Some(Self::Sqlite),
            _ => None,
        }
    }

    pub(in crate::foreign) fn from_server(
        server: &pg_sys::ForeignServer,
    ) -> Result<Self, IcebergFdwError> {
        let server_type = Self::server_type(server)?;
        server_type.and_then(Self::from_name).ok_or_else(|| {
            IcebergFdwError::InvalidCatalogType {
                actual: server_type.unwrap_or("<unspecified>").to_owned(),
            }
        })
    }

    pub(super) fn from_server_optional(
        server: &pg_sys::ForeignServer,
    ) -> Result<Option<Self>, IcebergFdwError> {
        Ok(Self::server_type(server)?.and_then(Self::from_name))
    }

    pub(super) fn from_uri(uri: &str) -> Self {
        if uri.starts_with("sqlite:") {
            Self::Sqlite
        } else {
            Self::Rest
        }
    }

    pub(super) fn check_server_privileges(self) -> Result<(), IcebergFdwError> {
        if self != Self::Sqlite {
            return Ok(());
        }
        // Match file_fdw/COPY's existing server-file privilege model.
        // SAFETY: the validator runs in the current PG backend.
        let allowed = unsafe {
            let user = pg_sys::GetUserId();
            pg_sys::has_privs_of_role(user, pg_sys::ROLE_PG_READ_SERVER_FILES.into())
                && pg_sys::has_privs_of_role(
                    user,
                    pg_sys::ROLE_PG_WRITE_SERVER_FILES.into(),
                )
        };
        if !allowed {
            return Err(IcebergFdwError::LocalFileAccessDenied);
        }
        Ok(())
    }

    pub(in crate::foreign) fn apply_credentials(
        self,
        properties: &mut HashMap<String, String>,
        credentials: HashMap<String, String>,
    ) -> Result<(), IcebergFdwError> {
        match self {
            Self::Rest => {
                properties.extend(credentials);
                let oauth2 = properties.get("rest.auth.type").map_or_else(
                    || properties.contains_key("oauth2-server-uri"),
                    |auth_type| auth_type.eq_ignore_ascii_case("oauth2"),
                );
                if oauth2
                    && !properties.contains_key("token")
                    && !properties.contains_key("credential")
                {
                    return Err(IcebergFdwError::invalid_option(
                        "rest.auth.type",
                        "oauth2 requires a token or credential in a user mapping",
                    ));
                }
            }
            Self::Sqlite => {
                if !credentials.is_empty() {
                    return Err(IcebergFdwError::invalid_option(
                        "user mapping",
                        "SQLite catalogs do not accept authentication options",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(super) fn is_identity_option(self, name: &str) -> bool {
        match self {
            Self::Rest => {
                matches!(name, "uri" | "warehouse" | "prefix" | "oauth2-server-uri")
            }
            Self::Sqlite => matches!(name, "uri" | "warehouse" | "catalog_name"),
        }
    }

    /// Server option ownership shared by DDL and catalog configuration parsing.
    pub(super) fn accepts_server_option(self, name: &str) -> bool {
        if matches!(name, "uri" | "warehouse") {
            return true;
        }
        match self {
            Self::Rest => matches!(
                name,
                "prefix"
                    | "rest.auth.type"
                    | "oauth2-server-uri"
                    | "scope"
                    | "audience"
                    | "resource"
                    | REQUEST_VENDED_CREDENTIALS
            ),
            Self::Sqlite => name == "catalog_name",
        }
    }
}
