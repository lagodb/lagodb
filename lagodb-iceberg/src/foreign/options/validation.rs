//! PostgreSQL catalog-level FDW option validation dispatch.

use lagodb_core::fdw::ForeignValidationError;
use lagodb_core::storage::foreign::ForeignOptionView;
use lagodb_core::storage::profile::StorageProfileConfig;
use pgrx::pg_sys;

use super::catalog_type::CatalogType;
use super::parse::OptionParser;
use super::server::CatalogServerOptions;
use super::table::{ForeignImportOptions, ForeignTableCreateOptions};
use crate::foreign::error::IcebergFdwError;

#[derive(Clone, Copy)]
enum OptionLayer {
    Wrapper,
    Server,
    Mapping,
    Table,
    Column,
    Import,
}

impl OptionLayer {
    fn from_catalog(catalog: Option<pg_sys::Oid>) -> Self {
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
}

pub(in crate::foreign) struct IcebergFdwOptions;

impl IcebergFdwOptions {
    pub(in crate::foreign) fn is_immutable_catalog_server_option(
        server: &pg_sys::ForeignServer,
        name: &str,
    ) -> Result<bool, IcebergFdwError> {
        Ok(CatalogType::from_server_optional(server)?
            .is_some_and(|catalog_type| catalog_type.is_identity_option(name)))
    }

    pub(in crate::foreign) fn validate_catalog(
        options: ForeignOptionView<'_>,
        catalog: Option<pg_sys::Oid>,
    ) -> Result<(), ForeignValidationError> {
        match OptionLayer::from_catalog(catalog) {
            OptionLayer::Server if Self::is_storage_server(options) => {
                StorageProfileConfig::validate_scoped_options(options, catalog)
                    .map_err(ForeignValidationError::provider)?;
            }
            OptionLayer::Server => {
                let options = CatalogServerOptions::from_view(options)?;
                options.catalog_type().check_server_privileges()?;
            }
            OptionLayer::Mapping => {
                Self::validate_mapping(options, catalog)?;
            }
            OptionLayer::Table => {
                ForeignTableCreateOptions::from_view(options)?;
            }
            OptionLayer::Import => {
                ForeignImportOptions::from_view(options)?;
            }
            OptionLayer::Wrapper | OptionLayer::Column => {
                OptionParser::reject_all(options)?;
            }
        }
        Ok(())
    }

    fn is_storage_server(options: ForeignOptionView<'_>) -> bool {
        options.iter().any(|option| {
            matches!(
                (option.name().to_str(), option.value_str()),
                (Ok(name), Ok(value))
                    if StorageProfileConfig::is_server_discriminator(name, value)
            )
        })
    }

    fn validate_mapping(
        options: ForeignOptionView<'_>,
        catalog: Option<pg_sys::Oid>,
    ) -> Result<(), ForeignValidationError> {
        let mut has_rest_only = false;
        let mut has_storage_only = false;
        for option in options.iter() {
            let name =
                option
                    .name()
                    .to_str()
                    .map_err(|_| IcebergFdwError::InvalidUtf8 {
                        subject: "foreign option name",
                    })?;
            let rest = CatalogServerOptions::accepts_mapping_option(name);
            let storage = StorageProfileConfig::accepts_user_mapping_option(name);
            if !rest && !storage {
                return Err(IcebergFdwError::unsupported_option(name).into());
            }
            has_rest_only |= rest && !storage;
            has_storage_only |= storage && !rest;
        }
        if has_rest_only && has_storage_only {
            return Err(IcebergFdwError::invalid_option(
                "user mapping",
                "REST authentication and storage credentials must use separate servers",
            )
            .into());
        }
        if has_storage_only {
            StorageProfileConfig::validate_options(options, catalog)
                .map_err(ForeignValidationError::provider)?;
        } else {
            CatalogServerOptions::parse_mapping_properties(options)?;
        }
        Ok(())
    }
}
