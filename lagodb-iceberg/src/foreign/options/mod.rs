//! PostgreSQL foreign-option parsing and validation for Iceberg catalogs and
//! tables.

mod catalog_type;
mod identifier;
mod parse;
mod server;
mod table;
mod validation;

pub(in crate::foreign) use catalog_type::CatalogType;
pub(in crate::foreign) use identifier::ForeignIdentifier;
pub(in crate::foreign) use server::CatalogServerOptions;
pub(crate) use table::ForeignTableIdentity;
pub(in crate::foreign) use table::{ForeignImportOptions, ForeignTableCreateOptions};
pub(in crate::foreign) use validation::IcebergFdwOptions;
