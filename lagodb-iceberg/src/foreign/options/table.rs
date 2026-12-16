use iceberg_lite::catalog::{NamespaceIdent, TableIdent};
use iceberg_lite::spec::{SchemaRef, TableMetadata};
use lagodb_core::plan_data::{PlanDataReader, PlanDataWriter};
use lagodb_core::storage::foreign::ForeignOptionView;
use pgrx::pg_sys;

use super::identifier::ForeignIdentifier;
use super::parse::OptionParser;
use crate::foreign::error::IcebergFdwError;

const TABLE: &str = "table";
const SCHEMA_ID: &str = "schema_id";
const CREATE_REMOTE_IF_MISSING: &str = "create_remote_if_missing";
const STRICT: &str = "strict";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::foreign) struct ForeignTableCreateOptions {
    identity: ForeignTableIdentity,
    create_remote_if_missing: bool,
}

impl ForeignTableCreateOptions {
    pub(in crate::foreign) fn from_view(
        options: ForeignOptionView<'_>,
    ) -> Result<Self, IcebergFdwError> {
        let mut table: Option<&str> = None;
        let mut schema_id: Option<i32> = None;
        let mut create_remote_if_missing: Option<bool> = None;

        for option in options.iter() {
            let (name, value) = OptionParser::decode_option(option)?;
            match name {
                TABLE => {
                    OptionParser::ensure_non_empty(name, value)?;
                    if table.replace(value).is_some() {
                        return Err(OptionParser::duplicate_error(name));
                    }
                }
                SCHEMA_ID => {
                    OptionParser::ensure_non_empty(name, value)?;
                    let parsed = OptionParser::parse_schema_id(name, value)?;
                    if schema_id.replace(parsed).is_some() {
                        return Err(OptionParser::duplicate_error(name));
                    }
                }
                CREATE_REMOTE_IF_MISSING => {
                    OptionParser::ensure_non_empty(name, value)?;
                    let parsed = OptionParser::parse_bool(name, value)?;
                    if create_remote_if_missing.replace(parsed).is_some() {
                        return Err(OptionParser::duplicate_error(name));
                    }
                }
                _ => return Err(IcebergFdwError::unsupported_option(name)),
            }
        }

        let table = table.ok_or(IcebergFdwError::MissingOption { name: TABLE })?;
        Ok(Self {
            identity: ForeignTableIdentity::new(
                ForeignIdentifier::table(table)?,
                schema_id,
            ),
            create_remote_if_missing: create_remote_if_missing.unwrap_or(false),
        })
    }

    pub(in crate::foreign) fn identity(&self) -> &ForeignTableIdentity {
        &self.identity
    }

    pub(in crate::foreign) fn into_identity(self) -> ForeignTableIdentity {
        self.identity
    }

    pub(in crate::foreign) const fn create_remote_if_missing(&self) -> bool {
        self.create_remote_if_missing
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ForeignTableIdentity {
    table: TableIdent,
    schema_id: Option<i32>,
}

impl ForeignTableIdentity {
    pub(crate) fn new(table: TableIdent, schema_id: Option<i32>) -> Self {
        Self { table, schema_id }
    }

    pub(crate) fn encode(&self, writer: &mut PlanDataWriter) {
        let namespace = self.table.namespace().as_ref();
        writer.append_count(namespace.len());
        for component in namespace {
            writer.append_str(component);
        }
        writer
            .append_str(self.table.name())
            .append_bool(self.schema_id.is_some());
        if let Some(id) = self.schema_id {
            writer.append_i32(id);
        }
    }

    pub(crate) fn decode(
        reader: &mut PlanDataReader<'_>,
    ) -> Result<Self, IcebergFdwError> {
        let count = reader.read_count()?;
        let mut namespace = Vec::with_capacity(count);
        for _ in 0..count {
            namespace.push(reader.read_str()?);
        }
        let table =
            TableIdent::new(NamespaceIdent::from_vec(namespace)?, reader.read_str()?);
        let schema_id = if reader.read_bool()? {
            Some(reader.read_i32()?)
        } else {
            None
        };
        Ok(Self::new(table, schema_id))
    }

    pub(in crate::foreign) fn resolve(
        relation_oid: pg_sys::Oid,
    ) -> Result<Self, IcebergFdwError> {
        let table = unsafe { &*pg_sys::GetForeignTable(relation_oid) };
        Self::from_foreign_table(table)
    }

    pub(in crate::foreign) fn from_foreign_table(
        table: &pg_sys::ForeignTable,
    ) -> Result<Self, IcebergFdwError> {
        Self::from_view(unsafe { ForeignOptionView::from_raw(table.options) })
    }

    pub(in crate::foreign) fn from_view(
        options: ForeignOptionView<'_>,
    ) -> Result<Self, IcebergFdwError> {
        ForeignTableCreateOptions::from_view(options).map(Self::from)
    }

    pub(crate) fn table(&self) -> &TableIdent {
        &self.table
    }
    pub(crate) const fn schema_id(&self) -> Option<i32> {
        self.schema_id
    }

    /// Resolve the schema describing local columns, not the physical scan schema.
    pub(in crate::foreign) fn definition_schema<'a>(
        &self,
        metadata: &'a TableMetadata,
    ) -> Result<&'a SchemaRef, IcebergFdwError> {
        match self.schema_id {
            None => Ok(metadata.current_schema()),
            Some(id) => metadata
                .schema_by_id(id)
                .ok_or(IcebergFdwError::UnknownSchema { schema_id: id }),
        }
    }
}

impl From<ForeignTableCreateOptions> for ForeignTableIdentity {
    fn from(options: ForeignTableCreateOptions) -> Self {
        options.identity
    }
}

pub(in crate::foreign) struct ForeignImportOptions {
    pub(in crate::foreign) strict: bool,
}

impl ForeignImportOptions {
    pub(in crate::foreign) fn from_view(
        options: ForeignOptionView<'_>,
    ) -> Result<Self, IcebergFdwError> {
        let mut strict: Option<bool> = None;
        for option in options.iter() {
            let (name, value) = OptionParser::decode_option(option)?;
            if name != STRICT {
                return Err(IcebergFdwError::unsupported_option(name));
            }
            OptionParser::ensure_non_empty(name, value)?;
            let parsed = OptionParser::parse_bool(name, value)?;
            if strict.replace(parsed).is_some() {
                return Err(OptionParser::duplicate_error(name));
            }
        }
        Ok(Self {
            strict: strict.unwrap_or(false),
        })
    }
}
