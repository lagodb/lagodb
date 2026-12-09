//! Managed-table storage identity.

use lagodb_core::catalog::current_database_name_bytes;
use lagodb_core::handles::RelationHandle;
use lagodb_core::object_cleanup::ObjectTreeTarget;
use lagodb_core::options::TableOptions;
use lagodb_core::storage::tablespace::{TablespaceStorage, TablespaceStorageBinding};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_encode};

use super::context::StorageContext;
use super::local_root::LocalTableRoot;
use crate::managed_table::options::LOCATION_OPTION_DEF;
use crate::managed_table::{ManagedResult, ManagedTableError};

// RFC 3986 unreserved bytes remain readable, except `.`. Encoding `.` makes
// even quoted PostgreSQL identifiers named `.` or `..` safe path segments.
const TABLE_NAME_ENCODE_SET: &AsciiSet =
    &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'~');

/// Local roots follow PG storage generations; object roots retain their
/// catalog-owned identity across PostgreSQL relfilenumber changes.
pub(in crate::managed_table) enum ManagedTableLocation {
    Local(LocalTableRoot),
    Remote {
        location: String,
        cleanup_target: ObjectTreeTarget,
    },
}

impl ManagedTableLocation {
    pub(in crate::managed_table) fn for_create(
        rel: &RelationHandle<'_>,
        storage: &StorageContext,
    ) -> ManagedResult<Self> {
        match storage.object_tablespace() {
            Some(tablespace) => {
                let schema = rel.namespace_name_bytes();
                let encoded_schema = Self::encode_name(&schema);
                let encoded_table = Self::encode_name(rel.relation_name().as_bytes());
                let relation_oid = u32::from(rel.oid());
                let location = Self::remote_default(
                    tablespace,
                    &encoded_schema,
                    &encoded_table,
                    relation_oid,
                );
                let cleanup_target =
                    Self::build_remote_cleanup_target(tablespace, &location)?;
                Ok(Self::Remote {
                    location,
                    cleanup_target,
                })
            }
            None => Ok(Self::Local(LocalTableRoot::for_relation(rel))),
        }
    }

    /// Resolve the authoritative root for an existing relation.
    pub(in crate::managed_table) fn for_relation(
        rel: &RelationHandle<'_>,
    ) -> ManagedResult<Self> {
        let Some(tablespace) =
            TablespaceStorage::resolve(rel.tablespace().resolved_oid())?
        else {
            return Ok(Self::Local(LocalTableRoot::for_relation(rel)));
        };
        let options = TableOptions::load_from_catalog(rel.oid())?.ok_or(
            ManagedTableError::ManagedTableLocationMissing { relid: rel.oid() },
        )?;
        let value = options.get_value(&LOCATION_OPTION_DEF).ok_or(
            ManagedTableError::ManagedTableLocationMissing { relid: rel.oid() },
        )?;
        if value.is_empty() {
            return Err(ManagedTableError::InvalidManagedTableLocation {
                location: String::new(),
                reason: "persisted location must not be empty".to_owned(),
            });
        }

        let cleanup_target = Self::build_remote_cleanup_target(&tablespace, value)?;
        if value.rsplit_once('/').is_none_or(|(_, relation_oid)| {
            relation_oid.parse::<u32>() != Ok(u32::from(rel.oid()))
        }) {
            return Err(ManagedTableError::InvalidManagedTableLocation {
                location: value.to_owned(),
                reason: format!(
                    "object-backed location must end in relation OID {}",
                    u32::from(rel.oid()),
                ),
            });
        }
        Ok(Self::Remote {
            location: value.to_owned(),
            cleanup_target,
        })
    }

    pub(in crate::managed_table) fn persist_option(
        &self,
        options: &mut TableOptions,
    ) -> ManagedResult<()> {
        if let Self::Remote { location, .. } = self {
            options.insert_access_method_value(
                &LOCATION_OPTION_DEF,
                location.as_str(),
            )?;
        }
        Ok(())
    }

    pub(in crate::managed_table) fn as_str(&self) -> &str {
        match self {
            Self::Local(location) => location.as_str(),
            Self::Remote { location, .. } => location,
        }
    }

    pub(in crate::managed_table) fn into_string(self) -> String {
        match self {
            Self::Local(location) => location.into_string(),
            Self::Remote { location, .. } => location,
        }
    }

    pub(in crate::managed_table) fn remote_cleanup_target(
        &self,
    ) -> Option<&ObjectTreeTarget> {
        match self {
            Self::Local(_) => None,
            Self::Remote { cleanup_target, .. } => Some(cleanup_target),
        }
    }

    fn remote_default(
        tablespace: &TablespaceStorageBinding,
        schema: &str,
        table: &str,
        relation_oid: u32,
    ) -> String {
        format!(
            "{}/{}/{schema}/{table}/{relation_oid}",
            tablespace.effective_base_uri().trim_end_matches('/'),
            Self::encode_name(&current_database_name_bytes()),
        )
    }

    fn build_remote_cleanup_target(
        tablespace: &TablespaceStorageBinding,
        location: &str,
    ) -> ManagedResult<ObjectTreeTarget> {
        let object_key_offset = tablespace
            .route()
            .resolve_key_offset(location)
            .ok_or_else(|| ManagedTableError::InvalidManagedTableLocation {
                location: location.to_owned(),
                reason: format!(
                    "object URI {:?} is outside storage root {:?}",
                    location,
                    tablespace.effective_base_uri(),
                ),
            })?;
        ObjectTreeTarget::new(
            tablespace.volume_id(),
            tablespace.object_namespace(),
            &location[object_key_offset..],
        )
        .map_err(|error| ManagedTableError::InvalidManagedTableLocation {
            location: location.to_owned(),
            reason: error.to_string(),
        })
    }

    fn encode_name(name: &[u8]) -> String {
        percent_encode(name, TABLE_NAME_ENCODE_SET).to_string()
    }
}
