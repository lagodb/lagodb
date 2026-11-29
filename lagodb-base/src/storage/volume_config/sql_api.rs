//! PostgreSQL SQL API adapters for Storage Volume administration and inspection.

use std::ffi::CStr;

use lagodb_core::diag::{PgReportError, SqlStateError};
use lagodb_core::storage::service::BackendStorageService;
use pgrx::datum::JsonB;
use pgrx::prelude::*;

use crate::{RuntimeNotPreloaded, ensure_runtime_preloaded};

use super::super::gucs;
use super::control::StorageVolumeControl;
use super::credential::CredentialConfig;
use super::domain::{StorageLocation, StorageVolumeError, StorageVolumeName};
use super::retirement::{self, StorageVolumeRetirementError};

#[derive(Debug, thiserror::Error)]
enum StorageVolumeSqlError {
    #[error("storage volume administration requires superuser")]
    RequiresSuperuser,
    #[error(transparent)]
    Domain(#[from] StorageVolumeError),
    #[error(transparent)]
    Retirement(#[from] StorageVolumeRetirementError),
    #[error(transparent)]
    Runtime(#[from] RuntimeNotPreloaded),
}

impl SqlStateError for StorageVolumeSqlError {
    fn sql_error_code(&self) -> PgSqlErrorCode {
        match self {
            Self::RequiresSuperuser => PgSqlErrorCode::ERRCODE_INSUFFICIENT_PRIVILEGE,
            Self::Domain(error) => error.sql_error_code(),
            Self::Retirement(error) => error.sql_error_code(),
            Self::Runtime(error) => error.sql_error_code(),
        }
    }

    fn pg_report_transparent_source(&self) -> Option<&dyn SqlStateError> {
        match self {
            Self::Domain(error) => Some(error),
            Self::Retirement(error) => Some(error),
            Self::Runtime(error) => Some(error),
            Self::RequiresSuperuser => None,
        }
    }

    fn try_into_pg_report(self) -> Result<PgReportError, Self> {
        match self {
            Self::Domain(error) => error.try_into_pg_report().map_err(Self::Domain),
            Self::Retirement(error) => {
                error.try_into_pg_report().map_err(Self::Retirement)
            }
            error => Err(error),
        }
    }
}

impl StorageVolumeSqlError {
    fn report(self) -> ! {
        PgReportError::from_domain_error(self).report()
    }
}

fn ensure_admin_access() -> Result<(), StorageVolumeSqlError> {
    if !unsafe { pg_sys::superuser() } {
        return Err(StorageVolumeSqlError::RequiresSuperuser);
    }
    ensure_runtime_preloaded()?;
    Ok(())
}

fn ensure_mutation_context() -> Result<(), StorageVolumeSqlError> {
    ensure_admin_access()?;
    // A scalar SQL function has no ProcessUtility top-level context. Passing
    // `true` preserves the supported standalone SELECT API while PostgreSQL
    // rejects explicit blocks, subtransactions and an established pipeline,
    // and commits the implicit transaction as soon as the statement succeeds.
    unsafe {
        pg_sys::PreventInTransactionBlock(true, c"storage volume mutation".as_ptr())
    };
    Ok(())
}

#[pg_schema]
mod lagodb {
    use super::*;

    /// Bind an empty, dedicated user tablespace. The administrator must exclude
    /// concurrent access to that tablespace until this command's transaction ends.
    #[pg_extern]
    fn create_storage_volume(
        storage_volume_name: &str,
        tablespace_name: &str,
        location: &str,
        credentials: default!(JsonB, "'{\"type\":\"default_chain\"}'::jsonb"),
        provider_options: default!(JsonB, "'{}'::jsonb"),
    ) -> String {
        let result = (|| -> Result<String, StorageVolumeSqlError> {
            ensure_mutation_context()?;
            let name = StorageVolumeName::new(storage_volume_name)?;
            let location = StorageLocation::parse(location, provider_options.0)?;
            let credential = CredentialConfig::parse(credentials.0, &location)?;
            StorageVolumeControl::current().create(
                &name,
                location,
                credential,
                tablespace_name,
            )?;
            Ok(name.as_str().to_owned())
        })();
        result.unwrap_or_else(|error| error.report())
    }

    #[pg_extern]
    fn rename_storage_volume(storage_volume_name: &str, new_name: &str) {
        let result = (|| -> Result<(), StorageVolumeSqlError> {
            ensure_mutation_context()?;
            let old = StorageVolumeName::new(storage_volume_name)?;
            let new = StorageVolumeName::new(new_name)?;
            StorageVolumeControl::current().rename(&old, new)?;
            Ok(())
        })();
        result.unwrap_or_else(|error| error.report())
    }

    #[pg_extern]
    fn repair_storage_volume_retirement(storage_volume_name: &str) {
        let result = (|| -> Result<(), StorageVolumeSqlError> {
            ensure_mutation_context()?;
            let name = StorageVolumeName::new(storage_volume_name)?;
            retirement::repair(&name)?;
            Ok(())
        })();
        result.unwrap_or_else(|error| error.report())
    }

    #[pg_extern]
    fn update_storage_volume_credentials(
        storage_volume_name: &str,
        credentials: JsonB,
    ) {
        let result = (|| -> Result<(), StorageVolumeSqlError> {
            ensure_mutation_context()?;
            let name = StorageVolumeName::new(storage_volume_name)?;
            StorageVolumeControl::current()
                .update_credential(&name, credentials.0)?;
            Ok(())
        })();
        result.unwrap_or_else(|error| error.report())
    }

    #[pg_extern]
    fn reload_storage_volumes() {
        ensure_admin_access().unwrap_or_else(|error| error.report());
        StorageVolumeControl::request_reload(true);
    }

    #[pg_extern]
    #[allow(clippy::type_complexity)] // pgrx requires named SQL columns in this tuple.
    fn probe_storage_volume(
        storage_volume_name: &str,
    ) -> TableIterator<
        'static,
        (
            name!(storage_volume_name, String),
            name!(internal_volume_key, String),
            name!(object_namespace, String),
            name!(list_succeeded, bool),
            name!(write_succeeded, bool),
            name!(read_succeeded, bool),
            name!(delete_succeeded, bool),
            name!(succeeded, bool),
            name!(error, Option<String>),
        ),
    > {
        let metadata = (|| -> Result<_, StorageVolumeSqlError> {
            ensure_admin_access()?;
            let name = StorageVolumeName::new(storage_volume_name)?;
            let snapshot = StorageVolumeControl::current().snapshot()?;
            let volume = snapshot.find(&name)?;
            let volume_id = volume.id;
            let volume_key = volume.compact_id();
            let namespace = volume.location.namespace().to_owned();
            let root_prefix =
                volume.location.effective_root_for_compact_id(&volume_key);
            Ok((
                name.as_str().to_owned(),
                volume_key,
                volume_id,
                namespace,
                root_prefix,
            ))
        })()
        .unwrap_or_else(|error| error.report());
        let (name, volume_key, volume_id, namespace, root_prefix) = metadata;

        let endpoint = gucs::endpoint();
        let probe = BackendStorageService::for_managed(&endpoint, volume_id.get())
            .and_then(|service| {
                service.probe_store(namespace.as_str(), root_prefix.as_str())
            });
        let row = match probe {
            Ok(result) => (
                name,
                volume_key,
                namespace,
                result.list_succeeded(),
                result.write_succeeded(),
                result.read_succeeded(),
                result.delete_succeeded(),
                result.succeeded(),
                result.error().map(str::to_owned),
            ),
            Err(error) => (
                name,
                volume_key,
                namespace,
                false,
                false,
                false,
                false,
                false,
                Some(error.diagnostic_message()),
            ),
        };
        TableIterator::new(std::iter::once(row))
    }

    #[pg_extern]
    #[allow(clippy::type_complexity)]
    fn storage_volumes_internal() -> TableIterator<
        'static,
        (
            name!(storage_volume_name, String),
            name!(provider, &'static str),
            name!(effective_location, String),
            name!(credential_type, &'static str),
            name!(lifecycle, &'static str),
            name!(created_at, i64),
            name!(bound_tablespace_oid, Option<pg_sys::Oid>),
            name!(retired_tablespace_oid, Option<pg_sys::Oid>),
            name!(marked_at, Option<i64>),
            name!(purge_after, Option<i64>),
            name!(binding_present, bool),
            name!(bound_tablespace_name, Option<String>),
            name!(internal_volume_key, String),
            name!(internal_volume_id, i64),
        ),
    > {
        ensure_admin_access().unwrap_or_else(|error| error.report());
        let snapshot = StorageVolumeControl::current()
            .snapshot()
            .map_err(StorageVolumeSqlError::from)
            .unwrap_or_else(|error| error.report());
        let rows = snapshot.volumes.into_iter().map(|(name, volume)| {
            let volume_key = volume.id.to_compact_string();
            let bound_tablespace_oid = volume
                .lifecycle
                .bound_tablespace_oid()
                .map(pg_sys::Oid::from);
            let (tablespace_name, binding_present) = bound_tablespace_oid
                .map(|oid| {
                    // SAFETY: get_tablespace_name returns null or a palloc'd C string
                    // valid in the current query context; copy it immediately.
                    let name = unsafe { pg_sys::get_tablespace_name(oid) };
                    (
                        (!name.is_null()).then(|| unsafe {
                            CStr::from_ptr(name).to_string_lossy().into_owned()
                        }),
                        !name.is_null(),
                    )
                })
                .unwrap_or((None, false));
            (
                name.as_str().to_owned(),
                volume.location.provider(),
                volume
                    .location
                    .effective_location_for_compact_id(&volume_key),
                volume.credential.credential_type(),
                volume.lifecycle.as_str(),
                volume.created_at_ms.get(),
                bound_tablespace_oid,
                volume
                    .lifecycle
                    .retired_tablespace_oid()
                    .map(pg_sys::Oid::from),
                volume.lifecycle.marked_at_ms().map(|value| value.get()),
                volume.lifecycle.purge_after_ms().map(|value| value.get()),
                binding_present,
                tablespace_name,
                volume_key,
                volume.id.as_i64(),
            )
        });
        TableIterator::new(rows)
    }
}
