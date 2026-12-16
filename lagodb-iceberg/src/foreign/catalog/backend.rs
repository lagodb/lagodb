//! Catalog backend dispatch, lifecycle reuse, and owned publication requests.

use std::collections::HashMap;
use std::sync::Arc;

use iceberg_lite::catalog::rest::{PreparedRestCommit, RestCatalog};
use iceberg_lite::catalog::sqlite::{PreparedSqliteCommit, SqliteCatalog};
use iceberg_lite::transaction::{PreparedTableCommit, StagedTableCreate};
use iceberg_lite::{Catalog, NamespaceIdent, Result as IcebergResult, TableCreation};
use pgrx::pg_sys;

use super::key::CatalogAccessIdentity;
use super::rest::PgRestCatalogBuilder;
use super::sqlite::PgSqliteCatalogBuilder;
use crate::foreign::error::IcebergFdwError;
use crate::foreign::options::CatalogType;

#[derive(Clone, Debug)]
pub(in crate::foreign) enum ForeignCatalog {
    Rest(Arc<RestCatalog>),
    Sqlite(SqliteCatalog),
}

impl ForeignCatalog {
    pub(super) fn open(
        catalog_type: CatalogType,
        owner_fdw_oid: pg_sys::Oid,
        identity: CatalogAccessIdentity,
        mut properties: HashMap<String, String>,
    ) -> Result<Self, IcebergFdwError> {
        match catalog_type {
            CatalogType::Rest => {
                Ok(Self::Rest(Arc::new(PgRestCatalogBuilder::load(
                    format!("server:{}", u32::from(identity.server_oid)),
                    properties,
                    identity,
                    owner_fdw_oid,
                )?)))
            }
            CatalogType::Sqlite => {
                let name = properties
                    .remove("catalog_name")
                    .expect("SQLite configuration requires catalog_name");
                Ok(Self::Sqlite(PgSqliteCatalogBuilder::load(
                    name, properties,
                )?))
            }
        }
    }

    pub(in crate::foreign) fn stage_create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> IcebergResult<StagedTableCreate> {
        match self {
            Self::Rest(catalog) => catalog.stage_create_table(namespace, creation),
            Self::Sqlite(catalog) => catalog.stage_create_table(namespace, creation),
        }
    }

    /// Share REST sessions across tables in one executor. SQLite retains its
    /// transaction-connection reuse policy instead of executor session caching.
    pub(super) const fn reusable_in_executor(&self) -> bool {
        matches!(self, Self::Rest(_))
    }

    /// Reuse a write transaction's SQLite connection without its table view.
    /// REST clients are shared only within an executor (except staged tables,
    /// which are bound directly from transaction state), never acquired from
    /// transaction state for ordinary table reads.
    pub(in crate::foreign) fn reuse_transaction_connection(&self) -> Option<Self> {
        matches!(self, Self::Sqlite(_)).then(|| self.clone())
    }

    pub(in crate::foreign) fn as_catalog(&self) -> &dyn Catalog {
        match self {
            Self::Rest(catalog) => catalog.as_ref(),
            Self::Sqlite(catalog) => catalog,
        }
    }

    pub(in crate::foreign) fn prepare_publications(
        &self,
        changes: Vec<CatalogChange>,
    ) -> IcebergResult<Vec<PreparedCatalogPublication>> {
        match self {
            Self::Rest(catalog) => {
                let mut publications = Vec::with_capacity(changes.len());
                let mut update_targets = Vec::with_capacity(changes.len());
                let mut updates = Vec::with_capacity(changes.len());
                for change in changes {
                    match change {
                        CatalogChange::StagedCreate { target, commit } => {
                            let request = catalog.prepare_table_commit(commit)?;
                            publications.push(PreparedCatalogPublication::new(
                                PreparedCatalogCommit::Rest {
                                    request: Box::new(request),
                                    catalog: Arc::clone(catalog),
                                },
                                target,
                            ));
                        }
                        CatalogChange::TableUpdate { target, commit } => {
                            update_targets.push(target);
                            updates.push(commit);
                        }
                    }
                }
                if !updates.is_empty() {
                    let request = catalog.prepare_transaction_commit(updates)?;
                    publications.push(PreparedCatalogPublication::new(
                        PreparedCatalogCommit::Rest {
                            request: Box::new(request),
                            catalog: Arc::clone(catalog),
                        },
                        update_targets.join(", "),
                    ));
                }
                Ok(publications)
            }
            Self::Sqlite(catalog) => {
                let mut targets = Vec::with_capacity(changes.len());
                let mut commits = Vec::with_capacity(changes.len());
                for change in changes {
                    let (target, commit) = change.into_parts();
                    targets.push(target);
                    commits.push(commit);
                }
                let request = PreparedCatalogCommit::Sqlite(
                    catalog.prepare_transaction_commit(commits)?,
                );
                Ok(vec![PreparedCatalogPublication::new(
                    request,
                    targets.join(", "),
                )])
            }
        }
    }
}

#[derive(Debug)]
pub(in crate::foreign) enum CatalogChange {
    StagedCreate {
        target: String,
        commit: PreparedTableCommit,
    },
    TableUpdate {
        target: String,
        commit: PreparedTableCommit,
    },
}

impl CatalogChange {
    fn into_parts(self) -> (String, PreparedTableCommit) {
        match self {
            Self::StagedCreate { target, commit }
            | Self::TableUpdate { target, commit } => (target, commit),
        }
    }
}

#[derive(Debug)]
pub(in crate::foreign) struct PreparedCatalogPublication {
    request: PreparedCatalogCommit,
    targets: String,
}

impl PreparedCatalogPublication {
    fn new(request: PreparedCatalogCommit, targets: String) -> Self {
        Self { request, targets }
    }

    pub(in crate::foreign) fn into_parts(self) -> (PreparedCatalogCommit, String) {
        (self.request, self.targets)
    }
}

/// Each request owns its matching catalog; callers cannot publish through a
/// different backend or release the connection before publication finishes.
#[derive(Debug)]
pub(in crate::foreign) enum PreparedCatalogCommit {
    Rest {
        catalog: Arc<RestCatalog>,
        request: Box<PreparedRestCommit>,
    },
    Sqlite(PreparedSqliteCommit),
}

impl PreparedCatalogCommit {
    pub(in crate::foreign) fn publish(self) -> IcebergResult<()> {
        match self {
            Self::Rest { catalog, request } => catalog.send_prepared_commit(*request),
            Self::Sqlite(request) => request.publish(),
        }
    }
}
