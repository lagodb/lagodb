//! PostgreSQL TableAM implementation for managed Iceberg tables.

mod analyze;
mod block_domain;
mod ddl;
mod index;
pub(super) mod mutation;
mod relation;
pub(super) mod scan;

use lagodb_core::prelude::*;
use pgrx::prelude::*;

use crate::managed_table::catalog::IcebergAccessMethod;

use self::index::IcebergIndexFetch;
use self::mutation::{IcebergModifyQueryState, IcebergModifyState};
use self::scan::IcebergScan;

#[pg_table_am(
    version = "0.1.0",
    author = "robertmu",
    website = "https://github.com/lagodb/lagodb"
)]
pub struct IcebergTableAm;

impl TableAccessMethod for IcebergTableAm {
    type ScanSession = IcebergScan;
    type IndexFetchSession = IcebergIndexFetch;
    type ModifyQueryState = IcebergModifyQueryState;
    type ModifyState = IcebergModifyState;
    type CopySession = IcebergModifyState;

    fn access_method_oid() -> Option<pg_sys::Oid> {
        IcebergAccessMethod::oid()
    }
}
