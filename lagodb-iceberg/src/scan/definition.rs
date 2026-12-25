//! Immutable Iceberg snapshot read view and shared `TableScan` construction.

use std::collections::HashMap;
use std::sync::Arc;

use iceberg_lite::arrow::StaticFilterExecutionMode;
use iceberg_lite::expr::Predicate;
use iceberg_lite::overlay::SnapshotDelta;
use iceberg_lite::scan::{TableScan, TableScanBuilder};
use iceberg_lite::spec::Schema as IcebergSchema;
use iceberg_lite::table::Table;

use crate::error::IcebergResult;

const TOTAL_DATA_FILES: &str = "total-data-files";

/// Iceberg transaction view captured once for a statement. Managed reads keep
/// the PG-visible data version separate from the current definition's schema;
/// foreign reads use the schema of their executor-bound remote Table.
pub(crate) struct IcebergReadSnapshot {
    table: Table,
    delta: Option<Arc<SnapshotDelta>>,
    read_schema: Arc<IcebergSchema>,
    /// Fixed committed baseline; None means empty, never "use current".
    snapshot_id: Option<i64>,
}

impl IcebergReadSnapshot {
    pub(crate) fn new(table: Table, delta: Option<Arc<SnapshotDelta>>) -> Self {
        let read_schema = Arc::clone(table.metadata().current_schema());
        let snapshot_id = table.metadata().current_snapshot_id();
        Self::with_baseline(table, delta, read_schema, snapshot_id)
    }

    pub(crate) fn with_baseline(
        table: Table,
        delta: Option<Arc<SnapshotDelta>>,
        read_schema: Arc<IcebergSchema>,
        snapshot_id: Option<i64>,
    ) -> Self {
        Self {
            table,
            delta,
            read_schema,
            snapshot_id,
        }
    }

    pub(crate) fn schema(&self) -> &Arc<IcebergSchema> {
        &self.read_schema
    }

    /// Total data files in this read's committed baseline snapshot, or `None`
    /// when transaction-local file changes are overlaid or the snapshot summary
    /// lacks a valid count.
    pub(crate) fn total_data_files(&self) -> Option<u64> {
        if self.delta.is_some() {
            return None;
        }
        let Some(snapshot_id) = self.snapshot_id else {
            return Some(0);
        };
        self.table
            .metadata()
            .snapshot_by_id(snapshot_id)?
            .summary()
            .additional_properties
            .get(TOTAL_DATA_FILES)?
            .parse::<u64>()
            .ok()
    }
}

/// Immutable statement-bound table, snapshot, read schema, and overlay delta
/// shared by row-producing scans and columnar query-offload scans.
#[derive(Debug)]
pub(crate) struct ScanDefinition {
    table: Table,
    snapshot_id: Option<i64>,
    total_data_files: Option<u64>,
    read_schema: Arc<IcebergSchema>,
    delta: Option<Arc<SnapshotDelta>>,
}

impl ScanDefinition {
    pub(crate) fn new(snapshot: IcebergReadSnapshot) -> Self {
        let total_data_files = snapshot.total_data_files();
        Self {
            table: snapshot.table,
            snapshot_id: snapshot.snapshot_id,
            total_data_files,
            read_schema: snapshot.read_schema,
            delta: snapshot.delta,
        }
    }

    pub(crate) fn table_properties(&self) -> &HashMap<String, String> {
        self.table.metadata().properties()
    }

    pub(crate) const fn starting_snapshot_id(&self) -> Option<i64> {
        self.snapshot_id
    }

    pub(crate) const fn total_data_files(&self) -> Option<u64> {
        self.total_data_files
    }

    pub(crate) fn read_schema(&self) -> &Arc<IcebergSchema> {
        &self.read_schema
    }

    pub(crate) fn build_scan(
        &self,
        field_ids: impl IntoIterator<Item = i32>,
        filter: Option<&Predicate>,
    ) -> IcebergResult<TableScan> {
        Ok(self.scan_builder(field_ids, filter).build()?)
    }

    /// Builds a query-offload reader `TableScan` that decouples static
    /// metadata pruning from Parquet `RowFilter` (`PostDecode`, keeping `Exact`
    /// semantics via pre-transform vectorized post-filtering and tri-state RG
    /// `FullyMatched` elision) and enables compact `Decimal32`/`Decimal64`
    /// decoding before widening surviving rows. Top-level strings arrive as
    /// `Utf8View`, the types of `StorageProjection::to_engine_schema`.
    pub(crate) fn build_offload_reader_scan(
        &self,
        field_ids: impl IntoIterator<Item = i32>,
    ) -> IcebergResult<TableScan> {
        Ok(self
            .scan_builder(field_ids, None)
            .with_static_filter_execution_mode(StaticFilterExecutionMode::PostDecode)
            .with_compact_decimal_enabled(true)
            .with_string_views_enabled(true)
            .build()?)
    }

    fn scan_builder(
        &self,
        field_ids: impl IntoIterator<Item = i32>,
        filter: Option<&Predicate>,
    ) -> TableScanBuilder<'_> {
        let mut builder = self
            .table
            .scan()
            .with_read_schema(Arc::clone(&self.read_schema))
            .select_field_ids(field_ids);
        builder = match self.snapshot_id {
            Some(snapshot_id) => builder.snapshot_id(snapshot_id),
            None => builder.without_snapshot(),
        };
        if let Some(predicate) = filter {
            // Partition tuples and column bounds are decoded under each
            // manifest's own schema, while the predicate binds to the scan
            // schema. iceberg-lite 032d4e7a ported upstream #3483 and #3516,
            // which widen int -> long and float -> double partition values
            // while fetching manifest entries and column bounds in the
            // inclusive metrics evaluator, so pruning compares like types
            // after those promotions. Date -> timestamp bounds
            // (upstream #3522, fe8a8886) await the next upstream sync; the
            // spec rules that promotion out for identity partitions.
            //
            // A separate upstream fallback checks whether any source id in a
            // spec is absent from the current schema before projection. On the
            // first miss it caches AlwaysTrue by spec id, so both manifest
            // summary pruning and data-file partition-tuple pruning are disabled
            // for every field in that spec. Data-file metrics and reader filters
            // remain active, so this is conservative but can scan extra files.
            // PR #2845 introduced the fallback; PR #2869 moved it into the
            // per-spec cache and made the whole-spec behavior persistent.
            // Do not add a LagoDB-only coercion here; take the upstream fixes
            // through iceberg-lite's upstream syncs.
            // https://github.com/apache/iceberg-rust/pull/2845
            // https://github.com/apache/iceberg-rust/pull/2869
            // https://github.com/apache/iceberg-rust/pull/3483
            // https://github.com/apache/iceberg-rust/pull/3522
            builder = builder.with_filter(predicate.clone());
        }
        if let Some(delta) = self.delta.as_ref() {
            builder = builder.with_delta(Arc::clone(delta));
        }
        builder
    }
}
