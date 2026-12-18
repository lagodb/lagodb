//! Adapter bridging engine-owned [`ScanRowFilter`] callbacks into
//! `iceberg-lite`'s Arrow-only [`ExternalRowFilter`] hook.

use std::sync::Arc;

use arrow_array::{BooleanArray, RecordBatch};
use arrow_schema::SchemaRef;
use iceberg_lite::arrow::{EarlyFilterFeedback, ExternalRowFilter};
use iceberg_lite::{
    Error as IcebergLiteError, ErrorKind as IcebergLiteErrorKind,
    Result as IcebergLiteResult,
};
use lagodb_arrow::scan::{
    RowFilterPlacement, ScanRowFilter, SelectionDensityObserver,
};

use crate::error::IcebergError;
use crate::scan::ScanError;

/// One engine-owned vectorized row filter bound to its Iceberg field IDs,
/// paired with LagoDB's probe-row-group density observer.
pub(super) struct IcebergScanRowFilter {
    filter: ScanRowFilter,
    field_ids: Box<[i32]>,
    observer: SelectionDensityObserver,
}

// SAFETY: `IcebergScanRowFilter` is created and polled strictly synchronously
// on the single owning PostgreSQL backend thread inside `ScanStream` or
// `WorkerStream`, which is released before the query engine drops the
// backing `BatchPredicateSlot`. `ExternalRowFilter` requires `Send + Sync`
// only because `iceberg-lite`'s `ArrowRecordBatchIterator` is `Send`.
unsafe impl Send for IcebergScanRowFilter {}
unsafe impl Sync for IcebergScanRowFilter {}

impl IcebergScanRowFilter {
    /// Resolve output-schema column positions from `filters` into Iceberg
    /// field IDs using the scan's `projected_field_ids`.
    pub(super) fn from_scan_filters(
        filters: Vec<ScanRowFilter>,
        projected_field_ids: &[i32],
    ) -> Result<Vec<Arc<dyn ExternalRowFilter>>, ScanError> {
        let mut bound = Vec::with_capacity(filters.len());
        for filter in filters {
            let field_ids = filter
                .columns()
                .iter()
                .map(|&position| {
                    projected_field_ids.get(position).copied().ok_or(
                        IcebergError::InvariantViolated(
                            "row filter column position exceeds projected Iceberg fields",
                        ),
                    )
                })
                .collect::<Result<Vec<_>, _>>()?
                .into_boxed_slice();
            bound.push(Arc::new(Self {
                filter,
                field_ids,
                observer: SelectionDensityObserver::new(),
            }) as Arc<dyn ExternalRowFilter>);
        }
        Ok(bound)
    }
}

impl ExternalRowFilter for IcebergScanRowFilter {
    fn field_ids(&self) -> &[i32] {
        &self.field_ids
    }

    fn expected_schema(&self) -> &SchemaRef {
        self.filter.expected_schema()
    }

    fn keep_post_filter(&self) -> bool {
        self.filter.keep_post_filter()
    }

    fn evaluate(&self, batch: &RecordBatch) -> IcebergLiteResult<BooleanArray> {
        // SAFETY: `IcebergScanRowFilter` is invoked synchronously on the
        // owning PostgreSQL backend thread while the enclosing Arrow C Stream
        // (and therefore the engine's `BatchPredicateSlot`) is live.
        let mask = unsafe { self.filter.evaluate(batch) }.map_err(|error| {
            IcebergLiteError::new(IcebergLiteErrorKind::Unexpected, String::new())
                .with_source(error)
        })?;
        self.observer.observe_mask(&mask);
        Ok(mask)
    }

    fn begin_probe(&self) {
        self.observer.begin_probe();
    }

    fn finish_probe(&self) -> Option<EarlyFilterFeedback> {
        self.observer
            .finish_probe()
            .map(|placement| match placement {
                RowFilterPlacement::KeepEarly => EarlyFilterFeedback::KeepEarly,
                RowFilterPlacement::PostDecode => EarlyFilterFeedback::PostDecode,
                RowFilterPlacement::Bypass => EarlyFilterFeedback::Bypass,
            })
    }
}
