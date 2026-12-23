//! The window partitions of a sorted input, batch by batch.

use std::ops::Range;

use arrow_array::{ArrayRef, RecordBatch};
use datafusion::common::utils::{evaluate_partition_ranges, get_row_at_idx};
use datafusion::common::{Result, ScalarValue};
use datafusion::physical_expr::PhysicalSortExpr;

/// The partitions of one batch: consecutive row ranges that cover it.
pub(super) struct BatchPartitions {
    ranges: Vec<Range<usize>>,
    /// Whether the first range continues the last partition of the batch
    /// before.
    continues_previous: bool,
}

impl BatchPartitions {
    /// The rows of the batch.
    pub(super) fn rows(&self) -> usize {
        self.ranges.last().map_or(0, |range| range.end)
    }

    /// Each partition's rows, and whether its running values carry over from
    /// the batch before.
    pub(super) fn runs(&self) -> impl Iterator<Item = (Range<usize>, bool)> {
        self.ranges.iter().enumerate().map(|(index, range)| {
            (range.clone(), index == 0 && self.continues_previous)
        })
    }
}

/// Splits the batches of one input stream into window partitions.
///
/// It uses DataFusion's own comparisons, so partitions are those of its window
/// operators: NULL keys are equal, and float keys are equal when their bits
/// are, within a batch (Arrow's `partition`) as across batches (`ScalarValue`).
pub(super) struct PartitionSplitter {
    /// The PARTITION BY keys. The input is sorted by them.
    keys: Vec<PhysicalSortExpr>,
    /// The key of the last row read. Its values are copies, which keep no
    /// batch alive.
    last_key: Option<Vec<ScalarValue>>,
}

impl PartitionSplitter {
    pub(super) const fn new(keys: Vec<PhysicalSortExpr>) -> Self {
        Self {
            keys,
            last_key: None,
        }
    }

    /// The partitions of `batch`, the next non-empty batch of the input.
    pub(super) fn split(&mut self, batch: &RecordBatch) -> Result<BatchPartitions> {
        let rows = batch.num_rows();
        let columns = self
            .keys
            .iter()
            .map(|key| key.evaluate_to_sort_column(batch))
            .collect::<Result<Vec<_>>>()?;
        let ranges = evaluate_partition_ranges(rows, &columns)?;
        let columns = columns
            .into_iter()
            .map(|column| column.values)
            .collect::<Vec<ArrayRef>>();
        let first_key = get_row_at_idx(&columns, 0)?;
        let continues_previous = self.last_key.as_ref() == Some(&first_key);
        self.last_key = Some(get_row_at_idx(&columns, rows - 1)?);
        Ok(BatchPartitions {
            ranges,
            continues_previous,
        })
    }
}
