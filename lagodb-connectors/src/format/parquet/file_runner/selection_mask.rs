//! Surviving-row mask of one raw decoded batch across pre-conversion filters.

use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_select::filter::{filter_record_batch, prep_null_mask_filter};
use parquet::arrow::arrow_reader::RowSelection;

use crate::error::ConnectorError;

/// Tracks the surviving row set of one raw decoded `RecordBatch` across
/// static predicates and narrowed external filters so wide payload columns are
/// compacted at most once.
pub(super) enum SelectionMask {
    All(usize),
    Subset { mask: BooleanArray, selected: usize },
    Empty,
}

impl SelectionMask {
    pub(super) fn all(num_rows: usize) -> Self {
        if num_rows == 0 {
            Self::Empty
        } else {
            Self::All(num_rows)
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    pub(super) fn as_subset_filter(&self) -> Option<&BooleanArray> {
        match self {
            Self::Subset { mask, .. } => Some(mask),
            Self::All(_) | Self::Empty => None,
        }
    }

    fn normalize_nulls(mask: BooleanArray) -> BooleanArray {
        if mask.null_count() == 0 {
            mask
        } else {
            prep_null_mask_filter(&mask)
        }
    }

    pub(super) fn intersect_full(&mut self, mask: BooleanArray) {
        if self.is_empty() {
            return;
        }
        let mask = Self::normalize_nulls(mask);
        let true_count = mask.true_count();
        if true_count == 0 {
            *self = Self::Empty;
            return;
        }
        if true_count == mask.len() {
            return;
        }
        match self {
            Self::Empty => {}
            Self::All(_) => {
                *self = Self::Subset {
                    mask,
                    selected: true_count,
                };
            }
            Self::Subset {
                mask: prev,
                selected,
            } => {
                let combined = prev.values() & mask.values();
                let count = combined.count_set_bits();
                if count == 0 {
                    *self = Self::Empty;
                } else {
                    *prev = BooleanArray::new(combined, None);
                    *selected = count;
                }
            }
        }
    }

    pub(super) fn narrow(&mut self, child_mask: BooleanArray) {
        if self.is_empty() {
            return;
        }
        let child = Self::normalize_nulls(child_mask);
        let child_true = child.true_count();
        if child_true == 0 {
            *self = Self::Empty;
            return;
        }
        match self {
            Self::Empty => {}
            Self::All(len) => {
                if child_true < *len {
                    *self = Self::Subset {
                        mask: child,
                        selected: child_true,
                    };
                }
            }
            Self::Subset {
                mask: prev,
                selected,
            } => {
                if child_true == *selected {
                    return;
                }
                let outer = RowSelection::from_boolean_buffer(prev.values().clone());
                let inner = RowSelection::from_boolean_buffer(child.values().clone());
                let combined = outer.and_then(&inner);
                let mask_buffer = combined
                    .as_mask()
                    .expect("mask-backed RowSelection::and_then returns a mask")
                    .clone();
                *prev = BooleanArray::new(mask_buffer, None);
                *selected = child_true;
            }
        }
    }

    pub(super) fn apply(
        self,
        batch: RecordBatch,
    ) -> Result<Option<RecordBatch>, ConnectorError> {
        match self {
            Self::Empty => Ok(None),
            Self::All(_) => Ok(Some(batch)),
            Self::Subset { mask, .. } => {
                Ok(Some(filter_record_batch(&batch, &mask)?))
            }
        }
    }
}
