//! The build keys a hash join publishes beside its dynamic filter.
//!
//! The filter tests membership in the join's hash table, which stores hashes
//! and not keys, and costs a cache miss per scanned row once the table
//! outgrows the cache. The expression is DataFusion's and final once it is
//! complete, so the keys travel beside it, under its expression ID.
//!
//! The join only hands over the key column it read. A scan makes the bitmap,
//! after the join has reserved its hash table and chosen between a lookup and
//! a list, and once enough rows were tested to pay for it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use arrow_array::ArrayRef;
use arrow_schema::DataType;
use datafusion::common::utils::memory::RecordBatchMemoryCounter;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryPool, MemoryReservation,
};

use super::key_bitmap::{KeyBitmap, KeyRange};

/// Bytes of a key bitmap worth building for a build side of any size. Measured
/// on random keys, a bit test costs 0.7 ns while the bits take up to 256 KiB,
/// half of an L2 cache, against 3 ns or more for a hash table lookup.
const SMALL_KEY_BITMAP_BYTES: usize = 256 * 1024;

/// The integer keys of one join's build, and the bitmap its scans share.
pub(in crate::datafusion) struct BuildKeys {
    rows: usize,
    maximum_bitmap_bytes: usize,
    state: Mutex<BuildKeyState>,
}

enum BuildKeyState {
    /// The scans have tested `tested_rows` rows by the filter's expression.
    Unread {
        columns: Vec<ArrayRef>,
        tested_rows: usize,
        /// Holds the memory of `columns`.
        reservation: MemoryReservation,
    },
    Built(Arc<KeyBitmap>),
    /// The keys are released without a bitmap: the bits would take too much
    /// memory, or the scans do not read the keys.
    Unused,
}

/// What a scan gets when it asks for the bitmap of a join's build keys.
pub(super) enum SharedBitmap {
    /// Too few rows were tested to pay for the bits yet.
    Pending,
    Built(Arc<KeyBitmap>),
    /// The keys will not become a bitmap.
    Unavailable,
}

impl BuildKeys {
    /// Whether a bitmap can hold keys of `data_type`.
    pub(in crate::datafusion) const fn supports(data_type: &DataType) -> bool {
        matches!(
            data_type,
            DataType::Int16 | DataType::Int32 | DataType::Int64
        )
    }

    /// The keys in `columns`, batches of one build column of a supported type:
    /// `None` if they do not fit in `spare_bytes`, what the join's estimated
    /// build and hash table leave of its limit.
    ///
    /// Their bitmap may take the rest of `spare_bytes`, and no more than
    /// `index_bytes`, the index of the hash table it spares the scans from
    /// reading, or [`SMALL_KEY_BITMAP_BYTES`]. With both bounded by the join's
    /// own limit, `SpillAdmissionPool` records them outside the fair pool, so
    /// they take no share from other operators.
    pub(in crate::datafusion) fn try_new(
        columns: Vec<ArrayRef>,
        index_bytes: usize,
        spare_bytes: usize,
        memory_pool: &Arc<dyn MemoryPool>,
    ) -> Option<Self> {
        let mut counter = RecordBatchMemoryCounter::new();
        for column in &columns {
            counter.count_array(column);
        }
        let key_bytes = counter.memory_usage();
        let spare_bytes = spare_bytes.checked_sub(key_bytes)?;
        let reservation = MemoryConsumer::new("BuildKeys").register(memory_pool);
        reservation.grow(key_bytes);
        Some(Self {
            rows: columns.iter().map(|column| column.len()).sum(),
            maximum_bitmap_bytes: index_bytes
                .max(SMALL_KEY_BITMAP_BYTES)
                .min(spare_bytes),
            state: Mutex::new(BuildKeyState::Unread {
                columns,
                tested_rows: 0,
                reservation,
            }),
        })
    }

    pub(super) const fn rows(&self) -> usize {
        self.rows
    }

    /// Give the keys' memory back: the scans, which all see the same filter,
    /// do not read them.
    pub(super) fn release(&self) {
        *self
            .state
            .lock()
            .expect("no code panics while holding a join's build keys") =
            BuildKeyState::Unused;
    }

    /// The bitmap of the keys, whose range is `range`, for a scan about to test
    /// `rows` more rows. It is pending until the scans have tested as many rows
    /// as setting the bits visits, and unavailable if the bits take too much
    /// memory.
    pub(super) fn bitmap(&self, range: KeyRange, rows: usize) -> SharedBitmap {
        let mut state = self
            .state
            .lock()
            .expect("no code panics while holding a join's build keys");
        if let BuildKeyState::Unread {
            columns,
            tested_rows,
            reservation,
        } = &mut *state
        {
            let fits = range.bitmap_bytes() <= self.maximum_bitmap_bytes;
            if fits && *tested_rows < self.rows {
                *tested_rows += rows;
                return SharedBitmap::Pending;
            }
            // Either way the keys are done with, and their memory returns.
            *state = if fits {
                BuildKeyState::Built(Arc::new(KeyBitmap::of_keys(
                    range,
                    columns,
                    reservation.new_empty(),
                )))
            } else {
                BuildKeyState::Unused
            };
        }
        match &*state {
            BuildKeyState::Built(bitmap) => SharedBitmap::Built(Arc::clone(bitmap)),
            BuildKeyState::Unread { .. } => SharedBitmap::Pending,
            BuildKeyState::Unused => SharedBitmap::Unavailable,
        }
    }
}

/// The build keys of one task's hash joins, by the expression ID of the dynamic
/// filter each join completes.
///
/// Every session that executes scans installs its own, and a worker builds a
/// session per task, so a join and the scans that read its keys run in one
/// task. A run whose plan holds a dynamic filter is never repeated in the same
/// session: a rescan prepares the plan again.
#[derive(Default)]
pub(in crate::datafusion) struct PublishedBuildKeys {
    by_filter: Mutex<HashMap<u64, Arc<BuildKeys>>>,
}

impl PublishedBuildKeys {
    /// The build keys of the task `context` belongs to.
    pub(in crate::datafusion) fn of(context: &TaskContext) -> Result<Arc<Self>> {
        context
            .session_config()
            .get_extension::<Self>()
            .ok_or_else(|| {
                DataFusionError::Internal(
                    "a query session has no store of join build keys".to_owned(),
                )
            })
    }

    /// Publish the keys `filter` tests, before the join completes it.
    pub(in crate::datafusion) fn publish(&self, filter: u64, keys: BuildKeys) {
        self.by_filter
            .lock()
            .expect("no code panics while holding the published build keys")
            .insert(filter, Arc::new(keys));
    }

    pub(super) fn get(&self, filter: u64) -> Option<Arc<BuildKeys>> {
        self.by_filter
            .lock()
            .expect("no code panics while holding the published build keys")
            .get(&filter)
            .cloned()
    }
}
