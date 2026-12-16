//! PostgreSQL Vitter reservoir sampling for foreign-table `ANALYZE`.

use core::ffi::c_int;

use pgrx::pg_sys;

/// Reservoir action selected for one sampled live row during `ANALYZE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReservoirDecision {
    /// Append this row while the sample reservoir is still filling.
    Append,
    /// Replace the sample currently stored at `index` (`0..target_rows`).
    Replace(usize),
}

/// Stateful wrapper around PostgreSQL's `ReservoirStateData` (Vitter's
/// Algorithm X transitioning to Algorithm Z).
///
/// Tracks the total count of live rows observed (`total_rows`) and skips
/// unselected rows in O(1) across each batch so callers decode only rows that
/// enter the sample reservoir.
pub struct ReservoirSampler {
    target_rows: usize,
    filled: usize,
    total_rows: f64,
    rows_to_skip: f64,
    state: pg_sys::ReservoirStateData,
}

impl ReservoirSampler {
    /// Initialize a sampler for PostgreSQL's requested `ANALYZE` sample size.
    pub fn new(target_rows: usize) -> Self {
        let mut state = pg_sys::ReservoirStateData::default();
        if target_rows != 0 {
            let target = c_int::try_from(target_rows)
                .expect("ANALYZE target_rows fits in PostgreSQL c_int");
            // SAFETY: `state` is valid local storage and `target > 0`.
            unsafe {
                pg_sys::reservoir_init_selection_state(&mut state, target);
            }
        }
        Self {
            target_rows,
            filled: 0,
            total_rows: 0.0,
            rows_to_skip: -1.0,
            state,
        }
    }

    /// Total number of live rows accounted for across all visited batches.
    #[inline]
    pub const fn total_rows(&self) -> f64 {
        self.total_rows
    }

    /// Advance across `batch_rows` live rows, invoking `on_sample` only for
    /// rows selected into the sample reservoir with their 0-based batch row
    /// index and reservoir action.
    pub fn visit_batch<E>(
        &mut self,
        batch_rows: usize,
        mut on_sample: impl FnMut(usize, ReservoirDecision) -> Result<(), E>,
    ) -> Result<(), E> {
        if batch_rows == 0 {
            return Ok(());
        }
        if self.target_rows == 0 {
            self.total_rows += batch_rows as f64;
            return Ok(());
        }

        let mut row = 0;
        while row < batch_rows && self.filled < self.target_rows {
            self.filled += 1;
            self.total_rows += 1.0;
            on_sample(row, ReservoirDecision::Append)?;
            row += 1;
        }

        while row < batch_rows {
            if self.rows_to_skip < 0.0 {
                // SAFETY: `self.state` was initialized for `target_rows > 0`,
                // and `self.total_rows` is Vitter's `t` (rows processed before
                // the current row).
                self.rows_to_skip = unsafe {
                    pg_sys::reservoir_get_next_S(
                        &mut self.state,
                        self.total_rows,
                        self.target_rows as c_int,
                    )
                };
            }
            if self.rows_to_skip <= 0.0 {
                // SAFETY: `self.state.randstate` was initialized by
                // `reservoir_init_selection_state`.
                let fract = unsafe {
                    pg_sys::sampler_random_fract(&mut self.state.randstate)
                };
                let index = (self.target_rows as f64 * fract) as usize;
                let decision =
                    ReservoirDecision::Replace(index.min(self.target_rows - 1));
                self.rows_to_skip -= 1.0;
                self.total_rows += 1.0;
                on_sample(row, decision)?;
                row += 1;
            } else {
                let remaining = batch_rows - row;
                let skip = if self.rows_to_skip >= remaining as f64 {
                    remaining
                } else {
                    self.rows_to_skip.ceil() as usize
                };
                self.rows_to_skip -= skip as f64;
                self.total_rows += skip as f64;
                row += skip;
            }
        }
        Ok(())
    }
}
