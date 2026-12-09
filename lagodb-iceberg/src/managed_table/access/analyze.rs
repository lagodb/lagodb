//! Iceberg-aware PostgreSQL `ANALYZE` sampling.
//!
//! PostgreSQL exposes a block-oriented callback, while Iceberg's stable
//! physical population is rows in planned data files. This module treats
//! PostgreSQL's blocks as sampling tickets, selects a bounded number of data
//! files, and samples their physical rows through iceberg-lite's normal
//! delete-aware pipeline. The block protocol differs by PostgreSQL major, so
//! each one owns its callback state machine.

#[cfg(any(feature = "pg15", feature = "pg16"))]
mod block_callback;
mod block_domain;
mod cursor;
mod population;
#[cfg(any(feature = "pg17", feature = "pg18"))]
mod read_stream;
mod returned;
mod sampling;

#[cfg(any(feature = "pg15", feature = "pg16"))]
pub(super) use block_callback::AnalyzeScanState;
pub(super) use block_domain::AnalyzeBlockDomain;
#[cfg(any(feature = "pg17", feature = "pg18"))]
pub(super) use read_stream::AnalyzeScanState;

use iceberg_lite::scan::TableScan;
use lagodb_arrow::ArrowColumnDecoder;

use self::cursor::AnalyzeBatchCursor;
use self::population::AnalyzePopulation;
use crate::error::{IcebergError, IcebergResult};
use crate::managed_table::gucs::analyze_max_data_files;
use crate::scan::AnalyzeScanInput;

/// Deferred ANALYZE plan. PostgreSQL's ticket count is not available until
/// the first `scan_analyze_next_block` callback.
pub(super) struct AnalyzePreparation {
    scan: TableScan,
    population: AnalyzePopulation,
    decoder: ArrowColumnDecoder,
    virtual_blocks: u64,
}

impl AnalyzePreparation {
    pub(super) fn try_new(
        input: AnalyzeScanInput,
        storage_bytes: u64,
    ) -> IcebergResult<Self> {
        let AnalyzeScanInput {
            scan,
            tasks,
            decoder,
        } = input;
        let population = AnalyzePopulation::try_new(tasks)?;
        let virtual_blocks = AnalyzeBlockDomain::blocks(storage_bytes);
        // With zero blocks PostgreSQL samples nothing and records the
        // relation as empty, so a non-empty population must not proceed.
        if population.physical_rows != 0 && virtual_blocks == 0 {
            return Err(IcebergError::InvariantViolated(
                "non-empty Iceberg population has zero virtual ANALYZE blocks",
            ));
        }
        Ok(Self {
            scan,
            population,
            decoder,
            virtual_blocks,
        })
    }

    const fn virtual_blocks(&self) -> u64 {
        self.virtual_blocks
    }

    const fn physical_rows(&self) -> u64 {
        self.population.physical_rows
    }

    /// Select up to `requested_candidates` rows and open a reader that splits
    /// them across `tickets` callbacks. `live_weight` receives the number of
    /// candidates actually selected and returns each visible row's weight.
    fn open_cursor(
        self,
        requested_candidates: u64,
        tickets: u64,
        live_weight: impl FnOnce(u32) -> f64,
    ) -> IcebergResult<AnalyzeBatchCursor> {
        let mut rng = rand::rng();
        let max_data_files = analyze_max_data_files();
        let sample = self.population.locality_plan(
            requested_candidates,
            max_data_files,
            &mut rng,
        )?;
        let weight = live_weight(sample.candidate_count);
        // SAFETY: AnalyzeScanInput supplies the scan and decoder from one
        // ReadSchemaBinding. Sampling changes selected rows, not the scan
        // projection.
        unsafe {
            AnalyzeBatchCursor::open(
                sample,
                &self.scan,
                self.decoder,
                tickets,
                weight,
            )
        }
    }
}
