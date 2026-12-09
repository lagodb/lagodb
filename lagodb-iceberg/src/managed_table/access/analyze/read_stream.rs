//! PostgreSQL 17/18 ANALYZE sampling over the `ReadStream` block protocol.
//!
//! The first block callback drains the stream, so the ticket count and
//! `targrows` are known before any data file is selected.

use std::mem;

use lagodb_core::prelude::*;

use super::AnalyzePreparation;
use super::cursor::AnalyzeBatchCursor;
use crate::error::IcebergError;

/// Aggregate state for the two PostgreSQL ANALYZE callbacks.
pub(in super::super) struct AnalyzeScanState {
    phase: AnalyzeScanPhase,
}

enum AnalyzeScanPhase {
    Pending(AnalyzePreparation),
    Ready(AnalyzeBatchCursor),
    /// Entered while transitioning out of `Pending`, after a failed start, or
    /// after an empty relation returns `false` from `next_block`. PostgreSQL
    /// never calls `next_block` or `next_tuple` again once `next_block` returns
    /// `false` or raises `ERROR`.
    Closed,
}

impl AnalyzeScanState {
    pub(in super::super) fn pending(preparation: AnalyzePreparation) -> Self {
        Self {
            phase: AnalyzeScanPhase::Pending(preparation),
        }
    }

    pub(in super::super) fn next_block(
        &mut self,
        stream: &AnalyzeReadStreamHandle,
    ) -> AmResult<bool> {
        match &mut self.phase {
            AnalyzeScanPhase::Ready(cursor) => Ok(cursor.next_ticket()),
            AnalyzeScanPhase::Pending(_) => self.begin_sampling(stream),
            AnalyzeScanPhase::Closed => unreachable!(
                "PostgreSQL stops requesting ANALYZE blocks after next_block returns false or raises ERROR"
            ),
        }
    }

    /// Drain PostgreSQL's tickets on the first block callback and open the
    /// sample they select.
    fn begin_sampling(&mut self, stream: &AnalyzeReadStreamHandle) -> AmResult<bool> {
        let AnalyzeScanPhase::Pending(preparation) =
            mem::replace(&mut self.phase, AnalyzeScanPhase::Closed)
        else {
            unreachable!("only the Pending phase begins ANALYZE sampling");
        };
        let tickets = stream.drain_tickets()?;
        let virtual_blocks = preparation.virtual_blocks();
        // Live-row weights scale by `virtual_blocks` while PostgreSQL scales
        // by its block count; relation_size reported both from one snapshot.
        if tickets.population_blocks() != virtual_blocks {
            return Err(IcebergError::InvariantViolated(
                "ANALYZE virtual blocks differ from the relation size PostgreSQL sampled",
            )
            .into());
        }
        let ticket_count = tickets.tickets();
        if ticket_count == 0 {
            return Ok(false);
        }
        let physical_rows = preparation.physical_rows();
        // PostgreSQL selects `min(virtual_blocks, target_rows)` tickets, which
        // either covers every virtual block or is `target_rows` itself. Both
        // cases request `target_rows` candidates, the size PostgreSQL samples.
        let mut cursor = preparation.open_cursor(
            tickets.target_rows(),
            ticket_count,
            |candidate_count| {
                Self::live_weight(
                    physical_rows,
                    virtual_blocks,
                    ticket_count,
                    candidate_count,
                )
            },
        )?;
        let accepted = cursor.next_ticket();
        self.phase = AnalyzeScanPhase::Ready(cursor);
        Ok(accepted)
    }

    pub(in super::super) fn next_tuple(
        &mut self,
        out: &mut SlotDatumWriter<'_>,
    ) -> AmResult<AnalyzeTupleOutcome> {
        match &mut self.phase {
            AnalyzeScanPhase::Ready(cursor) => Ok(cursor.next_tuple(out)?),
            AnalyzeScanPhase::Pending(_) | AnalyzeScanPhase::Closed => {
                unreachable!(
                    "PostgreSQL requests ANALYZE tuples only after an accepted block"
                )
            }
        }
    }

    fn live_weight(
        physical_rows: u64,
        virtual_blocks: u64,
        ticket_count: u64,
        candidate_count: u32,
    ) -> f64 {
        if candidate_count == 0 {
            return 0.0;
        }
        (ticket_count as f64 / virtual_blocks as f64)
            * (physical_rows as f64 / f64::from(candidate_count))
    }
}
