//! PostgreSQL's `bigint` ranking window functions.
//!
//! DataFusion's `row_number`, `rank` and `dense_rank` count rows as UInt64,
//! where PostgreSQL's return int8, the type the fragment's outputs and every
//! expression over a rank read. Each function here runs DataFusion's and
//! declares Int64 while planning, so no cast pass follows the window: a
//! count never exceeds its partition's rows, below `i64::MAX`, so its
//! unsigned bits are the same signed value, and each result is
//! reinterpreted in place.
//!
//! DataFusion's `WindowTopN` rule (`enable_window_topn`, off by default and
//! not enabled here) could serve a rank compared with a constant (`rk <= k`)
//! with a per-partition heap (`PartitionedTopKExec`) instead of a sort of
//! every row. It recognizes only DataFusion's own three functions
//! (`supported_window_fn`, datafusion-physical-optimizer `window_topn.rs`),
//! so it skips these, and when it emits the rank column itself it builds
//! UInt64 values (`topk/mod.rs`), not the Int64 these declare. Enabling it
//! needs both: a way for the rule to recognize a ranking kind, best added
//! to DataFusion rather than copied into lagodb, and an Int64 rank column.

use std::ops::Range;
use std::sync::{Arc, LazyLock};

use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{ArrayRef, Int64Array};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, FieldRef, SortOptions};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::functions_window::rank::{dense_rank_udwf, rank_udwf};
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion::logical_expr::function::{
    ExpressionArgs, PartitionEvaluatorArgs, WindowUDFFieldArgs,
};
use datafusion::logical_expr::window_state::WindowAggState;
use datafusion::logical_expr::{
    LimitEffect, PartitionEvaluator, ReversedUDWF, Signature, WindowUDF,
    WindowUDFImpl,
};
use datafusion::physical_expr::PhysicalExpr;

const ROW_NUMBER: &str = "lagodb_row_number";
const RANK: &str = "lagodb_rank";
const DENSE_RANK: &str = "lagodb_dense_rank";

static ROW_NUMBER_UDWF: LazyLock<Arc<WindowUDF>> =
    LazyLock::new(|| PgRankingUdwf::udwf(ROW_NUMBER, row_number_udwf()));
static RANK_UDWF: LazyLock<Arc<WindowUDF>> =
    LazyLock::new(|| PgRankingUdwf::udwf(RANK, rank_udwf()));
static DENSE_RANK_UDWF: LazyLock<Arc<WindowUDF>> =
    LazyLock::new(|| PgRankingUdwf::udwf(DENSE_RANK, dense_rank_udwf()));

pub(super) fn row_number() -> Arc<WindowUDF> {
    Arc::clone(&ROW_NUMBER_UDWF)
}

pub(super) fn rank() -> Arc<WindowUDF> {
    Arc::clone(&RANK_UDWF)
}

pub(super) fn dense_rank() -> Arc<WindowUDF> {
    Arc::clone(&DENSE_RANK_UDWF)
}

/// The function a parallel plan names, for its physical codec.
pub(super) fn by_name(name: &str) -> Option<Arc<WindowUDF>> {
    match name {
        ROW_NUMBER => Some(row_number()),
        RANK => Some(rank()),
        DENSE_RANK => Some(dense_rank()),
        _ => None,
    }
}

/// A DataFusion ranking function whose UInt64 counts are read as Int64.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PgRankingUdwf {
    name: &'static str,
    counts: Arc<WindowUDF>,
}

impl PgRankingUdwf {
    fn udwf(name: &'static str, counts: Arc<WindowUDF>) -> Arc<WindowUDF> {
        Arc::new(WindowUDF::new_from_impl(Self { name, counts }))
    }
}

impl WindowUDFImpl for PgRankingUdwf {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        self.counts.signature()
    }

    fn expressions(&self, expr_args: ExpressionArgs) -> Vec<Arc<dyn PhysicalExpr>> {
        self.counts.expressions(expr_args)
    }

    fn partition_evaluator(
        &self,
        partition_evaluator_args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        let counts = self
            .counts
            .partition_evaluator_factory(partition_evaluator_args)?;
        Ok(Box::new(SignedCounts(counts)))
    }

    fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
        let field = self.counts.field(field_args)?;
        Ok(Arc::new(
            field.as_ref().clone().with_data_type(DataType::Int64),
        ))
    }

    fn sort_options(&self) -> Option<SortOptions> {
        self.counts.sort_options()
    }

    fn reverse_expr(&self) -> ReversedUDWF {
        match self.counts.reverse_expr() {
            // A reversed DataFusion function would count as UInt64 again.
            ReversedUDWF::Reversed(_) => ReversedUDWF::NotSupported,
            reversed => reversed,
        }
    }

    fn limit_effect(&self, args: &[Arc<dyn PhysicalExpr>]) -> LimitEffect {
        self.counts.inner().limit_effect(args)
    }
}

/// A DataFusion ranking evaluator whose counts are returned as Int64.
#[derive(Debug)]
struct SignedCounts(Box<dyn PartitionEvaluator>);

impl SignedCounts {
    fn array(counts: ArrayRef) -> Result<ArrayRef> {
        let Some(counts) = counts.as_primitive_opt::<UInt64Type>() else {
            return Err(DataFusionError::Internal(format!(
                "a ranking window function returned {}",
                counts.data_type()
            )));
        };
        let (_, values, nulls) = counts.clone().into_parts();
        Ok(Arc::new(Int64Array::new(
            ScalarBuffer::from(values.into_inner()),
            nulls,
        )))
    }

    fn scalar(count: ScalarValue) -> Result<ScalarValue> {
        match count {
            ScalarValue::UInt64(count) => {
                Ok(ScalarValue::Int64(count.map(u64::cast_signed)))
            }
            count => Err(DataFusionError::Internal(format!(
                "a ranking window function returned {}",
                count.data_type()
            ))),
        }
    }
}

impl PartitionEvaluator for SignedCounts {
    fn memoize(&mut self, state: &mut WindowAggState) -> Result<()> {
        self.0.memoize(state)
    }

    fn get_range(&self, idx: usize, n_rows: usize) -> Result<Range<usize>> {
        self.0.get_range(idx, n_rows)
    }

    fn is_causal(&self) -> bool {
        self.0.is_causal()
    }

    fn evaluate_all(
        &mut self,
        values: &[ArrayRef],
        num_rows: usize,
    ) -> Result<ArrayRef> {
        Self::array(self.0.evaluate_all(values, num_rows)?)
    }

    fn evaluate(
        &mut self,
        values: &[ArrayRef],
        range: &Range<usize>,
    ) -> Result<ScalarValue> {
        Self::scalar(self.0.evaluate(values, range)?)
    }

    fn evaluate_ranges(
        &mut self,
        values: &[ArrayRef],
        ranges: &[Range<usize>],
    ) -> Result<ArrayRef> {
        Self::array(self.0.evaluate_ranges(values, ranges)?)
    }

    fn evaluate_all_with_rank(
        &self,
        num_rows: usize,
        ranks_in_partition: &[Range<usize>],
    ) -> Result<ArrayRef> {
        Self::array(
            self.0
                .evaluate_all_with_rank(num_rows, ranks_in_partition)?,
        )
    }

    fn supports_bounded_execution(&self) -> bool {
        self.0.supports_bounded_execution()
    }

    fn uses_window_frame(&self) -> bool {
        self.0.uses_window_frame()
    }

    fn include_rank(&self) -> bool {
        self.0.include_rank()
    }
}
