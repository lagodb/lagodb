//! Statement-stable DataFusion filters negotiated by the bound provider.
//!
//! A filter reaches a scan through one of two channels. A PostgreSQL
//! restriction conjunct is held outside the logical plan by the scan binding,
//! so the scan plans exactly the expression whose support it reported. Every
//! other filter is offered by `push_down_filter` and enters
//! `TableScan.filters`: one DataFusion derives, such as a filter inferred
//! across join keys or extracted from an OR, or a restriction conjunct left
//! above the scan that DataFusion rewrote. Later `SimplifyExpressions` passes
//! may still rewrite it there: an OR of equalities on one column, for one,
//! becomes an IN list no provider predicate represents. Such a filter is
//! therefore at most Inexact: the scan plans the shape it finally receives as
//! far as it can, DataFusion keeps evaluating the filter above the scan, and
//! the physical `Pre` filter pushdown removes that copy once the scan proves
//! it applies the same predicate exactly.

use std::ffi::c_void;
use std::fmt;
use std::ptr::NonNull;
use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::expr_rewriter::unnormalize_col;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, PushedDown,
};
use lagodb_core::runtime_api::{PredicateSupport, RuntimePruningPredicate};

use super::predicate::{LogicalPredicateAdapter, PhysicalPredicateAdapter};
use crate::datafusion::scan_callbacks::{
    BoundTableScanHandle, NegotiatedTableScanPredicate,
};

#[derive(Debug, Clone, Default)]
pub(in crate::datafusion) struct StaticFilterSet {
    predicates: Arc<[NegotiatedTableScanPredicate]>,
    summary: StaticFilterSummary,
}

impl StaticFilterSet {
    /// How the bound provider evaluates `filter`, a PostgreSQL restriction
    /// conjunct the scan binding holds outside the logical plan.
    pub(in crate::datafusion) fn support(
        filter: &Expr,
        source_schema: &Schema,
        bound: &BoundTableScanHandle,
    ) -> Result<TableProviderFilterPushDown> {
        let Some(plan) = LogicalPredicateAdapter::new(source_schema).lower(filter)
        else {
            return Ok(TableProviderFilterPushDown::Unsupported);
        };
        // TODO: Measure the cost of materializing a provider predicate here only
        // to close it after reading support; plan() negotiates it again for use.
        // If material, expose capability analysis backed by the same provider
        // rules as predicate construction, preserving Exact/Inexact decisions
        // and residual ownership without a separate support allowlist.
        let planned = bound
            .negotiate_predicate(plan.predicate())
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        Ok(if let Some(planned) = planned {
            let support = planned.support();
            planned
                .close()
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            Self::pushdown(support, plan.is_complete())
        } else {
            TableProviderFilterPushDown::Unsupported
        })
    }

    /// Support for `filter`, a filter `push_down_filter` offers through
    /// `TableProvider::supports_filters_pushdown`. It stays in
    /// `TableScan.filters`, which DataFusion may still rewrite before
    /// `scan()`, so the provider never promises to evaluate it exactly.
    pub(in crate::datafusion) fn offered_support(
        filter: &Expr,
        source_schema: &Schema,
        bound: &BoundTableScanHandle,
    ) -> Result<TableProviderFilterPushDown> {
        Ok(match Self::support(filter, source_schema, bound)? {
            TableProviderFilterPushDown::Exact => {
                TableProviderFilterPushDown::Inexact
            }
            support => support,
        })
    }

    /// Negotiates each filter in the shape `scan()` received it, for the scan
    /// whose output column `i` reads source position `projection[i]`.
    ///
    /// A filter that no longer lowers, or that the provider declines, is
    /// skipped. Only an offered filter can be: it is at most Inexact, so
    /// DataFusion still evaluates it above the scan. A held restriction
    /// conjunct is the expression whose support was reported, and the
    /// provider's negotiation against the immutable bound scan is stable.
    pub(in crate::datafusion) fn plan(
        filters: &[Expr],
        source_schema: &Schema,
        projection: &[usize],
        bound: &BoundTableScanHandle,
    ) -> Result<Self> {
        let adapter = LogicalPredicateAdapter::new(source_schema);
        let mut predicates = Vec::with_capacity(filters.len());
        let mut exact = Vec::new();
        let mut exact_text = Vec::new();
        let mut conservative_text = Vec::new();
        for filter in filters {
            let Some(plan) = adapter.lower(filter) else {
                continue;
            };
            let Some(planned) = bound
                .negotiate_predicate(plan.predicate())
                .map_err(|error| DataFusionError::External(Box::new(error)))?
            else {
                continue;
            };
            let text = unnormalize_col(plan.source().clone())
                .human_display()
                .to_string();
            if matches!(
                Self::pushdown(planned.support(), plan.is_complete()),
                TableProviderFilterPushDown::Exact
            ) {
                exact_text.push(text);
                exact.push(plan.into_predicate().into_owned());
            } else {
                conservative_text.push(text);
            }
            predicates.push(planned);
        }
        Ok(Self {
            predicates: predicates.into(),
            summary: StaticFilterSummary {
                exact: exact.into(),
                source_position_by_output: projection.into(),
                explain: PushedFilterExplain::new(exact_text, conservative_text),
            },
        })
    }

    pub(in crate::datafusion) fn handles(&self) -> Vec<NonNull<c_void>> {
        self.predicates
            .iter()
            .map(NegotiatedTableScanPredicate::handle)
            .collect()
    }

    pub(in crate::datafusion) const fn summary(&self) -> &StaticFilterSummary {
        &self.summary
    }

    /// Releases the provider predicates once task planning has consumed
    /// them, keeping only the handle-free facts a plan node needs.
    pub(in crate::datafusion) fn into_summary(self) -> StaticFilterSummary {
        self.summary
    }

    /// Only a complete translation the provider applies exactly lets
    /// DataFusion drop its own evaluation of the filter.
    const fn pushdown(
        support: PredicateSupport,
        complete: bool,
    ) -> TableProviderFilterPushDown {
        match (support, complete) {
            (PredicateSupport::Exact, true) => TableProviderFilterPushDown::Exact,
            (PredicateSupport::Exact, false)
            | (PredicateSupport::Conservative, _) => {
                TableProviderFilterPushDown::Inexact
            }
        }
    }
}

/// Handle-free facts about the static filters one scan node applies: their
/// EXPLAIN text, and each complete, provider-exact predicate by which the node
/// recognizes a filter above it that it already evaluates.
#[derive(Debug, Clone, Default)]
pub(in crate::datafusion) struct StaticFilterSummary {
    /// Predicates over source positions.
    exact: Arc<[RuntimePruningPredicate<'static>]>,
    /// Source position of each output column, which a parent filter
    /// references.
    source_position_by_output: Arc<[usize]>,
    explain: PushedFilterExplain,
}

impl StaticFilterSummary {
    /// A summary that absorbs no parent filter: a decoded parallel task,
    /// whose leader already ran the `Pre` pushdown before distributing the
    /// plan, or a scan whose source is not prepared.
    pub(in crate::datafusion) fn explained(explain: PushedFilterExplain) -> Self {
        Self {
            explain,
            ..Self::default()
        }
    }

    pub(in crate::datafusion) const fn explain(&self) -> &PushedFilterExplain {
        &self.explain
    }

    /// `Pre` filter pushdown: absorbs a parent filter only when it lowers
    /// completely, leaving no residual, to a predicate equal to one the
    /// provider applies exactly, so DataFusion may drop its own evaluation.
    /// A partly lowered filter can still equal such a predicate, as the
    /// superset `a = 1 OR b = 2` of `(a = 1 AND f(c)) OR b = 2` does; it
    /// stays above the scan like every other filter.
    pub(in crate::datafusion) fn absorb(
        &self,
        parent_filters: &[ChildFilterPushdownResult],
        output_schema: &Schema,
    ) -> Vec<PushedDown> {
        if self.exact.is_empty() {
            return vec![PushedDown::No; parent_filters.len()];
        }
        let adapter = PhysicalPredicateAdapter::new(
            &self.source_position_by_output,
            output_schema,
        );
        parent_filters
            .iter()
            .map(|parent| match adapter.plan(&parent.filter).into_parts() {
                (Some(predicate), None) if self.exact.contains(&predicate) => {
                    PushedDown::Yes
                }
                _ => PushedDown::No,
            })
            .collect()
    }
}

/// EXPLAIN text of the filters lowered to a scan's provider: exact ones the
/// provider evaluates completely, conservative ones it applies as a safe
/// superset. Exact describes the provider's evaluation, not the plan above
/// it: DataFusion still evaluates an offered exact filter unless the `Pre`
/// pushdown absorbed it, and every conservative one. A conservative entry
/// shows only the conjuncts that survived lowering; the provider may prune
/// with fewer of them, since negotiation reports its support but not the
/// conjuncts it kept. The vocabulary matches the relation-scan `Pushed
/// Filter` sections.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(in crate::datafusion) struct PushedFilterExplain {
    exact: Arc<[String]>,
    conservative: Arc<[String]>,
}

impl PushedFilterExplain {
    pub(in crate::datafusion) fn new(
        exact: Vec<String>,
        conservative: Vec<String>,
    ) -> Self {
        Self {
            exact: exact.into(),
            conservative: conservative.into(),
        }
    }

    pub(in crate::datafusion) fn exact(&self) -> &[String] {
        &self.exact
    }

    pub(in crate::datafusion) fn conservative(&self) -> &[String] {
        &self.conservative
    }
}

/// Appends each non-empty list to an operator's details, so a scan without
/// provider filters keeps its plain description.
impl fmt::Display for PushedFilterExplain {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (label, filters) in [
            ("pushed_exact", &self.exact),
            ("pushed_conservative", &self.conservative),
        ] {
            if !filters.is_empty() {
                write!(formatter, ", {label}=[{}]", filters.join(", "))?;
            }
        }
        Ok(())
    }
}
