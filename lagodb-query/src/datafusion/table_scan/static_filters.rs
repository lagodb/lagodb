//! Statement-stable DataFusion filters negotiated by the bound provider.

use std::ffi::c_void;
use std::fmt;
use std::ptr::NonNull;
use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::expr_rewriter::unnormalize_col;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use lagodb_core::runtime_api::PredicateSupport;

use super::predicate::LogicalPredicateAdapter;
use crate::datafusion::scan_callbacks::{
    BoundTableScanHandle, NegotiatedTableScanPredicate,
};

#[derive(Debug, Clone, Default)]
pub(in crate::datafusion) struct StaticFilterSet {
    predicates: Arc<[NegotiatedTableScanPredicate]>,
    explain: PushedFilterExplain,
}

impl StaticFilterSet {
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

    pub(in crate::datafusion) fn plan(
        filters: &[Expr],
        source_schema: &Schema,
        bound: &BoundTableScanHandle,
    ) -> Result<Self> {
        let adapter = LogicalPredicateAdapter::new(source_schema);
        let mut predicates = Vec::with_capacity(filters.len());
        let mut exact = Vec::new();
        let mut conservative = Vec::new();
        for filter in filters {
            let plan = adapter.lower(filter).ok_or_else(|| {
                DataFusionError::Plan(
                    "table scan received a filter outside the provider-neutral predicate IR"
                        .to_owned(),
                )
            })?;
            let Some(planned) = bound
                .negotiate_predicate(plan.predicate())
                .map_err(|error| DataFusionError::External(Box::new(error)))?
            else {
                return Err(DataFusionError::Plan(
                    "table scan provider rejected a previously advertised filter"
                        .to_owned(),
                ));
            };
            let text = unnormalize_col(plan.source().clone())
                .human_display()
                .to_string();
            if matches!(
                Self::pushdown(planned.support(), plan.is_complete()),
                TableProviderFilterPushDown::Exact
            ) {
                exact.push(text);
            } else {
                conservative.push(text);
            }
            predicates.push(planned);
        }
        Ok(Self {
            predicates: predicates.into(),
            explain: PushedFilterExplain::new(exact, conservative),
        })
    }

    pub(in crate::datafusion) fn handles(&self) -> Vec<NonNull<c_void>> {
        self.predicates
            .iter()
            .map(NegotiatedTableScanPredicate::handle)
            .collect()
    }

    pub(in crate::datafusion) const fn explain(&self) -> &PushedFilterExplain {
        &self.explain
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

/// EXPLAIN text of the filters lowered to a scan's provider: exact ones only
/// the provider evaluates, conservative ones DataFusion still evaluates above
/// the scan. A conservative entry shows only the conjuncts that survived
/// lowering; the provider may prune with fewer of them, since negotiation
/// reports its support but not the conjuncts it kept. The vocabulary matches
/// the relation-scan `Pushed Filter` sections.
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
