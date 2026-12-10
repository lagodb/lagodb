//! CustomPath planning for one validated relation and provider.

use pgrx::pg_sys;

use crate::customscan::ScanPurpose;
use crate::customscan::error::CustomScanError;
use crate::customscan::planning::builder::EmitCustomPathContext;
use crate::customscan::planning::candidate::CustomScanCandidate;
use crate::customscan::provider::{
    ErasedFilterPlanner, ErasedProvider, PathVariantKind,
};
use crate::expr::planning::ParameterizedCandidates;
use crate::expr::pushdown::{FilterPlanningContext, PathFilterSet, ScanClauseSource};

/// Plans every CustomPath variant for one validated relation/provider pair.
pub(super) struct CustomScanPathPlanner {
    candidate: CustomScanCandidate,
    provider: &'static dyn ErasedProvider,
    filter_planner: Box<dyn ErasedFilterPlanner>,
    base_filters: PathFilterSet,
}

impl CustomScanPathPlanner {
    /// # Safety
    ///
    /// Planner pointers captured by `candidate` must remain live.
    pub(super) unsafe fn new(
        candidate: CustomScanCandidate,
        provider: &'static dyn ErasedProvider,
    ) -> Result<Self, CustomScanError> {
        let rel = candidate.rel();
        let relation = unsafe { candidate.relation_context() };
        let context = FilterPlanningContext::new(
            relation.rel_oid(),
            unsafe { (*rel).relid },
            unsafe {
                let user = (*rel).userid;
                if user == pg_sys::InvalidOid {
                    pg_sys::GetUserId()
                } else {
                    user
                }
            },
        );
        let mut filter_planner = provider.begin_filter_planning(&context, rel)?;
        let base_filters = unsafe {
            filter_planner
                .negotiate((*rel).baserestrictinfo, ScanClauseSource::BaseRestriction)
        }?;
        Ok(Self {
            candidate,
            provider,
            filter_planner,
            base_filters,
        })
    }

    /// Emit Plain first, followed by useful JoinParameterized variants.
    /// Returns whether the provider built the Plain variant.
    pub(super) unsafe fn emit(&mut self) -> Result<bool, CustomScanError> {
        let plain = unsafe { self.emit_plain_variant()? };
        unsafe { self.emit_parameterized_variants()? };
        Ok(plain)
    }

    unsafe fn emit_plain_variant(&mut self) -> Result<bool, CustomScanError> {
        let rel = self.candidate.rel();
        let required_outer = unsafe { pg_sys::bms_copy((*rel).lateral_relids) };

        if required_outer.is_null() {
            return unsafe {
                self.emit_path(
                    PathVariantKind::Plain,
                    required_outer,
                    &self.base_filters,
                )
            };
        }

        let lateral_filters = unsafe { self.resolve_and_plan(required_outer)? };
        let filters = self.base_filters.merged(&lateral_filters);
        unsafe { self.emit_path(PathVariantKind::Plain, required_outer, &filters) }
    }

    unsafe fn emit_parameterized_variants(&mut self) -> Result<(), CustomScanError> {
        let root = self.candidate.root();
        let rel = self.candidate.rel();
        let candidates = unsafe { ParameterizedCandidates::new(rel).enumerate(root) };

        for outer_relids in candidates {
            let ppi_filters = unsafe { self.resolve_and_plan(outer_relids)? };
            let Some(filters) = ParameterizedVariant::new(
                self.candidate.purpose(),
                &self.base_filters,
                &ppi_filters,
            )
            .merged_filters() else {
                continue;
            };
            unsafe {
                self.emit_path(
                    PathVariantKind::JoinParameterized,
                    outer_relids,
                    &filters,
                )?
            };
        }
        Ok(())
    }

    unsafe fn resolve_and_plan(
        &mut self,
        outer_relids: pg_sys::Relids,
    ) -> Result<PathFilterSet, CustomScanError> {
        let param_info = unsafe {
            pg_sys::get_baserel_parampathinfo(
                self.candidate.root(),
                self.candidate.rel(),
                outer_relids,
            )
        };
        let ppi_clauses = unsafe { (*param_info).ppi_clauses };
        unsafe {
            self.filter_planner
                .negotiate(ppi_clauses, ScanClauseSource::Movable)
        }
    }

    unsafe fn emit_path(
        &self,
        kind: PathVariantKind,
        required_outer: *mut pg_sys::Bitmapset,
        filters: &PathFilterSet,
    ) -> Result<bool, CustomScanError> {
        let ctx = EmitCustomPathContext {
            root: self.candidate.root(),
            baserel: self.candidate.rel(),
            purpose: self.candidate.purpose(),
            kind,
            required_outer,
            filters,
            pruning_units: self.filter_planner.pruning_units(),
        };
        unsafe { self.provider.emit_path(&ctx) }
    }
}

struct ParameterizedVariant<'a> {
    purpose: ScanPurpose,
    base_filters: &'a PathFilterSet,
    ppi_filters: &'a PathFilterSet,
}

impl<'a> ParameterizedVariant<'a> {
    fn new(
        purpose: ScanPurpose,
        base_filters: &'a PathFilterSet,
        ppi_filters: &'a PathFilterSet,
    ) -> Self {
        Self {
            purpose,
            base_filters,
            ppi_filters,
        }
    }

    fn merged_filters(&self) -> Option<PathFilterSet> {
        (self.purpose.is_modify_target() || self.ppi_filters.has_planned_filters())
            .then(|| self.base_filters.merged(self.ppi_filters))
    }
}
