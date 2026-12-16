//! Generic PostgreSQL Foreign Data Wrapper framework.
//!
//! Scan, modify, import-schema, analyze, and truncate are optional capability
//! facets of one provider identity. Their PostgreSQL callback lifecycles remain
//! separate.

mod attribute_target_name;
mod import;
mod maintenance;
mod modify;
mod payload;
mod provider;
mod routine;
mod row_identity;
mod row_identity_registry;
mod scan;
mod system_column;
mod validation;

pub use crate::plan_data::{
    PlanDataReader as ForeignPrivateReader, PlanDataWriter as ForeignPrivateWriter,
};
pub use import::{FdwImportSchema, ForeignImportError, ForeignImportSchemaContext};
pub use maintenance::{
    FdwAnalyze, FdwTruncate, ForeignAnalyzeContext, ForeignAnalyzeSupport,
    ForeignSampleContext, ForeignSampleStatistics, ForeignTableMaintenanceError,
    ForeignTableMaintenancePhase, ForeignTruncateBehavior, ForeignTruncateContext,
    ReservoirDecision, ReservoirSampler,
};
pub use modify::{
    FdwModify, ForeignInsertBatch, ForeignInsertBeginContext,
    ForeignModifyBeginContext, ForeignModifyCapabilities, ForeignModifyError,
    ForeignModifyOperation, ForeignModifyOutcome, ForeignModifyPhase,
    ForeignModifyPlanContext, ForeignModifyPlanSpec, ForeignModifyPrivate,
    ForeignModifyRelationContext, ForeignModifyState, ForeignReturnedIdentity,
    ForeignRowIdentity, ForeignRowIdentityKind, ForeignUpdateTargetContext,
    ModifyPlanSlot, ModifySlot, register_copy_command_lifecycle,
};
pub use provider::ForeignDataWrapper;
pub use routine::{
    FdwRoutine, register_analyze, register_import_schema, register_modify,
    register_scan, register_truncate,
};
pub use row_identity::{ForeignRowIdentityError, ForeignRowIdentityRequirement};
pub use scan::{
    BeginForeignScanContext, ColumnRequirements, CopyDocumentSource, CopyFromScan,
    FdwScan, ForeignExpressionValue, ForeignExprs, ForeignFilterExplainValues,
    ForeignPathBuilder, ForeignPathContext, ForeignPathKey, ForeignPathKeys,
    ForeignPathSpec, ForeignPlanContext, ForeignPlanFilter, ForeignPlanFilters,
    ForeignPlanPrivate, ForeignPlanQualLocation, ForeignPlanSpec, ForeignRelContext,
    ForeignRelSize, ForeignRelSizeContext, ForeignScanError, ForeignScanPhase,
    ForeignScanResult, PathVariantKind, ReScanForeignScanContext, Relids,
    RuntimeExpressionValues, ScanDatumWriter, ScanOutputColumn, ScanProjection,
    ScanProjectionPolicy, ScanSlotWriter, StartForeignScanContext,
};
pub use validation::ForeignValidationError;

/// Entry point used by the generated `#[pg_fdw]` registration code.
#[doc(hidden)]
pub mod __private {
    pub use super::routine::new_routine;
    pub use super::validation::run_validator;
}

/// Common imports for FDW providers.
pub mod prelude {
    pub use super::{
        FdwAnalyze, FdwImportSchema, FdwModify, FdwRoutine, FdwScan, FdwTruncate,
        ForeignDataWrapper, ForeignImportError, ForeignImportSchemaContext,
        ForeignInsertBatch, ForeignValidationError, register_analyze,
        register_import_schema, register_modify, register_scan, register_truncate,
    };
}
