//! Compilation of validated query semantics into DataFusion plans.

mod aggregate;
mod arithmetic;
mod cte;
mod decimal;
mod expression;
mod logical;
mod null_sensitive;
mod plan;
mod runtime_value;
mod scalar;
mod set_operation;
mod window;

use arrow_schema::DataType;
use datafusion::common::DataFusionError;
use pgrx::pg_sys;

pub(super) use cte::{CteScanInstance, CteSegmentScan, CteWrite};
pub(super) use expression::DataFusionExpressionCompiler;
pub(super) use logical::DataFusionLogicalPlanCompiler;
pub(super) use null_sensitive::NullSensitiveAntiJoin;
pub(super) use plan::{
    CompiledParallelPlan, DataFusionPlanCompiler, PreStage, PreStageOutput,
};

#[derive(Debug, thiserror::Error)]
pub(super) enum DataFusionPlanError {
    #[error("DataFusion plan compilation failed")]
    DataFusion(#[from] DataFusionError),
    #[error("query fragment references missing table scan {index}")]
    MissingScan { index: usize },
    #[error(
        "query expression references unprojected attribute {attno} in scan {scan}"
    )]
    MissingColumn {
        scan: usize,
        attno: pg_sys::AttrNumber,
    },
    #[error(
        "query expression uses unsupported PostgreSQL comparison operator {oid:?}"
    )]
    UnsupportedOperator { oid: pg_sys::Oid },
    #[error("query runtime value {index} is missing")]
    MissingRuntimeValue { index: usize },
    #[error("query runtime value has unsupported PostgreSQL type {oid:?}")]
    UnsupportedRuntimeType { oid: pg_sys::Oid },
    #[error("query runtime value could not be decoded as PostgreSQL type {oid:?}")]
    InvalidRuntimeValue { oid: pg_sys::Oid },
    #[error("LIMIT/OFFSET value is outside the execution range")]
    InvalidLimit,
    #[error("STRING_AGG delimiter is not valid UTF-8")]
    InvalidStringAggDelimiter,
    #[error("PostgreSQL expression fallback has an unsupported type contract")]
    UnsupportedPostgresExpression,
    #[error("NUMERIC expression operand has no fixed decimal execution type")]
    UntypedDecimalOperand,
    #[error(
        "aggregate output {output} has DataFusion type {found}, not planned {planned}"
    )]
    AggregateTypeMismatch {
        output: usize,
        planned: DataType,
        found: DataType,
    },
}
