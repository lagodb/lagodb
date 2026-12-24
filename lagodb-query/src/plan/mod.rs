//! Provider-neutral semantic query plan substrate.

mod codec;
mod costing;
mod explain;
mod ir;
mod layout;
mod selected_plan;
mod table_scan_filter;

pub use codec::{QueryPlanData, QueryPlanDataError};
pub use costing::{
    CostingContext, HashBuildEstimate, PlanCost, PlanEstimate, QueryCostError,
    QueryCostEstimator, ScanCostTable, SpillCosting,
};
pub use explain::{
    PlanExplainNode, PlanExplainProperty, PlanExplainRelation, PlanExplainValue,
};
pub use ir::{
    AggCall, AggregateArguments, AggregateDecomposition, AggregateKind,
    AggregateNode, AggregateOrderExpr, BooleanTestKind, BpcharWidth, CaseWhen,
    ComparisonKind, CteDefinition, CteNode, CteScanNode, Decimal128Semantics,
    DecimalBound, DecimalOperator, DecimalRounding, ExecutionExpr,
    ExecutionScalarRepr, FilterNode, FixedDecimalType, GroupExpr, GroupingCall,
    GroupingCascade, GroupingSets, JoinKey, JoinNode, JoinType, LimitEstimate,
    LimitNode, MarkFilter, NullSensitiveAntiMode, NumericRepr, PostgresEvalExpr,
    PostgresEvalInput, PostgresExprVolatility, Precomputed, ProjectExpr, ProjectNode,
    QueryFragment, QueryNode, QueryPlanError, RelationValueRef, ScalarFunctionKind,
    ScalarFunctionNotation, ScalarSemantics, ScalarSubquery, ScanNode,
    SetOperationKind, SetOperationNode, SortComparison, SortDirection, SortExpr,
    SortFamily, SortNode, SortOperator, WindowCall, WindowFrame, WindowFunction,
    WindowInputEstimate, WindowNode, WindowOrderExpr,
};
pub use lagodb_core::query_contract::OutputId;
pub use layout::{QueryTupleLayout, QueryTupleSlot};
pub use selected_plan::{
    PlannedTableScan, SelectedQueryPlan, SelectedQueryPlanError,
};
pub use table_scan_filter::TableScanFilterExplain;
