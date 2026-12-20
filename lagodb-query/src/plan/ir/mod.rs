//! Provider-neutral relational IR for query offload.

mod aggregate;
mod cte;
mod decimal;
mod expression;
mod expression_validation;
mod join;
mod limit;
mod ordering;
mod postgres_fallback;
mod project;
mod scalar_subquery;
mod semantics;
mod set_operation;
mod sort;
mod topology;
mod window;

pub use aggregate::{
    AggCall, AggregateArguments, AggregateDecomposition, AggregateKind,
    AggregateNode, AggregateOrderExpr, GroupExpr, GroupingCall, GroupingSets,
};
pub use cte::{CteDefinition, CteNode, CteScanNode};
pub use decimal::{DecimalOperator, DecimalRounding, FixedDecimalType};
pub use expression::{
    BooleanTestKind, BpcharWidth, CaseWhen, DecimalBound, ExecutionExpr,
    ExecutionScalarRepr, PostgresEvalExpr, PostgresEvalInput, PostgresExprVolatility,
    ScalarFunctionKind, ScalarFunctionNotation,
};
pub(in crate::plan) use expression_validation::PlanExpressionValidator;
pub use join::{
    JoinKey, JoinNode, JoinType, MarkFilter, NullSensitiveAntiMode, RelationValueRef,
};
pub use limit::{LimitEstimate, LimitNode};
pub use ordering::{SortComparison, SortDirection, SortFamily, SortOperator};
pub use project::{ProjectExpr, ProjectNode};
pub use scalar_subquery::{Precomputed, ScalarSubquery};
pub use semantics::{
    ComparisonKind, Decimal128Semantics, NumericRepr, ScalarSemantics,
};
pub use set_operation::{SetOperationKind, SetOperationNode};
pub use sort::{SortExpr, SortNode};
pub use window::{
    WindowCall, WindowFrame, WindowFunction, WindowNode, WindowOrderExpr,
};

use lagodb_core::expr::ColumnRef;
use lagodb_core::query_contract::ScanId;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum QueryPlanError {
    #[error("scan identity {index} is outside the planned scan table")]
    ScanOutOfBounds { index: usize },
    #[error("planned scan identity {index} is not referenced by the query fragment")]
    UnusedScan { index: usize },
    #[error("scan identity {index} is referenced more than once")]
    DuplicateScanReference { index: usize },
    #[error("output identity {index} is outside the query output layout")]
    OutputOutOfBounds { index: usize },
    #[error("output identity {index} is defined more than once")]
    DuplicateOutput { index: usize },
    #[error("join node must contain an equi key, except for a semi/anti join")]
    EmptyJoinKeys,
    #[error("join key is outside the exact DataFusion hash-equality contract")]
    UnsupportedJoinKey,
    #[error("join key does not reference one column from each input")]
    MismatchedJoinKey,
    #[error("operator row estimate must be finite and non-negative")]
    InvalidOperatorRows,
    #[error("aggregate node must contain at least one group key or aggregate")]
    EmptyAggregate,
    #[error("sort node must contain at least one key")]
    EmptySort,
    #[error("sort key is outside the exact DataFusion ordering contract")]
    UnsupportedSortKey,
    #[error("limit node must contain LIMIT or OFFSET")]
    EmptyLimit,
    #[error("limit cost estimate does not match its LIMIT/OFFSET expressions")]
    InvalidLimitEstimate,
    #[error("scan projection must contain every referenced source column")]
    MissingProjectedColumn,
    #[error("scan projection contains a column belonging to another scan")]
    MismatchedScanColumn,
    #[error("scan projection contains the same attribute more than once")]
    DuplicateProjectedColumn,
    #[error("predicate is outside the proven integer scalar semantics")]
    UnsupportedPredicate,
    #[error("runtime value identity is outside the query runtime layout")]
    RuntimeValueOutOfBounds,
    #[error("runtime value type has no DataFusion scalar representation")]
    UnsupportedRuntimeValueType,
    #[error("aggregate OID/type/option combination is not supported")]
    UnsupportedAggregate,
    #[error("group key is outside the exact hash-grouping contract")]
    UnsupportedGroupKey,
    #[error("query output layout differs from the fragment outputs")]
    TupleLayoutOutputMismatch,
    #[error("query fragment root must be a projection")]
    RootNotProjection,
    #[error("query fragment topology is outside the implemented offload pipeline")]
    UnsupportedTopology,
    #[error("query output layout type differs from an expression result type")]
    TupleLayoutTypeMismatch,
    #[error("query output layout nullability differs from expression semantics")]
    TupleLayoutNullabilityMismatch,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanNode {
    scan: ScanId,
    columns: Box<[ColumnRef]>,
    filter: Option<ExecutionExpr>,
    derived_filter: Option<ExecutionExpr>,
    estimated_rows: RowEstimate,
    estimated_width: i32,
}

impl ScanNode {
    pub fn new(
        scan: ScanId,
        columns: Box<[ColumnRef]>,
        filter: Option<ExecutionExpr>,
        derived_filter: Option<ExecutionExpr>,
        estimated_rows: f64,
        estimated_width: i32,
    ) -> Result<Self, QueryPlanError> {
        Ok(Self {
            scan,
            columns,
            filter,
            derived_filter,
            estimated_rows: RowEstimate::try_new(estimated_rows)?,
            estimated_width,
        })
    }

    #[inline]
    pub const fn scan(&self) -> ScanId {
        self.scan
    }

    #[inline]
    pub fn columns(&self) -> &[ColumnRef] {
        &self.columns
    }

    #[inline]
    pub const fn filter(&self) -> Option<&ExecutionExpr> {
        self.filter.as_ref()
    }

    /// The condition a shared CTE's references imply on the rows they read,
    /// which the scan filters by with [`Self::filter`]. PostgreSQL's plan has
    /// no such filter, so its estimates exclude it.
    #[inline]
    pub const fn derived_filter(&self) -> Option<&ExecutionExpr> {
        self.derived_filter.as_ref()
    }

    /// Every condition the scan filters by: its own, then the derived one.
    /// Only the plan codec and EXPLAIN tell the two apart.
    pub fn filters(&self) -> impl Iterator<Item = &ExecutionExpr> {
        self.filter.iter().chain(&self.derived_filter)
    }

    /// PostgreSQL's estimate of rows leaving this scan's restrictions.
    #[inline]
    pub const fn estimated_rows(&self) -> f64 {
        self.estimated_rows.get()
    }

    /// PostgreSQL's estimate of the average projected row width in bytes.
    #[inline]
    pub const fn estimated_width(&self) -> i32 {
        self.estimated_width
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilterNode {
    input: Box<QueryNode>,
    predicate: ExecutionExpr,
    estimated_rows: RowEstimate,
    having: bool,
    scalars: Box<[ScalarSubquery]>,
}

impl FilterNode {
    /// A filter of rows, comparing their values.
    pub fn new(
        input: QueryNode,
        predicate: ExecutionExpr,
        estimated_rows: f64,
    ) -> Result<Self, QueryPlanError> {
        Self::with_role(input, predicate, estimated_rows, false, Box::default())
    }

    /// A query level's HAVING over its grouping Aggregate, comparing its
    /// aggregate results in PostgreSQL's declared types, and the values of
    /// the `scalars` it reads.
    pub fn having(
        input: QueryNode,
        predicate: ExecutionExpr,
        scalars: Box<[ScalarSubquery]>,
        estimated_rows: f64,
    ) -> Result<Self, QueryPlanError> {
        Self::with_role(input, predicate, estimated_rows, true, scalars)
    }

    pub(crate) fn with_role(
        input: QueryNode,
        predicate: ExecutionExpr,
        estimated_rows: f64,
        having: bool,
        scalars: Box<[ScalarSubquery]>,
    ) -> Result<Self, QueryPlanError> {
        if !having && !scalars.is_empty() {
            return Err(QueryPlanError::UnsupportedTopology);
        }
        Ok(Self {
            input: Box::new(input),
            predicate,
            estimated_rows: RowEstimate::try_new(estimated_rows)?,
            having,
            scalars,
        })
    }

    /// Whether this filter is a HAVING.
    #[inline]
    pub const fn is_having(&self) -> bool {
        self.having
    }

    pub fn input(&self) -> &QueryNode {
        &self.input
    }

    /// The scalar subqueries a HAVING reads.
    #[inline]
    pub fn scalars(&self) -> &[ScalarSubquery] {
        &self.scalars
    }

    pub const fn predicate(&self) -> &ExecutionExpr {
        &self.predicate
    }

    #[inline]
    pub const fn estimated_rows(&self) -> f64 {
        self.estimated_rows.get()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RowEstimate(u64);

impl RowEstimate {
    pub(super) fn try_new(rows: f64) -> Result<Self, QueryPlanError> {
        if !rows.is_finite() || rows < 0.0 {
            return Err(QueryPlanError::InvalidOperatorRows);
        }
        Ok(Self(rows.to_bits()))
    }

    #[inline]
    pub(super) const fn get(self) -> f64 {
        f64::from_bits(self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryNode {
    Scan(ScanNode),
    Join(JoinNode),
    Aggregate(AggregateNode),
    Filter(FilterNode),
    Project(ProjectNode),
    SetOperation(SetOperationNode),
    Window(WindowNode),
    Cte(CteNode),
    CteScan(CteScanNode),
    Sort(SortNode),
    Limit(LimitNode),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryFragment {
    root: QueryNode,
}

impl QueryFragment {
    pub fn new(root: QueryNode) -> Self {
        Self { root }
    }

    #[inline]
    pub const fn root(&self) -> &QueryNode {
        &self.root
    }

    pub fn into_root(self) -> QueryNode {
        self.root
    }

    pub(crate) fn output_project(&self) -> Option<&ProjectNode> {
        let mut node = &self.root;
        if let QueryNode::Limit(limit) = node {
            node = limit.input();
        }
        if let QueryNode::Sort(sort) = node {
            node = sort.input();
        }
        match node {
            QueryNode::Project(project) => Some(project),
            _ => None,
        }
    }

    /// The relation tree the output projection reads.
    pub(crate) fn relation_root(&self) -> Option<&QueryNode> {
        Some(self.output_project()?.input())
    }

    /// Whether the fragment defines CTEs: one Cte node over its whole
    /// relation tree, directly below the output projection (`topology`).
    pub(crate) fn has_ctes(&self) -> bool {
        matches!(self.relation_root(), Some(QueryNode::Cte(_)))
    }

    /// Whether the validated operator tree contains a HAVING: the query's,
    /// or that of a query level in its relation tree.
    pub(crate) fn has_having_filter(&self) -> bool {
        Self::contains_having_filter(&self.root)
    }

    fn contains_having_filter(node: &QueryNode) -> bool {
        match node {
            QueryNode::Scan(_) => false,
            QueryNode::Filter(filter) => {
                filter.is_having() || Self::contains_having_filter(filter.input())
            }
            QueryNode::Join(join) => {
                Self::contains_having_filter(join.left())
                    || Self::contains_having_filter(join.right())
            }
            QueryNode::Aggregate(aggregate) => {
                Self::contains_having_filter(aggregate.input())
            }
            QueryNode::Sort(sort) => Self::contains_having_filter(sort.input()),
            QueryNode::Limit(limit) => Self::contains_having_filter(limit.input()),
            QueryNode::Project(project) => {
                Self::contains_having_filter(project.input())
            }
            QueryNode::SetOperation(operation) => {
                operation.inputs().iter().any(Self::contains_having_filter)
            }
            QueryNode::Window(window) => Self::contains_having_filter(window.input()),
            QueryNode::Cte(cte) => {
                cte.definitions()
                    .iter()
                    .any(|definition| Self::contains_having_filter(definition.body()))
                    || Self::contains_having_filter(cte.input())
            }
            QueryNode::CteScan(_) => false,
        }
    }

    pub fn scan(&self, scan: ScanId) -> Option<&ScanNode> {
        Self::find_scan(&self.root, scan)
    }

    fn find_scan(node: &QueryNode, scan: ScanId) -> Option<&ScanNode> {
        match node {
            QueryNode::Scan(node) => (node.scan() == scan).then_some(node),
            QueryNode::Join(node) => Self::find_scan(node.left(), scan)
                .or_else(|| Self::find_scan(node.right(), scan)),
            QueryNode::Aggregate(node) => Self::find_scan(node.input(), scan),
            QueryNode::Filter(node) => node
                .scalars()
                .iter()
                .find_map(|scalar| Self::find_scan(scalar.input(), scan))
                .or_else(|| Self::find_scan(node.input(), scan)),
            QueryNode::Project(node) => Self::find_scan(node.input(), scan),
            QueryNode::Sort(node) => Self::find_scan(node.input(), scan),
            QueryNode::Limit(node) => Self::find_scan(node.input(), scan),
            QueryNode::SetOperation(node) => node
                .inputs()
                .iter()
                .find_map(|input| Self::find_scan(input, scan)),
            QueryNode::Window(node) => Self::find_scan(node.input(), scan),
            QueryNode::Cte(node) => node
                .definitions()
                .iter()
                .find_map(|definition| Self::find_scan(definition.body(), scan))
                .or_else(|| Self::find_scan(node.input(), scan)),
            QueryNode::CteScan(_) => None,
        }
    }
}
