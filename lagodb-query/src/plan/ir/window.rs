//! Window functions over a relation.

use lagodb_core::expr::ExprType;
use lagodb_core::query_contract::OutputId;
use pgrx::pg_sys;

use super::ordering::{OrderingSemantics, SortDirection};
use super::{
    AggCall, AggregateKind, ExecutionExpr, QueryFragment, QueryNode, QueryPlanError,
    RowEstimate,
};

/// A window function: a ranking function, or an aggregate over the frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WindowFunction {
    RowNumber,
    Rank,
    DenseRank,
    /// An aggregate without DISTINCT, ORDER BY or FILTER, whose output is
    /// the window call's.
    Aggregate(AggCall),
}

impl WindowFunction {
    /// Whether the function's value depends on its frame.
    #[inline]
    pub const fn uses_frame(&self) -> bool {
        matches!(self, Self::Aggregate(_))
    }
}

/// The ranking functions' result: PostgreSQL's non-NULL int8.
const RANKING_TYPE: ExprType = ExprType {
    type_oid: pg_sys::INT8OID,
    typmod: -1,
    collation: pg_sys::InvalidOid,
};

/// One key of a window's ORDER BY.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowOrderExpr {
    expression: ExecutionExpr,
    value_type: ExprType,
    execution_type: ExprType,
    direction: SortDirection,
    nulls_first: bool,
}

impl WindowOrderExpr {
    /// A key of PostgreSQL type `value_type` executing as `execution_type`,
    /// whose order and peers the engine's order matches as for an ordered
    /// aggregate's keys. Plan validation proves both types against the
    /// input's facts, as for a grouping key ([`GroupExpr`](super::GroupExpr)).
    pub fn try_new(
        expression: ExecutionExpr,
        value_type: ExprType,
        execution_type: ExprType,
        direction: SortDirection,
        nulls_first: bool,
    ) -> Result<Self, QueryPlanError> {
        if !OrderingSemantics::supports_aggregate_order(value_type, execution_type) {
            return Err(QueryPlanError::UnsupportedSortKey);
        }
        Ok(Self {
            expression,
            value_type,
            execution_type,
            direction,
            nulls_first,
        })
    }

    #[inline]
    pub const fn expression(&self) -> &ExecutionExpr {
        &self.expression
    }

    #[inline]
    pub const fn value_type(&self) -> ExprType {
        self.value_type
    }

    #[inline]
    pub const fn execution_type(&self) -> ExprType {
        self.execution_type
    }

    #[inline]
    pub const fn direction(&self) -> SortDirection {
        self.direction
    }

    #[inline]
    pub const fn nulls_first(&self) -> bool {
        self.nulls_first
    }
}

/// The frame of a window aggregate. Every admitted frame starts at the
/// partition's first row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WindowFrame {
    /// Up to the current row's last peer (`RANGE ... CURRENT ROW`), the
    /// whole partition without ORDER BY.
    ThroughPeers,
    /// Up to the current row (`ROWS ... CURRENT ROW`).
    ThroughRow,
    /// The whole partition.
    Partition,
}

impl WindowFrame {
    const fn wire_id(self) -> i32 {
        match self {
            Self::ThroughPeers => 1,
            Self::ThroughRow => 2,
            Self::Partition => 3,
        }
    }

    const fn from_wire_id(id: i32) -> Option<Self> {
        match id {
            1 => Some(Self::ThroughPeers),
            2 => Some(Self::ThroughRow),
            3 => Some(Self::Partition),
            _ => None,
        }
    }
}

/// PostgreSQL's estimate of the rows a ranking window reads, as far as a limit
/// on the rank depends on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowInputEstimate {
    partitions: RowEstimate,
    peers: RowEstimate,
    width: i32,
}

impl WindowInputEstimate {
    /// Rows of `width` bytes in `partitions` partitions, of which `peers` on
    /// average rank equal: one for ROW_NUMBER, and for RANK those sharing the
    /// value of the window's ORDER BY.
    pub fn try_new(
        partitions: f64,
        peers: f64,
        width: i32,
    ) -> Result<Self, QueryPlanError> {
        Ok(Self {
            partitions: RowEstimate::try_new(partitions)?,
            peers: RowEstimate::try_new(peers)?,
            width,
        })
    }

    #[inline]
    pub const fn partitions(&self) -> f64 {
        self.partitions.get()
    }

    #[inline]
    pub const fn peers(&self) -> f64 {
        self.peers.get()
    }

    /// The width with every key the window reads, which the node's output may
    /// not have.
    #[inline]
    pub const fn width(&self) -> i32 {
        self.width
    }
}

/// One window function call with its window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowCall {
    function: WindowFunction,
    partition_by: Box<[ExecutionExpr]>,
    order_by: Box<[WindowOrderExpr]>,
    frame: WindowFrame,
    output: OutputId,
    /// Known for a ROW_NUMBER or RANK whose query limits a rank.
    input_estimate: Option<WindowInputEstimate>,
}

impl WindowCall {
    pub fn try_new(
        function: WindowFunction,
        partition_by: Box<[ExecutionExpr]>,
        order_by: Box<[WindowOrderExpr]>,
        frame: WindowFrame,
        output: OutputId,
    ) -> Result<Self, QueryPlanError> {
        if let WindowFunction::Aggregate(call) = &function {
            // A REAL sum's result is adapted after native aggregation, and a
            // modified aggregate is no window aggregate in PostgreSQL either.
            if call.output() != output
                || call.is_distinct()
                || !call.order_by().is_empty()
                || call.filter().is_some()
                || !matches!(
                    call.kind(),
                    AggregateKind::Count
                        | AggregateKind::Min
                        | AggregateKind::Max
                        | AggregateKind::Sum
                        | AggregateKind::Average
                        | AggregateKind::NumericSum
                        | AggregateKind::NumericAverage
                )
                || (call.kind() == AggregateKind::Sum
                    && call.result_type().type_oid == pg_sys::FLOAT4OID)
            {
                return Err(QueryPlanError::UnsupportedAggregate);
            }
        }
        Ok(Self {
            function,
            partition_by,
            order_by,
            frame,
            output,
            input_estimate: None,
        })
    }

    pub const fn set_input_estimate(&mut self, estimate: WindowInputEstimate) {
        self.input_estimate = Some(estimate);
    }

    #[inline]
    pub const fn input_estimate(&self) -> Option<WindowInputEstimate> {
        self.input_estimate
    }

    #[inline]
    pub const fn function(&self) -> &WindowFunction {
        &self.function
    }

    #[inline]
    pub fn partition_by(&self) -> &[ExecutionExpr] {
        &self.partition_by
    }

    #[inline]
    pub fn order_by(&self) -> &[WindowOrderExpr] {
        &self.order_by
    }

    /// Every expression the call evaluates: the aggregate's argument and the
    /// window's keys.
    pub fn expressions(&self) -> impl Iterator<Item = &ExecutionExpr> {
        let argument = match &self.function {
            WindowFunction::Aggregate(call) => call.argument(),
            _ => None,
        };
        argument
            .into_iter()
            .chain(self.partition_by.iter())
            .chain(self.order_by.iter().map(WindowOrderExpr::expression))
    }

    #[inline]
    pub const fn frame(&self) -> WindowFrame {
        self.frame
    }

    #[inline]
    pub const fn output(&self) -> OutputId {
        self.output
    }

    /// PostgreSQL's type of the call.
    pub fn result_type(&self) -> ExprType {
        match &self.function {
            WindowFunction::Aggregate(call) => call.result_type(),
            _ => RANKING_TYPE,
        }
    }

    /// The engine type of the call.
    pub fn execution_type(&self) -> ExprType {
        match &self.function {
            WindowFunction::Aggregate(call) => call.execution_result_type(),
            _ => RANKING_TYPE,
        }
    }

    pub fn nullable(&self) -> bool {
        match &self.function {
            WindowFunction::Aggregate(call) => call.nullable(),
            _ => false,
        }
    }

    pub(crate) const fn frame_wire_id(&self) -> i32 {
        self.frame.wire_id()
    }

    pub(crate) const fn frame_from_wire_id(id: i32) -> Option<WindowFrame> {
        WindowFrame::from_wire_id(id)
    }
}

/// Window functions over every row of the input, which the node passes
/// through with one more output per call. Unlike an aggregate, the node
/// hides nothing its input emits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowNode {
    input: Box<QueryNode>,
    calls: Box<[WindowCall]>,
    estimated_rows: RowEstimate,
    estimated_width: i32,
}

impl WindowNode {
    pub fn try_new(
        input: QueryNode,
        calls: Box<[WindowCall]>,
        estimated_rows: f64,
        estimated_width: i32,
    ) -> Result<Self, QueryPlanError> {
        if calls.is_empty() {
            return Err(QueryPlanError::UnsupportedTopology);
        }
        Ok(Self {
            input: Box::new(input),
            calls,
            estimated_rows: RowEstimate::try_new(estimated_rows)?,
            estimated_width,
        })
    }

    #[inline]
    pub fn input(&self) -> &QueryNode {
        &self.input
    }

    #[inline]
    pub fn calls(&self) -> &[WindowCall] {
        &self.calls
    }

    #[inline]
    pub const fn estimated_rows(&self) -> f64 {
        self.estimated_rows.get()
    }

    #[inline]
    pub const fn estimated_width(&self) -> i32 {
        self.estimated_width
    }
}

impl QueryFragment {
    /// Every window node of the fragment.
    pub(crate) fn windows(&self) -> Vec<&WindowNode> {
        let mut windows = Vec::new();
        Self::collect_windows(self.root(), &mut windows);
        windows
    }

    fn collect_windows<'a>(node: &'a QueryNode, windows: &mut Vec<&'a WindowNode>) {
        if let QueryNode::Window(window) = node {
            windows.push(window);
        }
        node.for_each_input(&mut |input| Self::collect_windows(input, windows));
    }
}
