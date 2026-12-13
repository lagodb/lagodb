//! `copyObject`-safe query plan data and validation boundary.

mod expression;
mod expression_leaf;
mod wire;
mod wire_aggregate;
mod wire_cte;
mod wire_derived;
mod wire_grouping;
mod wire_window;

use lagodb_core::expr::{
    ExprType, ExpressionCodecError, ExpressionPlanDataDecode,
    ExpressionPlanDataEncode, RuntimeValueLayout, RuntimeValueSpec,
};
use lagodb_core::plan_data::{PlanDataError, PlanDataReader, PlanDataWriter};
use lagodb_core::query_contract::{OutputId, ScanId};
use pgrx::pg_sys;

use super::ir::PlanExpressionValidator;
use super::ir::{
    AggCall, AggregateArguments, AggregateNode, ExecutionExpr, ProjectExpr,
    ProjectNode, QueryFragment, QueryNode, QueryPlanError, ScanNode,
};
use super::layout::QueryTupleLayout;

#[derive(Debug, thiserror::Error)]
pub enum QueryPlanDataError {
    #[error("query plan-data primitive failed")]
    PlanData(#[from] PlanDataError),
    #[error("query expression codec failed")]
    Expression(#[from] ExpressionCodecError),
    #[error("invalid query plan")]
    InvalidPlan(#[from] QueryPlanError),
    #[error("query plan contains unknown node kind {found}")]
    UnknownNodeKind { found: i32 },
    #[error("query plan contains unknown join type {found}")]
    UnknownJoinType { found: i32 },
    #[error("query plan contains unknown set operation kind {found}")]
    UnknownSetOperationKind { found: i32 },
    #[error("query plan contains unknown window function {found}")]
    UnknownWindowFunction { found: i32 },
    #[error("query plan contains unknown window frame {found}")]
    UnknownWindowFrame { found: i32 },
    #[error("query plan contains unknown expression kind {found}")]
    UnknownExpressionKind { found: i32 },
    #[error("query plan contains unknown PostgreSQL expression volatility {found}")]
    UnknownExpressionVolatility { found: i32 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryPlanData {
    fragment: QueryFragment,
    tuple_layout: QueryTupleLayout,
    runtime_values: RuntimeValueLayout,
}

impl QueryPlanData {
    pub fn new(
        fragment: QueryFragment,
        tuple_layout: QueryTupleLayout,
        runtime_values: RuntimeValueLayout,
        scan_count: usize,
    ) -> Result<Self, QueryPlanError> {
        let plan = Self {
            fragment,
            tuple_layout,
            runtime_values,
        };
        plan.validate(scan_count)?;
        Ok(plan)
    }

    pub fn scalar_count(
        scan: ScanId,
        function_oid: pg_sys::Oid,
        result_type: pg_sys::Oid,
    ) -> Result<Self, QueryPlanError> {
        let result = ExprType {
            type_oid: result_type,
            typmod: -1,
            collation: pg_sys::InvalidOid,
        };
        let output = OutputId::from_index(0);
        let aggregate = AggCall::try_new(
            function_oid,
            AggregateArguments::None,
            None,
            false,
            None,
            result,
            output,
        )?;
        // Only join decisions read scan estimates, and this shape has no join.
        let scan = QueryNode::Scan(ScanNode::new(scan, Box::new([]), None, 0.0, 0)?);
        let aggregate = QueryNode::Aggregate(AggregateNode::new(
            scan,
            Box::new([]),
            Box::new([aggregate]),
            1.0,
            // The one int8 COUNT value.
            8,
        )?);
        let fragment = QueryFragment::new(QueryNode::Project(ProjectNode::new(
            aggregate,
            Box::new([ProjectExpr::new(
                ExecutionExpr::Output(output),
                result,
                output,
                false,
            )]),
            8,
        )));
        Self::new(
            fragment,
            QueryTupleLayout::scalar_count(output, result_type),
            RuntimeValueLayout::new(Box::new([])),
            1,
        )
    }

    #[inline]
    pub const fn fragment(&self) -> &QueryFragment {
        &self.fragment
    }

    #[inline]
    pub const fn tuple_layout(&self) -> &QueryTupleLayout {
        &self.tuple_layout
    }

    #[inline]
    pub const fn runtime_values(&self) -> &RuntimeValueLayout {
        &self.runtime_values
    }

    /// Append late-planned runtime values after exact-expression planning has
    /// fixed every existing identity. Provider pruning and upper operators
    /// both use this single dense layout contract.
    pub fn try_append_runtime_values(
        &mut self,
        additional: &[RuntimeValueSpec],
    ) -> Option<usize> {
        let start = self.runtime_values.len();
        let total = start.checked_add(additional.len())?;
        let mut values = Vec::with_capacity(total);
        values.extend_from_slice(self.runtime_values.values());
        values.extend_from_slice(additional);
        self.runtime_values = RuntimeValueLayout::new(values.into_boxed_slice());
        Some(start)
    }

    pub fn into_parts(self) -> (QueryFragment, QueryTupleLayout, RuntimeValueLayout) {
        (self.fragment, self.tuple_layout, self.runtime_values)
    }

    pub(crate) fn validate(&self, scan_count: usize) -> Result<(), QueryPlanError> {
        let output_count = Self::semantic_output_count(self.fragment.root());
        self.fragment.validate(scan_count, output_count)?;
        PlanExpressionValidator::new(&self.runtime_values, output_count)
            .validate(self.fragment.root())?;
        let project = self
            .fragment
            .output_project()
            .expect("query topology validation requires an output Project");
        if project.expressions().len() != self.tuple_layout.len() {
            return Err(QueryPlanError::TupleLayoutOutputMismatch);
        }
        // Each slot reads the output Project's expression at its position.
        for (expression, slot) in
            project.expressions().iter().zip(self.tuple_layout.slots())
        {
            if expression.output() != slot.output() {
                return Err(QueryPlanError::TupleLayoutOutputMismatch);
            }
            let result_type = expression.result_type();
            if slot.type_oid() != result_type.type_oid
                || slot.typmod() != result_type.typmod
                || slot.collation() != result_type.collation
            {
                return Err(QueryPlanError::TupleLayoutTypeMismatch);
            }
            if slot.nullable() != expression.nullable() {
                return Err(QueryPlanError::TupleLayoutNullabilityMismatch);
            }
        }
        Ok(())
    }

    /// The engine type of each tuple slot's value: the representation in
    /// which a sort over the plan orders it, where PostgreSQL's declared
    /// type may lack one (SUM and AVG(numeric) erase their typmod).
    pub fn slot_execution_types(&self) -> Result<Box<[ExprType]>, QueryPlanError> {
        let root = self.fragment.root();
        PlanExpressionValidator::new(
            &self.runtime_values,
            Self::semantic_output_count(root),
        )
        .execution_types(
            root,
            self.tuple_layout.slots().iter().map(|slot| slot.output()),
        )
    }

    /// One more than the largest output identity any node defines. Outputs
    /// are scoped, so an aggregate may reuse the identities of an aggregate
    /// inside its input.
    fn semantic_output_count(node: &QueryNode) -> usize {
        match node {
            QueryNode::Scan(_) => 0,
            QueryNode::Join(join) => Self::semantic_output_count(join.left())
                .max(Self::semantic_output_count(join.right()))
                .max(join.mark_output().map_or(0, |output| output.index() + 1)),
            QueryNode::Aggregate(aggregate) => aggregate
                .outputs()
                .map(|output| output.index() + 1)
                .fold(Self::semantic_output_count(aggregate.input()), usize::max),
            QueryNode::Filter(filter) => filter
                .scalars()
                .iter()
                .map(|scalar| Self::semantic_output_count(scalar.input()))
                .fold(Self::semantic_output_count(filter.input()), usize::max),
            QueryNode::Sort(sort) => Self::semantic_output_count(sort.input()),
            QueryNode::Limit(limit) => Self::semantic_output_count(limit.input()),
            QueryNode::Project(project) => project
                .expressions()
                .iter()
                .map(|expression| expression.output().index() + 1)
                .fold(Self::semantic_output_count(project.input()), usize::max),
            QueryNode::SetOperation(operation) => operation
                .outputs()
                .iter()
                .map(|output| output.index() + 1)
                .chain(operation.inputs().iter().map(Self::semantic_output_count))
                .max()
                .unwrap_or(0),
            QueryNode::Window(window) => window
                .calls()
                .iter()
                .map(|call| call.output().index() + 1)
                .fold(Self::semantic_output_count(window.input()), usize::max),
            QueryNode::Cte(cte) => cte
                .definitions()
                .iter()
                .map(|definition| Self::semantic_output_count(definition.body()))
                .fold(Self::semantic_output_count(cte.input()), usize::max),
            QueryNode::CteScan(scan) => scan
                .outputs()
                .iter()
                .map(|output| output.index() + 1)
                .max()
                .unwrap_or(0),
        }
    }

    pub fn encode(
        &self,
        scan_count: usize,
    ) -> Result<*mut pg_sys::List, QueryPlanDataError> {
        self.validate(scan_count)?;
        PlanDataWriter::encode_list(|writer| {
            writer
                .append_nested(|layout| self.runtime_values.encode_plan_data(layout))
                .append_nested(|fragment| {
                    Self::encode_node(self.fragment.root(), fragment)
                })
                .append_nested(|layout| {
                    Self::encode_layout(&self.tuple_layout, layout)
                });
            Ok(())
        })
    }

    /// # Safety
    ///
    /// `list` must be a live PostgreSQL plan-data list for the duration of this
    /// call. Its nested lists must belong to the same live planner allocation.
    pub unsafe fn decode(
        list: *mut pg_sys::List,
        scan_count: usize,
    ) -> Result<Self, QueryPlanDataError> {
        unsafe {
            PlanDataReader::decode_checked_list(list, 0, |reader| {
                let runtime_values = reader.read_nested(|record| {
                    RuntimeValueLayout::decode_plan_data(record, ())
                })?;
                let root = reader.read_nested(|record| {
                    Self::decode_node(record, runtime_values.len())
                })?;
                let tuple_layout = reader.read_nested(Self::decode_layout)?;
                Ok(Self::new(
                    QueryFragment::new(root),
                    tuple_layout,
                    runtime_values,
                    scan_count,
                )?)
            })
        }
    }
}
