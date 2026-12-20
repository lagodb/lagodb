//! One-time expression and output validation for decoded query plans.

mod bpchar;
mod decimal;
mod scalar;

use std::mem;

use lagodb_core::expr::{ColumnRef, ExprType, RuntimeValueLayout};
use lagodb_core::query_contract::OutputId;
use pgrx::pg_sys;

use super::{
    BpcharWidth, CteNode, ExecutionExpr, FixedDecimalType, GroupingCall,
    GroupingSets, JoinNode, NumericRepr, ProjectExpr, QueryNode, QueryPlanError,
    RelationValueRef, ScalarSemantics, SetOperationNode, WindowFunction,
};

struct NodeFacts {
    columns: Vec<ColumnRef>,
    outputs: Vec<Option<OutputFact>>,
}

impl NodeFacts {
    /// The fact of an output the node emits.
    fn output(&self, output: OutputId) -> Result<OutputFact, QueryPlanError> {
        self.outputs
            .get(output.index())
            .and_then(|fact| *fact)
            .ok_or(QueryPlanError::OutputOutOfBounds {
                index: output.index(),
            })
    }
}

#[derive(Clone, Copy)]
struct OutputFact {
    value_type: ExprType,
    execution_type: ExprType,
    nullable: bool,
    bpchar_null_only: bool,
}

impl OutputFact {
    /// HAVING normally follows PostgreSQL's declared output type. NUMERIC
    /// group keys and decimal MIN/MAX, SUM and AVG(numeric) are the
    /// exceptions: PostgreSQL erases their typmod, while DataFusion emits a
    /// fixed decimal representation.
    fn predicate_type(self) -> ExprType {
        if FixedDecimalType::for_type(self.execution_type).is_some() {
            self.execution_type
        } else {
            self.value_type
        }
    }

    fn bpchar_width(self) -> BpcharWidth {
        if self.value_type.type_oid != pg_sys::BPCHAROID {
            BpcharWidth::Unknown
        } else if self.bpchar_null_only {
            BpcharWidth::NullOnly
        } else {
            BpcharWidth::for_type(self.execution_type)
        }
    }
}

pub(in crate::plan) struct PlanExpressionValidator<'a> {
    runtime_values: &'a RuntimeValueLayout,
    output_count: usize,
    /// The column facts of each CTE a CteScan may read here.
    ctes: &'a [Box<[OutputFact]>],
    /// The outputs holding the values of the scalar subqueries a HAVING
    /// predicate validated here reads.
    scalars: &'a [OutputId],
}

impl<'a> PlanExpressionValidator<'a> {
    pub(in crate::plan) const fn new(
        runtime_values: &'a RuntimeValueLayout,
        output_count: usize,
    ) -> Self {
        Self {
            runtime_values,
            output_count,
            ctes: &[],
            scalars: &[],
        }
    }

    pub(in crate::plan) fn validate(
        &self,
        node: &QueryNode,
    ) -> Result<(), QueryPlanError> {
        self.validate_node(node).map(|_| ())
    }

    fn validate_node(&self, node: &QueryNode) -> Result<NodeFacts, QueryPlanError> {
        match node {
            QueryNode::Scan(scan) => {
                let mut seen_attnos = Vec::new();
                for column in scan.columns() {
                    if column.scan != scan.scan()
                        || !(*column).has_binary_compatible_value()
                    {
                        return Err(QueryPlanError::MismatchedScanColumn);
                    }
                    let index = usize::try_from(column.attno)
                        .ok()
                        .and_then(|attno| attno.checked_sub(1))
                        .ok_or(QueryPlanError::MissingProjectedColumn)?;
                    if seen_attnos.len() <= index {
                        seen_attnos.resize(index + 1, false);
                    }
                    if mem::replace(&mut seen_attnos[index], true) {
                        return Err(QueryPlanError::DuplicateProjectedColumn);
                    }
                }
                let facts = NodeFacts {
                    columns: scan.columns().to_vec(),
                    outputs: vec![None; self.output_count],
                };
                for filter in scan.filters() {
                    self.validate_boolean(filter, &facts, ScalarSemantics::Exact)?;
                }
                Ok(facts)
            }
            QueryNode::Aggregate(aggregate) => {
                let input = self.validate_node(aggregate.input())?;
                let mut outputs = vec![None; self.output_count];
                for group in aggregate.groups() {
                    // Re-derive both PostgreSQL value type and engine execution
                    // type from input facts so decoded plans cannot forge a
                    // group key's proven width or decimal type.
                    let (value_type, execution_type) =
                        self.key_types(group.expression(), &input)?;
                    if value_type != group.result_type()
                        || execution_type != group.execution_type()
                    {
                        return Err(QueryPlanError::TupleLayoutTypeMismatch);
                    }
                    outputs[group.output().index()] = Some(OutputFact {
                        value_type: group.result_type(),
                        execution_type: group.execution_type(),
                        nullable: true,
                        bpchar_null_only: false,
                    });
                }
                for aggregate in aggregate.aggregates() {
                    let argument_type = aggregate
                        .argument()
                        .map(|argument| {
                            self.aggregate_argument_type(argument, &input)
                        })
                        .transpose()?;
                    // The call validated the type it carries.
                    if argument_type != aggregate.argument_type() {
                        return Err(QueryPlanError::TupleLayoutTypeMismatch);
                    }
                    // A combined AVG's partial count is a COUNT's result.
                    if let Some(count) = aggregate.arguments().combined_count()
                        && self.aggregate_argument_type(count, &input)?
                            != (ExprType {
                                type_oid: pg_sys::INT8OID,
                                typmod: -1,
                                collation: pg_sys::InvalidOid,
                            })
                    {
                        return Err(QueryPlanError::TupleLayoutTypeMismatch);
                    }
                    for order in aggregate.order_by() {
                        let _ = self.expression_type(
                            order.expression(),
                            &input,
                            ScalarSemantics::Exact,
                        )?;
                    }
                    if let Some(filter) = aggregate.filter() {
                        self.validate_boolean(
                            filter,
                            &input,
                            ScalarSemantics::Exact,
                        )?;
                    }
                    outputs[aggregate.output().index()] = Some(OutputFact {
                        value_type: aggregate.result_type(),
                        execution_type: aggregate.execution_result_type(),
                        nullable: aggregate.nullable(),
                        bpchar_null_only: false,
                    });
                }
                for call in aggregate
                    .grouping_sets()
                    .into_iter()
                    .flat_map(GroupingSets::calls)
                {
                    outputs[call.output().index()] = Some(OutputFact {
                        value_type: GroupingCall::result_type(),
                        execution_type: GroupingCall::result_type(),
                        nullable: false,
                        bpchar_null_only: false,
                    });
                }
                Ok(NodeFacts {
                    columns: Vec::new(),
                    outputs,
                })
            }
            QueryNode::Join(join) => {
                let left = self.validate_node(join.left())?;
                let right = self.validate_node(join.right())?;
                for key in join.keys() {
                    let left_type = Self::relation_value_type(key.left(), &left)?;
                    let right_type = Self::relation_value_type(key.right(), &right)?;
                    if left_type != right_type
                        || key.validate_semantics()? != left_type
                    {
                        return Err(QueryPlanError::MismatchedJoinKey);
                    }
                }
                let mut joined_columns = left.columns.clone();
                joined_columns.extend_from_slice(&right.columns);
                // Topology validation proves the inputs' outputs disjoint. An
                // output of a NULL-extended input is nullable above the join.
                let join_type = join.join_type();
                let extend = |fact: &Option<OutputFact>, null_extended: bool| {
                    fact.map(|fact| OutputFact {
                        nullable: fact.nullable || null_extended,
                        ..fact
                    })
                };
                let joined = NodeFacts {
                    columns: joined_columns,
                    outputs: left
                        .outputs
                        .iter()
                        .zip(&right.outputs)
                        .map(|(left, right)| {
                            extend(left, join_type.null_extends_left())
                                .or(extend(right, join_type.null_extends_right()))
                        })
                        .collect(),
                };
                if let Some(filter) = join.on_filter() {
                    self.validate_boolean(filter, &joined, ScalarSemantics::Exact)?;
                }
                if let Some(filter) = join.mark_filter() {
                    let _ = Self::column_type(filter.null_test(), &left)?;
                }
                if join_type.emits_right() {
                    return Ok(joined);
                }
                let mut emitted = left;
                if let Some(output) = join.mark_output() {
                    emitted.outputs[output.index()] = Some(OutputFact {
                        value_type: JoinNode::mark_type(),
                        execution_type: JoinNode::mark_type(),
                        nullable: false,
                        bpchar_null_only: false,
                    });
                }
                Ok(emitted)
            }
            QueryNode::Window(window) => {
                let mut facts = self.validate_node(window.input())?;
                for call in window.calls() {
                    // DataFusion partitions by the key's engine type, as it
                    // groups (`GroupExpr::try_new`).
                    for key in call.partition_by() {
                        let (_, execution_type) = self.key_types(key, &facts)?;
                        if !ScalarSemantics::Exact
                            .supports_hash_group_key(execution_type)
                        {
                            return Err(QueryPlanError::UnsupportedGroupKey);
                        }
                    }
                    // A key orders in its engine type (`WindowOrderExpr`).
                    for order in call.order_by() {
                        let (value_type, execution_type) =
                            self.key_types(order.expression(), &facts)?;
                        if value_type != order.value_type()
                            || execution_type != order.execution_type()
                        {
                            return Err(QueryPlanError::TupleLayoutTypeMismatch);
                        }
                    }
                    if let WindowFunction::Aggregate(aggregate) = call.function() {
                        let argument_type = aggregate
                            .argument()
                            .map(|argument| {
                                self.aggregate_argument_type(argument, &facts)
                            })
                            .transpose()?;
                        if argument_type != aggregate.argument_type() {
                            return Err(QueryPlanError::TupleLayoutTypeMismatch);
                        }
                    }
                }
                // The calls read the input row only; the node emits it with
                // their outputs beside.
                for call in window.calls() {
                    facts.outputs[call.output().index()] = Some(OutputFact {
                        value_type: call.result_type(),
                        execution_type: call.execution_type(),
                        nullable: call.nullable(),
                        bpchar_null_only: false,
                    });
                }
                Ok(facts)
            }
            QueryNode::Filter(filter) => {
                let mut input = self.validate_node(filter.input())?;
                // The predicate reads each scalar subquery's value as an
                // output beside the input's; the filter emits only those.
                let mut scalars = Vec::with_capacity(filter.scalars().len());
                for scalar in filter.scalars() {
                    let fact = self
                        .validate_node(scalar.input())?
                        .output(scalar.output())?;
                    let index = scalar.output().index();
                    let slot = input
                        .outputs
                        .get_mut(index)
                        .ok_or(QueryPlanError::OutputOutOfBounds { index })?;
                    if slot.replace(fact).is_some() {
                        return Err(QueryPlanError::DuplicateOutput { index });
                    }
                    scalars.push(scalar.output());
                }
                self.with_scalars(&scalars).validate_boolean(
                    filter.predicate(),
                    &input,
                    ScalarSemantics::Exact,
                )?;
                for output in scalars {
                    input.outputs[output.index()] = None;
                }
                Ok(input)
            }
            QueryNode::Project(project) => {
                let input = self.validate_node(project.input())?;
                let mut outputs = vec![None; self.output_count];
                for expression in project.expressions() {
                    let fact = self.project_fact(expression, &input)?;
                    outputs[expression.output().index()] = Some(fact);
                }
                Ok(NodeFacts {
                    columns: Vec::new(),
                    outputs,
                })
            }
            QueryNode::SetOperation(operation) => {
                self.validate_set_operation(operation)
            }
            QueryNode::Cte(cte) => self.validate_cte(cte),
            // Each reference reads the CTE's columns as its own outputs.
            QueryNode::CteScan(scan) => {
                let columns = self
                    .ctes
                    .get(scan.cte().index())
                    .ok_or(QueryPlanError::UnsupportedTopology)?;
                let mut outputs = vec![None; self.output_count];
                for (output, column) in scan.outputs().iter().zip(columns.iter()) {
                    outputs[output.index()] = Some(*column);
                }
                Ok(NodeFacts {
                    columns: Vec::new(),
                    outputs,
                })
            }
            QueryNode::Sort(sort) => {
                let input = self.validate_node(sort.input())?;
                for key in sort.keys() {
                    let fact = input.output(key.output())?;
                    if fact.value_type != key.result_type()
                        || fact.execution_type != key.execution_type()
                    {
                        return Err(QueryPlanError::UnsupportedSortKey);
                    }
                }
                Ok(input)
            }
            QueryNode::Limit(limit) => {
                let input = self.validate_node(limit.input())?;
                for value in [limit.offset(), limit.count()].into_iter().flatten() {
                    let spec = self
                        .runtime_values
                        .values()
                        .get(value.index())
                        .ok_or(QueryPlanError::RuntimeValueOutOfBounds)?;
                    if spec.value_type.type_oid != pg_sys::INT8OID
                        || spec.value_type.typmod != -1
                        || spec.value_type.collation != pg_sys::InvalidOid
                    {
                        return Err(QueryPlanError::UnsupportedRuntimeValueType);
                    }
                }
                Ok(input)
            }
        }
    }

    /// Validate each definition reading only the CTEs before it, then the
    /// input reading all of them.
    fn validate_cte(&self, cte: &CteNode) -> Result<NodeFacts, QueryPlanError> {
        let mut ctes = Vec::with_capacity(cte.definitions().len());
        for definition in cte.definitions() {
            let facts = self.reading(&ctes).validate_node(definition.body())?;
            let columns = definition
                .outputs()
                .iter()
                .map(|output| {
                    facts.outputs.get(output.index()).copied().flatten().ok_or(
                        QueryPlanError::OutputOutOfBounds {
                            index: output.index(),
                        },
                    )
                })
                .collect::<Result<Box<[_]>, _>>()?;
            ctes.push(columns);
        }
        self.reading(&ctes).validate_node(cte.input())
    }

    fn reading<'b>(
        &self,
        ctes: &'b [Box<[OutputFact]>],
    ) -> PlanExpressionValidator<'b>
    where
        'a: 'b,
    {
        PlanExpressionValidator {
            runtime_values: self.runtime_values,
            output_count: self.output_count,
            ctes,
            scalars: self.scalars,
        }
    }

    /// This validator for a HAVING predicate reading `scalars`.
    fn with_scalars<'b>(&self, scalars: &'b [OutputId]) -> PlanExpressionValidator<'b>
    where
        'a: 'b,
    {
        PlanExpressionValidator {
            runtime_values: self.runtime_values,
            output_count: self.output_count,
            ctes: self.ctes,
            scalars,
        }
    }

    /// Every input's column has the same value and engine types; a distinct
    /// operation compares rows by hashing each column's engine values, as a
    /// grouping key does ([`GroupExpr::try_new`](super::GroupExpr::try_new)).
    fn validate_set_operation(
        &self,
        operation: &SetOperationNode,
    ) -> Result<NodeFacts, QueryPlanError> {
        let mut columns: Vec<Option<OutputFact>> =
            vec![None; operation.outputs().len()];
        for input in operation.inputs() {
            let facts = self.validate_node(input)?;
            let input_columns = SetOperationNode::input_columns(input)
                .ok_or(QueryPlanError::UnsupportedTopology)?;
            for (column, output) in columns.iter_mut().zip(input_columns) {
                let fact = facts.output(output)?;
                *column = Some(match *column {
                    None => fact,
                    Some(first) if first.value_type == fact.value_type => {
                        if first.value_type.type_oid == pg_sys::BPCHAROID {
                            let width =
                                first.bpchar_width().merge(fact.bpchar_width());
                            OutputFact {
                                value_type: first.value_type,
                                execution_type: width
                                    .execution_type(first.value_type),
                                nullable: first.nullable || fact.nullable,
                                bpchar_null_only: width.is_null_only(),
                            }
                        } else if first.execution_type == fact.execution_type {
                            OutputFact {
                                nullable: first.nullable || fact.nullable,
                                ..first
                            }
                        } else {
                            return Err(QueryPlanError::TupleLayoutTypeMismatch);
                        }
                    }
                    Some(_) => return Err(QueryPlanError::TupleLayoutTypeMismatch),
                });
            }
        }
        let mut outputs = vec![None; self.output_count];
        for (output, column) in operation.outputs().iter().zip(columns) {
            let column = column.ok_or(QueryPlanError::UnsupportedTopology)?;
            // JSONB inputs need not share one Arrow type, as CASE branches
            // need not.
            if column.value_type.type_oid == pg_sys::JSONBOID {
                return Err(QueryPlanError::TupleLayoutTypeMismatch);
            }
            if operation.kind().is_distinct()
                && !ScalarSemantics::Exact
                    .supports_hash_group_key(column.execution_type)
            {
                return Err(QueryPlanError::UnsupportedGroupKey);
            }
            outputs[output.index()] = Some(column);
        }
        Ok(NodeFacts {
            columns: Vec::new(),
            outputs,
        })
    }

    /// The output one projected expression defines. A projection forwards
    /// an input output in the types its producer declares, as a group key
    /// reads it; any other expression executes in its own engine type. A
    /// derived relation's outer predicates read the result.
    fn project_fact(
        &self,
        expression: &ProjectExpr,
        input: &NodeFacts,
    ) -> Result<OutputFact, QueryPlanError> {
        let (value_type, execution_type, nullable, bpchar_null_only) =
            match expression.expression() {
                // A projection may forward any output, a DISTINCT key too.
                ExecutionExpr::Output(output) => {
                    let fact = input.output(*output)?;
                    (
                        fact.value_type,
                        fact.execution_type,
                        fact.nullable,
                        fact.bpchar_null_only,
                    )
                }
                ExecutionExpr::DecimalOutput { output, .. } => {
                    // Checks the decimal type against the output's.
                    let _ = self.expression_type(
                        expression.expression(),
                        input,
                        ScalarSemantics::Exact,
                    )?;
                    let fact = input.output(*output)?;
                    (
                        fact.value_type,
                        fact.execution_type,
                        fact.nullable,
                        fact.bpchar_null_only,
                    )
                }
                value => {
                    let value_type =
                        self.expression_type(value, input, ScalarSemantics::Exact)?;
                    // A NUMERIC runtime value binds as an approximate Float64
                    // (`ExecutionScalarRepr::for_runtime_value`), so no output
                    // carries it, or a CASE/COALESCE over runtime values alone,
                    // as the NUMERIC its column declares. A constant has its
                    // exact fixed decimal (`ExecutionExpr::DecimalValue`).
                    if value_type.type_oid == pg_sys::NUMERICOID
                        && (matches!(value, ExecutionExpr::Value(_))
                            || self.numeric_repr(value, input)
                                == Some(NumericRepr::Float64Value))
                    {
                        return Err(QueryPlanError::UnsupportedRuntimeValueType);
                    }
                    let execution_type =
                        self.expression_execution_type(value, value_type, input)?;
                    let bpchar_null_only = value_type.type_oid == pg_sys::BPCHAROID
                        && self.bpchar_width(value, input).is_null_only();
                    (value_type, execution_type, true, bpchar_null_only)
                }
            };
        if value_type != expression.result_type() {
            return Err(QueryPlanError::TupleLayoutTypeMismatch);
        }
        // A slot may declare a non-null value nullable.
        if nullable && !expression.nullable() {
            return Err(QueryPlanError::TupleLayoutNullabilityMismatch);
        }
        Ok(OutputFact {
            value_type,
            execution_type,
            nullable,
            bpchar_null_only,
        })
    }

    fn column_type(
        column: ColumnRef,
        facts: &NodeFacts,
    ) -> Result<ExprType, QueryPlanError> {
        facts
            .columns
            .iter()
            .find(|candidate| {
                candidate.same_storage_column(column)
                    && column.has_binary_compatible_value()
            })
            .map(|_| {
                if column.value_type.type_oid == pg_sys::BPCHAROID {
                    BpcharWidth::for_type(column.declared_type)
                        .execution_type(column.value_type)
                } else {
                    column.value_type
                }
            })
            .ok_or(QueryPlanError::MismatchedJoinKey)
    }

    fn relation_value_type(
        value: RelationValueRef,
        facts: &NodeFacts,
    ) -> Result<ExprType, QueryPlanError> {
        match value {
            RelationValueRef::Column(column) => Self::column_type(column, facts),
            RelationValueRef::Output {
                output,
                value_type,
                execution_type,
            } => facts
                .outputs
                .get(output.index())
                .and_then(|fact| *fact)
                .filter(|fact| {
                    RelationValueRef::for_output(
                        output,
                        fact.value_type,
                        fact.execution_type,
                        value_type,
                    ) == Some(value)
                })
                .map(|_| execution_type)
                .ok_or(QueryPlanError::MismatchedJoinKey),
        }
    }

    fn expression_execution_type(
        &self,
        expression: &ExecutionExpr,
        value_type: ExprType,
        facts: &NodeFacts,
    ) -> Result<ExprType, QueryPlanError> {
        if let ExecutionExpr::Output(output)
        | ExecutionExpr::DecimalOutput { output, .. } = expression
        {
            return Ok(facts.output(*output)?.execution_type);
        }
        Ok(expression
            .execution_type_with(
                &|output| {
                    facts
                        .outputs
                        .get(output.index())
                        .and_then(|fact| *fact)
                        .map(|fact| fact.execution_type)
                },
                &|output| {
                    facts
                        .outputs
                        .get(output.index())
                        .and_then(|fact| *fact)
                        .map(OutputFact::bpchar_width)
                },
                &|value| {
                    self.runtime_values
                        .values()
                        .get(value.index())
                        .map(|spec| spec.value_type)
                },
            )
            .unwrap_or(value_type))
    }

    /// Aggregate semantics are selected by the proven execution type of a
    /// NUMERIC or BPCHAR argument, such as the product of two bounded columns
    /// or a `CASE`/`Output` preserving a `character(n)` width.
    fn aggregate_argument_type(
        &self,
        argument: &ExecutionExpr,
        input: &NodeFacts,
    ) -> Result<ExprType, QueryPlanError> {
        let value_type =
            self.expression_type(argument, input, ScalarSemantics::Exact)?;
        match value_type.type_oid {
            pg_sys::NUMERICOID => Ok(argument
                .decimal_type()
                .map_or(value_type, FixedDecimalType::value_type)),
            pg_sys::BPCHAROID => Ok(self
                .bpchar_width(argument, input)
                .execution_type(value_type)),
            _ => Ok(value_type),
        }
    }

    /// A key's PostgreSQL type and the engine type it executes in: an input
    /// output's as its producer declares them, or the expression's own. A
    /// predicate instead types an output as it compares
    /// ([`OutputFact::predicate_type`]).
    fn key_types(
        &self,
        expression: &ExecutionExpr,
        facts: &NodeFacts,
    ) -> Result<(ExprType, ExprType), QueryPlanError> {
        let value_type =
            self.expression_type(expression, facts, ScalarSemantics::Exact)?;
        match expression {
            ExecutionExpr::Output(output)
            | ExecutionExpr::DecimalOutput { output, .. } => {
                let fact = facts.output(*output)?;
                Ok((fact.value_type, fact.execution_type))
            }
            value => Ok((
                value_type,
                self.expression_execution_type(value, value_type, facts)?,
            )),
        }
    }
}
