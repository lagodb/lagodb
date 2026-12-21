//! User-facing formatting for expressions in the logical EXPLAIN tree.

use std::ffi::CStr;
use std::fmt::{self, Write};

use lagodb_core::expr::{
    ColumnRef, ExprType, PgBpcharSemantics, PgComparisonSignature, RuntimeValueId,
};
use lagodb_core::query_contract::ScalarId;
use lagodb_query::plan::{
    AggCall, AggregateArguments, AggregateKind, ComparisonKind, CteDefinition,
    DecimalBound, DecimalRounding, ExecutionExpr, FixedDecimalType, OutputId,
    PostgresExprVolatility, QueryNode, ScalarFunctionNotation, SortDirection,
    WindowCall, WindowFrame, WindowFunction,
};
use pgrx::pg_sys;

use super::plan::ScanExplainMetadata;

pub(super) struct ExpressionFormatter<'a> {
    scans: &'a [ScanExplainMetadata],
    /// The fragment's CTE definitions, which a CTE scan's outputs read.
    ctes: &'a [CteDefinition],
    verbose: bool,
}

impl<'a> ExpressionFormatter<'a> {
    /// The IR names no scalar subquery; EXPLAIN numbers them by ScalarId.
    pub(super) fn scalar_name(id: ScalarId) -> String {
        format!("scalar{}", id.index() + 1)
    }

    pub(super) const fn new(
        scans: &'a [ScanExplainMetadata],
        ctes: &'a [CteDefinition],
        verbose: bool,
    ) -> Self {
        Self {
            scans,
            ctes,
            verbose,
        }
    }

    pub(super) fn column(&self, column: ColumnRef) -> ColumnExplain<'_> {
        ColumnExplain {
            column,
            metadata: &self.scans[column.scan.index()],
            qualify: self.scans.len() != 1,
        }
    }

    /// `expression` as its node evaluates it, reading the outputs `input`
    /// produces: the node's input, or a join itself for its join filter.
    pub(super) fn expression_from<'expression>(
        &self,
        expression: &'expression ExecutionExpr,
        output_source: &'expression QueryNode,
    ) -> ExpressionExplain<'_, 'a, 'expression> {
        ExpressionExplain {
            formatter: self,
            expression,
            output_source,
        }
    }

    pub(super) fn output<'node>(
        &self,
        node: &'node QueryNode,
        output: OutputId,
    ) -> OutputExplain<'_, 'a, 'node> {
        OutputExplain {
            formatter: self,
            node,
            output,
        }
    }

    pub(super) fn aggregate(&self, aggregate: &AggCall, input: &QueryNode) -> String {
        let arguments = match aggregate.arguments() {
            AggregateArguments::None => "*".to_owned(),
            AggregateArguments::Unary(value) => {
                self.expression_from(value, input).to_string()
            }
            AggregateArguments::StringAgg { value, delimiter } => {
                // SAFETY: `delimiter` is a live C string. PostgreSQL returns a
                // current-context SQL literal which is copied into this value.
                let quoted =
                    unsafe { pg_sys::quote_literal_cstr(delimiter.as_ptr()) };
                let quoted = unsafe { CStr::from_ptr(quoted) }.to_string_lossy();
                format!("{}, {quoted}", self.expression_from(value, input))
            }
            AggregateArguments::Combine { partial, count } => {
                return self.combined_aggregate(
                    aggregate.kind(),
                    partial,
                    count.as_deref(),
                    input,
                );
            }
        };
        let name = match aggregate.kind() {
            AggregateKind::Count => "COUNT",
            AggregateKind::Min => "MIN",
            AggregateKind::Max => "MAX",
            AggregateKind::Sum | AggregateKind::NumericSum => "SUM",
            AggregateKind::Average | AggregateKind::NumericAverage => "AVG",
            AggregateKind::VarianceSample => "VAR_SAMP",
            AggregateKind::VariancePopulation => "VAR_POP",
            AggregateKind::StddevSample => "STDDEV_SAMP",
            AggregateKind::StddevPopulation => "STDDEV_POP",
            AggregateKind::BoolAnd => "BOOL_AND",
            AggregateKind::BoolOr => "BOOL_OR",
            AggregateKind::ArrayAgg => "ARRAY_AGG",
            AggregateKind::StringAgg => "STRING_AGG",
        };
        let distinct = if aggregate.is_distinct() {
            "DISTINCT "
        } else {
            ""
        };
        let order_by = if aggregate.order_by().is_empty() {
            String::new()
        } else {
            let expressions = aggregate
                .order_by()
                .iter()
                .map(|order| {
                    self.order_key(
                        order.expression(),
                        order.direction(),
                        order.nulls_first(),
                        input,
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!(" ORDER BY {expressions}")
        };
        let filter = aggregate.filter().map_or_else(String::new, |predicate| {
            format!(" FILTER (WHERE {})", self.expression_from(predicate, input))
        });
        format!("{name}({distinct}{arguments}{order_by}){filter}")
    }

    /// A call combining the partial results of a finer grouping, as the
    /// accumulation it executes: a COUNT or SUM sums them, MIN and MAX take
    /// their extreme, and AVG divides their sums.
    fn combined_aggregate(
        &self,
        kind: AggregateKind,
        partial: &ExecutionExpr,
        count: Option<&ExecutionExpr>,
        input: &QueryNode,
    ) -> String {
        let partial = self.expression_from(partial, input);
        match (kind, count) {
            (AggregateKind::Min, _) => format!("MIN({partial})"),
            (AggregateKind::Max, _) => format!("MAX({partial})"),
            (AggregateKind::Average, Some(count)) => format!(
                "SUM({partial}) / SUM({})",
                self.expression_from(count, input)
            ),
            _ => format!("SUM({partial})"),
        }
    }

    fn order_key(
        &self,
        expression: &ExecutionExpr,
        direction: SortDirection,
        nulls_first: bool,
        input: &QueryNode,
    ) -> String {
        let direction = match direction {
            SortDirection::Ascending => "ASC",
            SortDirection::Descending => "DESC",
        };
        let nulls = if nulls_first {
            "NULLS FIRST"
        } else {
            "NULLS LAST"
        };
        format!(
            "{} {direction} {nulls}",
            self.expression_from(expression, input)
        )
    }

    pub(super) fn window_call(&self, call: &WindowCall, input: &QueryNode) -> String {
        let function = match call.function() {
            WindowFunction::RowNumber => "row_number()".to_owned(),
            WindowFunction::Rank => "rank()".to_owned(),
            WindowFunction::DenseRank => "dense_rank()".to_owned(),
            WindowFunction::Aggregate(aggregate) => self.aggregate(aggregate, input),
        };
        let mut window = Vec::new();
        if !call.partition_by().is_empty() {
            let keys = call
                .partition_by()
                .iter()
                .map(|key| self.expression_from(key, input).to_string())
                .collect::<Vec<_>>()
                .join(", ");
            window.push(format!("PARTITION BY {keys}"));
        }
        if !call.order_by().is_empty() {
            let keys = call
                .order_by()
                .iter()
                .map(|order| {
                    self.order_key(
                        order.expression(),
                        order.direction(),
                        order.nulls_first(),
                        input,
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            window.push(format!("ORDER BY {keys}"));
        }
        if call.function().uses_frame() {
            match call.frame() {
                WindowFrame::ThroughPeers => {}
                WindowFrame::ThroughRow => {
                    window.push("ROWS UNBOUNDED PRECEDING".to_owned())
                }
                WindowFrame::Partition => window.push(
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
                        .to_owned(),
                ),
            }
        }
        format!("{function} OVER ({})", window.join(" "))
    }
}

pub(super) struct OutputExplain<'formatter, 'plan, 'node> {
    formatter: &'formatter ExpressionFormatter<'plan>,
    node: &'node QueryNode,
    output: OutputId,
}

impl fmt::Display for OutputExplain<'_, '_, '_> {
    fn fmt(&self, target: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.formatter.write_output(target, self.node, self.output)
    }
}

pub(super) struct ColumnExplain<'a> {
    column: ColumnRef,
    metadata: &'a ScanExplainMetadata,
    qualify: bool,
}

impl fmt::Display for ColumnExplain<'_> {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.qualify {
            Self::write_identifier(output, self.metadata.alias())?;
            output.write_char('.')?;
        }
        Self::write_identifier(output, self.metadata.column_name(self.column.attno))
    }
}

impl ColumnExplain<'_> {
    fn write_identifier(
        output: &mut fmt::Formatter<'_>,
        identifier: &CStr,
    ) -> fmt::Result {
        // SAFETY: catalog and RTE identifiers are live C strings. PostgreSQL
        // returns either the same pointer or a current-context quoted copy.
        let quoted = unsafe { pg_sys::quote_identifier(identifier.as_ptr()) };
        output.write_str(&unsafe { CStr::from_ptr(quoted) }.to_string_lossy())
    }
}

pub(super) struct ExpressionExplain<'formatter, 'plan, 'expression> {
    formatter: &'formatter ExpressionFormatter<'plan>,
    expression: &'expression ExecutionExpr,
    output_source: &'expression QueryNode,
}

impl fmt::Display for ExpressionExplain<'_, '_, '_> {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        let nested = |expression| ExpressionExplain {
            formatter: self.formatter,
            expression,
            output_source: self.output_source,
        };
        match self.expression {
            ExecutionExpr::StrictTrue(value) => {
                write!(output, "({0} = {0})", nested(value))
            }
            ExecutionExpr::StrictFalse(value) => {
                write!(output, "({0} > {0})", nested(value))
            }
            ExecutionExpr::Column(column) => {
                write!(output, "{}", self.formatter.column(*column))
            }
            ExecutionExpr::Value(value) if self.formatter.verbose => {
                write!(output, "Runtime Binding {}", value.index() + 1)
            }
            ExecutionExpr::Value(_) => output.write_str("runtime value"),
            ExecutionExpr::Null(value_type) => {
                match PgBpcharSemantics::for_type(*value_type) {
                    Some(semantics) => {
                        write!(output, "NULL::bpchar({})", semantics.width())
                    }
                    None if value_type.type_oid == pg_sys::BPCHAROID => {
                        output.write_str("NULL::bpchar")
                    }
                    None => output.write_str("NULL"),
                }
            }
            ExecutionExpr::DecimalValue {
                value,
                decimal_type,
            } => self.write_decimal_value(output, *value, *decimal_type),
            ExecutionExpr::DecimalArithmetic {
                operator,
                left,
                right,
                ..
            } => write!(
                output,
                "({} {} {})",
                nested(left),
                operator.symbol(),
                nested(right)
            ),
            ExecutionExpr::IntegerToDecimal { value, result_type } => write!(
                output,
                "({})::decimal({}, {})",
                nested(value),
                result_type.precision(),
                result_type.scale()
            ),
            ExecutionExpr::DecimalRound {
                value,
                rounding: DecimalRounding::Typmod,
                result_type,
            } => write!(
                output,
                "({})::numeric({}, {})",
                nested(value),
                result_type.precision(),
                result_type.scale()
            ),
            ExecutionExpr::DecimalRound {
                value,
                rounding: DecimalRounding::Round,
                result_type,
            } => write!(output, "round({}, {})", nested(value), result_type.scale()),
            ExecutionExpr::DecimalBoundComparison {
                kind,
                operand,
                bound,
                operand_type,
            } => {
                write!(output, "({} {} ", nested(operand), Self::symbol(*kind))?;
                self.write_decimal_bound(output, *bound, *operand_type)?;
                output.write_char(')')
            }
            ExecutionExpr::BpcharValue { value, semantics }
                if self.formatter.verbose =>
            {
                write!(
                    output,
                    "Runtime Binding {}::bpchar({})",
                    value.index() + 1,
                    semantics.width()
                )
            }
            ExecutionExpr::BpcharValue { semantics, .. } => {
                write!(output, "runtime value::bpchar({})", semantics.width())
            }
            ExecutionExpr::Output(value)
            | ExecutionExpr::DecimalOutput { output: value, .. } => self
                .formatter
                .write_output(output, self.output_source, *value),
            ExecutionExpr::Comparison {
                operator,
                left,
                right,
            } => {
                let signature = PgComparisonSignature::for_operator(operator.opno)
                    .expect(
                        "validated comparison has a supported PostgreSQL operator",
                    );
                write!(
                    output,
                    "({} {} {})",
                    nested(left),
                    Self::symbol(signature.kind()),
                    nested(right)
                )
            }
            ExecutionExpr::IsNull(value) => {
                write!(output, "({} IS NULL)", nested(value))
            }
            ExecutionExpr::IsNotNull(value) => {
                write!(output, "({} IS NOT NULL)", nested(value))
            }
            ExecutionExpr::IsNan(value) => {
                write!(output, "({} IS NAN)", nested(value))
            }
            ExecutionExpr::IsNotNan(value) => {
                write!(output, "({} IS NOT NAN)", nested(value))
            }
            ExecutionExpr::BooleanTest { kind, value } => {
                write!(output, "({} IS {kind})", nested(value))
            }
            ExecutionExpr::And(children) => self.list(output, children, " AND "),
            ExecutionExpr::Or(children) => self.list(output, children, " OR "),
            ExecutionExpr::Not(value) => write!(output, "NOT ({})", nested(value)),
            ExecutionExpr::Relabel { value, result_type }
            | ExecutionExpr::WidenInteger { value, result_type }
            | ExecutionExpr::DecimalToInteger { value, result_type } => {
                self.write_cast(output, value, *result_type)
            }
            ExecutionExpr::Case {
                when_then,
                else_expr,
                ..
            } => {
                output.write_str("CASE")?;
                for branch in when_then {
                    write!(
                        output,
                        " WHEN {} THEN {}",
                        nested(branch.when()),
                        nested(branch.then())
                    )?;
                }
                if let Some(value) = else_expr {
                    write!(output, " ELSE {}", nested(value))?;
                }
                output.write_str(" END")
            }
            ExecutionExpr::InList {
                value,
                list,
                negated,
            } => {
                write!(
                    output,
                    "{} {}IN (",
                    nested(value),
                    if *negated { "NOT " } else { "" }
                )?;
                for (index, item) in list.iter().enumerate() {
                    if index != 0 {
                        output.write_str(", ")?;
                    }
                    write!(output, "{}", nested(item))?;
                }
                output.write_char(')')
            }
            ExecutionExpr::Function {
                kind,
                arguments,
                result_type,
                ..
            } => match (kind.notation(), &arguments[..]) {
                (ScalarFunctionNotation::Infix(symbol), [left, right]) => {
                    write!(output, "({} {symbol} {})", nested(left), nested(right))
                }
                (ScalarFunctionNotation::Cast, [value]) => {
                    self.write_cast(output, value, *result_type)
                }
                _ => {
                    write!(output, "{kind}(")?;
                    for (index, argument) in arguments.iter().enumerate() {
                        if index != 0 {
                            output.write_str(", ")?;
                        }
                        write!(output, "{}", nested(argument))?;
                    }
                    output.write_char(')')
                }
            },
            ExecutionExpr::Postgres(_) if !self.formatter.verbose => {
                output.write_str("PostgreSQL expression")
            }
            ExecutionExpr::Postgres(expression) => {
                let volatility = match expression.volatility() {
                    PostgresExprVolatility::Immutable => "immutable",
                    PostgresExprVolatility::Stable => "stable",
                    PostgresExprVolatility::Volatile => "volatile",
                };
                write!(output, "PostgreSQL {volatility} expression")?;
                if expression.inputs().is_empty() {
                    return Ok(());
                }
                output.write_str(" over ")?;
                for (index, input) in expression.inputs().iter().enumerate() {
                    if index != 0 {
                        output.write_str(", ")?;
                    }
                    write!(output, "{}", nested(input.expression()))?;
                }
                Ok(())
            }
        }
    }
}

impl ExpressionExplain<'_, '_, '_> {
    const fn symbol(kind: ComparisonKind) -> &'static str {
        match kind {
            ComparisonKind::Equal => "=",
            ComparisonKind::NotEqual => "<>",
            ComparisonKind::Less => "<",
            ComparisonKind::LessEqual => "<=",
            ComparisonKind::Greater => ">",
            ComparisonKind::GreaterEqual => ">=",
        }
    }

    /// A NUMERIC bound, placed in `decimal_type`: a runtime value, or a
    /// scalar subquery's output.
    fn write_decimal_bound(
        &self,
        output: &mut fmt::Formatter<'_>,
        bound: DecimalBound,
        decimal_type: FixedDecimalType,
    ) -> fmt::Result {
        match bound {
            DecimalBound::Runtime(value) => {
                self.write_decimal_value(output, value, decimal_type)
            }
            DecimalBound::Scalar(scalar) => write!(
                output,
                "{}::decimal({}, {})",
                self.formatter.output(self.output_source, scalar),
                decimal_type.precision(),
                decimal_type.scale()
            ),
        }
    }

    fn write_decimal_value(
        &self,
        output: &mut fmt::Formatter<'_>,
        value: RuntimeValueId,
        decimal_type: FixedDecimalType,
    ) -> fmt::Result {
        if self.formatter.verbose {
            write!(output, "Runtime Binding {}", value.index() + 1)?;
        } else {
            output.write_str("runtime value")?;
        }
        write!(
            output,
            "::decimal({}, {})",
            decimal_type.precision(),
            decimal_type.scale()
        )
    }

    /// `(value)::type`, as PostgreSQL deparses a cast.
    fn write_cast(
        &self,
        output: &mut fmt::Formatter<'_>,
        value: &ExecutionExpr,
        result_type: ExprType,
    ) -> fmt::Result {
        let type_name = unsafe {
            pg_sys::format_type_with_typemod(result_type.type_oid, result_type.typmod)
        };
        let type_name = unsafe { CStr::from_ptr(type_name) }.to_string_lossy();
        write!(
            output,
            "({})::{type_name}",
            ExpressionExplain {
                formatter: self.formatter,
                expression: value,
                output_source: self.output_source,
            }
        )
    }

    fn list(
        &self,
        output: &mut fmt::Formatter<'_>,
        children: &[ExecutionExpr],
        separator: &str,
    ) -> fmt::Result {
        output.write_char('(')?;
        for (index, child) in children.iter().enumerate() {
            if index != 0 {
                output.write_str(separator)?;
            }
            write!(
                output,
                "{}",
                ExpressionExplain {
                    formatter: self.formatter,
                    expression: child,
                    output_source: self.output_source,
                }
            )?;
        }
        output.write_char(')')
    }
}

impl ExpressionFormatter<'_> {
    fn write_output(
        &self,
        target: &mut fmt::Formatter<'_>,
        node: &QueryNode,
        output: OutputId,
    ) -> fmt::Result {
        match node {
            QueryNode::Aggregate(aggregate) => {
                if let Some(group) = aggregate
                    .groups()
                    .iter()
                    .find(|group| group.output() == output)
                {
                    return write!(
                        target,
                        "{}",
                        self.expression_from(group.expression(), aggregate.input())
                    );
                }
                if let Some(call) = aggregate
                    .aggregates()
                    .iter()
                    .find(|call| call.output() == output)
                {
                    return target
                        .write_str(&self.aggregate(call, aggregate.input()));
                }
                let call = aggregate
                    .grouping_sets()
                    .and_then(|grouping_sets| {
                        grouping_sets
                            .calls()
                            .iter()
                            .find(|call| call.output() == output)
                    })
                    .expect("validated aggregate output has a producer");
                target.write_str("GROUPING(")?;
                for (position, index) in call.groups().iter().enumerate() {
                    if position > 0 {
                        target.write_str(", ")?;
                    }
                    write!(
                        target,
                        "{}",
                        self.expression_from(
                            aggregate.groups()[usize::from(*index)].expression(),
                            aggregate.input(),
                        )
                    )?;
                }
                target.write_str(")")
            }
            QueryNode::Project(project) => {
                let expression = project
                    .expressions()
                    .iter()
                    .find(|expression| expression.output() == output)
                    .expect("validated projection output has a producer");
                write!(
                    target,
                    "{}",
                    self.expression_from(expression.expression(), project.input())
                )
            }
            // A HAVING's scalar subquery, named where the filter reads it.
            QueryNode::Filter(filter) => {
                match filter
                    .scalars()
                    .iter()
                    .find(|scalar| scalar.output() == output)
                {
                    Some(scalar) => {
                        write!(target, "({})", Self::scalar_name(scalar.id()))
                    }
                    None => self.write_output(target, filter.input(), output),
                }
            }
            QueryNode::Sort(sort) => self.write_output(target, sort.input(), output),
            QueryNode::Limit(limit) => {
                self.write_output(target, limit.input(), output)
            }
            // A LeftMark join's mark, named where the join defines it.
            QueryNode::Join(join) if join.mark_output() == Some(output) => {
                write!(target, "mark{}", output.index())
            }
            QueryNode::Join(join) => {
                let input = if Self::defines_output(join.left(), output) {
                    join.left()
                } else {
                    join.right()
                };
                self.write_output(target, input, output)
            }
            // A set operation merges rows across multiple branches whose
            // expressions can differ (e.g. NULL::bpchar vs character(n), or
            // distinct constants/aggregates), so name its output by operator
            // and 1-based column position rather than the first branch's
            // expression.
            QueryNode::SetOperation(operation) => {
                let position = operation
                    .outputs()
                    .iter()
                    .position(|candidate| *candidate == output)
                    .expect("validated set operation output has a producer");
                write!(target, "{}.column{}", operation.kind().name(), position + 1)
            }
            QueryNode::Window(window) => {
                match window.calls().iter().find(|call| call.output() == output) {
                    Some(call) => {
                        target.write_str(&self.window_call(call, window.input()))
                    }
                    None => self.write_output(target, window.input(), output),
                }
            }
            QueryNode::Cte(cte) => self.write_output(target, cte.input(), output),
            // A CTE scan's column reads as the CTE body's.
            QueryNode::CteScan(scan) => {
                let position = scan
                    .outputs()
                    .iter()
                    .position(|candidate| *candidate == output)
                    .expect("validated CTE scan output has a producer");
                let definition = &self.ctes[scan.cte().index()];
                self.write_output(
                    target,
                    definition.body(),
                    definition.outputs()[position],
                )
            }
            QueryNode::Scan(_) => {
                unreachable!("validated output reference has no semantic producer")
            }
        }
    }

    /// Whether the relation tree under `node` defines `output`: an
    /// aggregate or a derived relation's exit joined as a relation, possibly
    /// below further joins.
    fn defines_output(node: &QueryNode, output: OutputId) -> bool {
        match node {
            QueryNode::Project(project) => project
                .expressions()
                .iter()
                .any(|expression| expression.output() == output),
            QueryNode::Aggregate(aggregate) => {
                aggregate.outputs().any(|candidate| candidate == output)
            }
            QueryNode::Join(join) => {
                join.mark_output() == Some(output)
                    || Self::defines_output(join.left(), output)
                    || Self::defines_output(join.right(), output)
            }
            QueryNode::Filter(filter) => Self::defines_output(filter.input(), output),
            QueryNode::SetOperation(operation) => {
                operation.outputs().contains(&output)
            }
            QueryNode::Window(window) => {
                window.calls().iter().any(|call| call.output() == output)
                    || Self::defines_output(window.input(), output)
            }
            QueryNode::Cte(cte) => Self::defines_output(cte.input(), output),
            QueryNode::CteScan(scan) => scan.outputs().contains(&output),
            // A scan defines no output; Sort and Limit shape the fragment's
            // output only, outside the relation tree.
            QueryNode::Scan(_) | QueryNode::Sort(_) | QueryNode::Limit(_) => false,
        }
    }
}
