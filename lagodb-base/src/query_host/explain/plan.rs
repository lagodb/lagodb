//! PostgreSQL-facing query-offload plan presentation.

use std::ffi::{CStr, CString};

use lagodb_core::expr::explain::{FILTER, PUSHED_FILTER};
use lagodb_core::query_contract::{ScanCost, ScanId, TableScanRouteKind};
use lagodb_query::datafusion::{
    ExecutionMetricsSnapshot, ScanExecutionMetricsSnapshot,
};
use lagodb_query::plan::{
    JoinType, PlanExplainNode, PlanExplainProperty, PlanExplainRelation,
    PlannedTableScan, QueryFragment, QueryNode, ScanNode, SortComparison,
    SortDirection,
};
use pgrx::pg_sys;

use super::ExplainOptions;
use super::expression::ExpressionFormatter;

struct ScanFilterExplain {
    exact: CString,
    pushed: Option<CString>,
}

pub(super) struct ScanExplainMetadata {
    route_kind: TableScanRouteKind,
    route_name: CString,
    schema_name: CString,
    relation_name: CString,
    alias: CString,
    cost: ScanCost,
    filter: Option<ScanFilterExplain>,
    column_names: Box<[Option<CString>]>,
}

impl ScanExplainMetadata {
    /// Capture catalog names once when EXPLAIN presentation is requested,
    /// outside every row and batch processing path.
    pub(super) unsafe fn capture(
        scans: &[PlannedTableScan<'_>],
        fragment: &QueryFragment,
    ) -> Box<[Self]> {
        scans
            .iter()
            .enumerate()
            .map(|(index, scan)| {
                let scan_id = ScanId::from_index(index);
                let columns = fragment
                    .scan(scan_id)
                    .expect("validated selected plan contains every dense scan");
                let max_attno = columns
                    .columns()
                    .iter()
                    .map(|column| column.attno as usize)
                    .max()
                    .unwrap_or(0);
                let mut column_names = vec![None; max_attno + 1];
                for column in columns.columns() {
                    let name = unsafe {
                        CStr::from_ptr(pg_sys::get_attname(
                            scan.relation_oid(),
                            column.attno,
                            false,
                        ))
                    };
                    column_names[column.attno as usize] = Some(name.to_owned());
                }
                let relation_name = unsafe {
                    CStr::from_ptr(pg_sys::get_rel_name(scan.relation_oid()))
                };
                let schema_name = unsafe {
                    CStr::from_ptr(pg_sys::get_namespace_name_or_temp(
                        pg_sys::get_rel_namespace(scan.relation_oid()),
                    ))
                };
                Self {
                    route_kind: scan.route().kind(),
                    route_name: scan.route().name().to_owned(),
                    schema_name: schema_name.to_owned(),
                    relation_name: relation_name.to_owned(),
                    alias: scan.alias().to_owned(),
                    cost: scan.cost(),
                    filter: scan.filter_explain().map(|filter| ScanFilterExplain {
                        exact: filter.exact_expression().to_owned(),
                        pushed: filter.pushed_expression().map(CStr::to_owned),
                    }),
                    column_names: column_names.into_boxed_slice(),
                }
            })
            .collect::<Vec<_>>()
            .into_boxed_slice()
    }

    pub(super) fn column_name(&self, attno: pg_sys::AttrNumber) -> &CStr {
        self.column_names[attno as usize]
            .as_deref()
            .expect("validated scan projection has captured column metadata")
    }

    pub(super) fn alias(&self) -> &CStr {
        &self.alias
    }

    fn relation(&self, verbose: bool) -> PlanExplainRelation {
        PlanExplainRelation::new(
            self.relation_name.to_string_lossy(),
            self.alias.to_string_lossy(),
            verbose.then(|| self.schema_name.to_string_lossy()),
        )
    }
}

pub(super) struct QueryExplainPlan<'a> {
    fragment: &'a QueryFragment,
    scans: &'a [ScanExplainMetadata],
    options: ExplainOptions,
    metrics: Option<&'a ExecutionMetricsSnapshot>,
    expressions: ExpressionFormatter<'a>,
}

impl<'a> QueryExplainPlan<'a> {
    pub(super) fn new(
        fragment: &'a QueryFragment,
        scans: &'a [ScanExplainMetadata],
        options: ExplainOptions,
        metrics: Option<&'a ExecutionMetricsSnapshot>,
    ) -> Self {
        Self {
            fragment,
            scans,
            options,
            metrics,
            expressions: ExpressionFormatter::new(
                scans,
                fragment.cte_definitions(),
                options.verbose,
            ),
        }
    }

    pub(super) fn build(&self) -> PlanExplainNode {
        self.node(self.fragment.root())
    }

    /// The IR names no CTE; EXPLAIN numbers them in definition order.
    fn cte_name(index: usize) -> String {
        format!("cte{}", index + 1)
    }

    fn node(&self, node: &QueryNode) -> PlanExplainNode {
        match node {
            QueryNode::Scan(scan) => self.scan(scan, node),
            QueryNode::Join(join) => {
                let join_type = match join.join_type() {
                    JoinType::Inner => "Inner",
                    JoinType::Left => "Left",
                    JoinType::Right => "Right",
                    JoinType::Full => "Full",
                    JoinType::LeftSemi => "Left Semi",
                    JoinType::LeftAnti => "Left Anti",
                    JoinType::LeftMark => "Left Mark",
                };
                let mut properties =
                    vec![PlanExplainNode::property("Join Type", join_type)];
                if !join.keys().is_empty() {
                    let condition = join
                        .keys()
                        .iter()
                        .map(|key| {
                            format!(
                                "{} = {}",
                                self.expressions.expression_from(
                                    &key.left().expression(),
                                    join.left()
                                ),
                                self.expressions.expression_from(
                                    &key.right().expression(),
                                    join.right()
                                )
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(" AND ");
                    properties
                        .push(PlanExplainNode::property("Hash Cond", condition));
                }
                if let Some(filter) = join.on_filter() {
                    properties.push(PlanExplainNode::property(
                        "Join Filter",
                        self.expressions.expression_from(filter, node).to_string(),
                    ));
                }
                if let Some(filter) = join.mark_filter() {
                    properties.push(PlanExplainNode::property(
                        "Mark Filter",
                        format!(
                            "mark = {} OR {} IS NULL",
                            !filter.anti(),
                            self.expressions.column(filter.null_test())
                        ),
                    ));
                }
                if let Some(output) = join.mark_output() {
                    properties.push(PlanExplainNode::property(
                        "Mark Output",
                        format!("mark{}", output.index()),
                    ));
                }
                if join.null_aware() {
                    properties
                        .push(PlanExplainNode::boolean_property("Null Aware", true));
                }
                // Without an equi key the engine compares every pair of rows
                // (`NestedLoopJoinExec`, or `CrossJoinExec` with no filter),
                // which PostgreSQL's EXPLAIN calls a Nested Loop. The inputs
                // keep the order of PostgreSQL's selected join path, not a
                // build/probe order: the engine picks the build input by its
                // statistics when it prepares the plan (`JoinSelection`),
                // which only EXPLAIN (ANALYZE, VERBOSE) shows.
                PlanExplainNode::new(
                    if join.keys().is_empty() {
                        "Nested Loop"
                    } else {
                        "Hash Join"
                    },
                    properties,
                    vec![self.node(join.left()), self.node(join.right())],
                )
            }
            QueryNode::Aggregate(aggregate) => {
                let mut properties = Vec::new();
                let keys = aggregate
                    .groups()
                    .iter()
                    .map(|group| {
                        self.expressions
                            .expression_from(group.expression(), aggregate.input())
                            .to_string()
                    })
                    .collect::<Vec<_>>();
                if let Some(grouping_sets) = aggregate.grouping_sets() {
                    properties.push(PlanExplainNode::property(
                        "Grouping Sets",
                        grouping_sets
                            .sets()
                            .iter()
                            .map(|set| {
                                let set = set
                                    .iter()
                                    .map(|index| keys[usize::from(*index)].as_str())
                                    .collect::<Vec<_>>()
                                    .join(", ");
                                format!("({set})")
                            })
                            .collect::<Vec<_>>()
                            .join(", "),
                    ));
                } else if !keys.is_empty() {
                    properties.push(PlanExplainNode::property(
                        "Group Key",
                        keys.join(", "),
                    ));
                }
                if !aggregate.aggregates().is_empty() {
                    properties.push(PlanExplainNode::property(
                        "Aggregates",
                        aggregate
                            .aggregates()
                            .iter()
                            .map(|call| {
                                self.expressions.aggregate(call, aggregate.input())
                            })
                            .collect::<Vec<_>>()
                            .join(", "),
                    ));
                }
                PlanExplainNode::new(
                    "Aggregate",
                    properties,
                    vec![self.node(aggregate.input())],
                )
            }
            QueryNode::Filter(filter) => {
                // A HAVING's scalar subqueries run before its input, as
                // PostgreSQL lists a node's InitPlans first.
                let mut children = filter
                    .scalars()
                    .iter()
                    .map(|scalar| {
                        PlanExplainNode::new(
                            "Scalar Subquery",
                            vec![PlanExplainNode::property(
                                "Subquery Name",
                                ExpressionFormatter::scalar_name(scalar.id()),
                            )],
                            vec![self.node(scalar.input())],
                        )
                    })
                    .collect::<Vec<_>>();
                children.push(self.node(filter.input()));
                PlanExplainNode::new(
                    "Filter",
                    vec![PlanExplainNode::property(
                        FILTER.to_str().expect("static EXPLAIN label is UTF-8"),
                        // The filter itself names its scalar subqueries.
                        self.expressions
                            .expression_from(filter.predicate(), node)
                            .to_string(),
                    )],
                    children,
                )
            }
            QueryNode::Project(project)
                if !self.options.verbose && project.is_identity() =>
            {
                self.node(project.input())
            }
            QueryNode::Project(project) => {
                let properties = self.options.verbose.then(|| {
                    PlanExplainNode::property(
                        "Output",
                        project
                            .expressions()
                            .iter()
                            .map(|expression| {
                                self.expressions
                                    .expression_from(
                                        expression.expression(),
                                        project.input(),
                                    )
                                    .to_string()
                            })
                            .collect::<Vec<_>>()
                            .join(", "),
                    )
                });
                PlanExplainNode::new(
                    "Projection",
                    properties.into_iter().collect(),
                    vec![self.node(project.input())],
                )
            }
            QueryNode::SetOperation(operation) => PlanExplainNode::new(
                operation.kind().name(),
                Vec::new(),
                operation
                    .inputs()
                    .iter()
                    .map(|input| self.node(input))
                    .collect(),
            ),
            // Each CTE is computed once, before the relation reading it.
            QueryNode::Cte(cte) => {
                let mut children = cte
                    .definitions()
                    .iter()
                    .enumerate()
                    .map(|(index, definition)| {
                        PlanExplainNode::new(
                            "CTE",
                            vec![PlanExplainNode::property(
                                "CTE Name",
                                Self::cte_name(index),
                            )],
                            vec![self.node(definition.body())],
                        )
                    })
                    .collect::<Vec<_>>();
                children.push(self.node(cte.input()));
                PlanExplainNode::new("Materialize CTEs", Vec::new(), children)
            }
            QueryNode::CteScan(scan) => PlanExplainNode::new(
                "CTE Scan",
                vec![PlanExplainNode::property(
                    "CTE Name",
                    Self::cte_name(scan.cte().index()),
                )],
                Vec::new(),
            ),
            QueryNode::Window(window) => PlanExplainNode::new(
                "WindowAgg",
                vec![PlanExplainNode::property(
                    "Window",
                    window
                        .calls()
                        .iter()
                        .map(|call| {
                            self.expressions.window_call(call, window.input())
                        })
                        .collect::<Vec<_>>()
                        .join(", "),
                )],
                vec![self.node(window.input())],
            ),
            QueryNode::Sort(sort) => PlanExplainNode::new(
                "Sort",
                vec![PlanExplainNode::property(
                    "Sort Key",
                    sort.keys()
                        .iter()
                        .map(|key| {
                            let direction = match key.direction() {
                                SortDirection::Ascending => "ASC",
                                SortDirection::Descending => "DESC",
                            };
                            let nulls = if key.nulls_first() {
                                "NULLS FIRST"
                            } else {
                                "NULLS LAST"
                            };
                            let value =
                                self.expressions.output(sort.input(), key.output());
                            match key.comparison() {
                                SortComparison::Value => {
                                    format!("{value} {direction} {nulls}")
                                }
                                SortComparison::BlankTrimmed => {
                                    format!("rtrim({value}) {direction} {nulls}")
                                }
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(", "),
                )],
                vec![self.node(sort.input())],
            ),
            QueryNode::Limit(limit) => {
                let mut properties = Vec::new();
                if self.options.verbose
                    && let Some(offset) = limit.offset()
                {
                    properties.push(PlanExplainNode::property(
                        "Offset",
                        format!("Runtime Binding {}", offset.index() + 1),
                    ));
                }
                if self.options.verbose
                    && let Some(count) = limit.count()
                {
                    properties.push(PlanExplainNode::property(
                        "Count",
                        format!("Runtime Binding {}", count.index() + 1),
                    ));
                }
                PlanExplainNode::new(
                    "Limit",
                    properties,
                    vec![self.node(limit.input())],
                )
            }
        }
    }

    fn scan(&self, scan_node: &ScanNode, node: &QueryNode) -> PlanExplainNode {
        let (scan, columns) = (scan_node.scan(), scan_node.columns());
        let metadata = &self.scans[scan.index()];
        let route_label = match metadata.route_kind {
            TableScanRouteKind::AccessMethod => "Access Method",
            TableScanRouteKind::ForeignDataWrapper => "Foreign Data Wrapper",
        };
        let mut properties = vec![PlanExplainNode::property(
            route_label,
            metadata.route_name.to_string_lossy(),
        )];
        if self.options.verbose {
            properties.push(PlanExplainNode::uinteger_property(
                "Scan ID",
                u64::try_from(scan.index())
                    .expect("validated dense scan index fits in u64"),
            ));
            if !columns.is_empty() {
                properties.push(PlanExplainNode::property(
                    "Output",
                    columns
                        .iter()
                        .map(|column| self.expressions.column(*column).to_string())
                        .collect::<Vec<_>>()
                        .join(", "),
                ));
            }
        }
        if self.options.costs {
            properties.push(PlanExplainNode::float_property(
                "Estimated Rows Read",
                metadata.cost.rows_read(),
                0,
                None,
            ));
            properties.push(PlanExplainNode::float_property(
                "Estimated Bytes Read",
                metadata.cost.bytes_read(),
                0,
                Some("bytes"),
            ));
            if self.options.verbose {
                properties.push(PlanExplainNode::float_property(
                    "Provider Startup Cost",
                    metadata.cost.startup_cost(),
                    2,
                    None,
                ));
            }
        }
        if let Some(filter) = &metadata.filter {
            properties.push(PlanExplainNode::property(
                FILTER.to_str().expect("static EXPLAIN label is UTF-8"),
                filter.exact.to_string_lossy(),
            ));
            // These conjuncts only price pruning at planning time. DataFusion
            // negotiates how the provider evaluates each one when it plans the
            // scan, and its scan operator reports that decision.
            if let Some(pushed) = &filter.pushed {
                properties.push(PlanExplainNode::property(
                    PUSHED_FILTER
                        .to_str()
                        .expect("static EXPLAIN label is UTF-8"),
                    pushed.to_string_lossy(),
                ));
            }
        }
        // A shared CTE's derived condition has no PostgreSQL expression; it
        // is rendered from the plan's own.
        if let Some(derived) = scan_node.derived_filter() {
            properties.push(PlanExplainNode::property(
                "Derived Filter",
                self.expressions.expression_from(derived, node).to_string(),
            ));
        }
        if self.options.analyze
            && let Some(metrics) = self.metrics
        {
            Self::append_actual_scan_properties(
                metrics.scan(scan),
                self.options.verbose,
                &mut properties,
            );
        }
        PlanExplainNode::new("Table Scan", properties, Vec::new())
            .with_relation(metadata.relation(self.options.verbose))
    }

    fn append_actual_scan_properties(
        metrics: ScanExecutionMetricsSnapshot,
        verbose: bool,
        properties: &mut Vec<PlanExplainProperty>,
    ) {
        properties.push(PlanExplainNode::uinteger_property(
            "Actual Input Batches",
            metrics.input_batches,
        ));
        properties.push(PlanExplainNode::uinteger_property(
            "Actual Input Rows",
            metrics.input_rows,
        ));
        properties.push(PlanExplainNode::uinteger_property(
            "Scan Tasks",
            metrics.planned_tasks,
        ));
        properties.push(PlanExplainNode::uinteger_property(
            "Data Files Selected",
            metrics.planned_files,
        ));
        if let Some(pruned_files) = metrics.pruned_files {
            properties.push(PlanExplainNode::uinteger_property(
                "Data Files Pruned",
                pruned_files,
            ));
        }
        properties.push(PlanExplainNode::uinteger_property(
            "Selected File Bytes",
            metrics.planned_bytes,
        ));
        if verbose {
            properties.push(PlanExplainNode::uinteger_property(
                "Arrow Batch Bytes",
                metrics.arrow_batch_bytes,
            ));
        }
    }
}
