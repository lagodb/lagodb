//! Per-file compilation of bound predicates: an exact row filter plus
//! conservative row-group pruning.

use std::cmp::Ordering;

use arrow_schema::Schema;
use lagodb_core::expr::BooleanTestKind;
use parquet::arrow::arrow_reader::ArrowPredicate;
use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use parquet::file::statistics::{Statistics, ValueStatistics};
use parquet::schema::types::SchemaDescriptor;

use crate::error::ConnectorError;
use crate::format::FormatKind;

use super::bound::ParquetBoundPredicate;
use super::execute::{BatchRowFilter, ExecutableNode};
use super::lower::{FileNode, FileSchema, FileValue};
use super::operator::ComparisonOperator;

/// Tri-state row-group statistics outcome for one predicate conjunct.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MatchResult {
    /// No row in the row group can satisfy the predicate.
    Pruned,
    /// Every row in the row group is guaranteed to satisfy the predicate.
    FullyMatched,
    /// Some rows may match and some may not (or statistics are insufficient).
    Partial,
}

struct ConjunctEntry {
    pruning: PruningNode,
    row_filter: Option<FileNode>,
}

/// One file's lowered predicate conjuncts supporting tri-state row-group
/// pruning, `FullyMatched` per-row-group elision, Parquet `RowFilter`, and
/// pre-conversion batch filtering.
pub(crate) struct ParquetFilePredicate {
    conjuncts: Box<[ConjunctEntry]>,
}

impl ParquetFilePredicate {
    pub(crate) fn try_new(
        filters: &[ParquetBoundPredicate],
        parquet_schema: &SchemaDescriptor,
        arrow_schema: &Schema,
    ) -> Result<Self, ConnectorError> {
        let schema = FileSchema::new(arrow_schema);
        let mut conjuncts = Vec::new();
        for filter in filters {
            let (pruning_node, row_filter_kind) = filter.lower(schema)?.into_parts();
            if row_filter_kind.is_same_as_whole() {
                Self::push_split_whole(
                    pruning_node,
                    parquet_schema,
                    schema,
                    &mut conjuncts,
                )?;
            } else {
                let pruning =
                    PruningNode::bind(pruning_node, parquet_schema, schema)?;
                conjuncts.push(ConjunctEntry {
                    pruning,
                    row_filter: row_filter_kind.into_projected(),
                });
            }
        }
        Ok(Self {
            conjuncts: conjuncts.into_boxed_slice(),
        })
    }

    fn push_split_whole(
        node: FileNode,
        parquet_schema: &SchemaDescriptor,
        schema: FileSchema<'_>,
        out: &mut Vec<ConjunctEntry>,
    ) -> Result<(), ConnectorError> {
        if let FileNode::And(children) = node {
            for child in children.into_vec() {
                Self::push_split_whole(child, parquet_schema, schema, out)?;
            }
            return Ok(());
        }
        let pruning = PruningNode::bind(node.clone(), parquet_schema, schema)?;
        out.push(ConjunctEntry {
            pruning,
            row_filter: Some(node),
        });
        Ok(())
    }

    /// Evaluate every candidate row group against all conjuncts, dropping
    /// pruned row groups and recording only `Partial` conjunct indices that
    /// still require row-level evaluation.
    pub(crate) fn evaluate_row_groups(
        &self,
        metadata: &ParquetMetaData,
        candidates: &[usize],
    ) -> Vec<(usize, Vec<usize>)> {
        let mut surviving = Vec::with_capacity(candidates.len());
        for &rg_idx in candidates {
            let row_group = metadata.row_group(rg_idx);
            if row_group.num_rows() == 0 {
                continue;
            }
            let mut pruned = false;
            let mut partial = Vec::new();
            for (idx, entry) in self.conjuncts.iter().enumerate() {
                match entry.pruning.evaluate_row_group(row_group) {
                    MatchResult::Pruned => {
                        pruned = true;
                        break;
                    }
                    MatchResult::FullyMatched => {}
                    MatchResult::Partial => {
                        if entry.row_filter.is_some() {
                            partial.push(idx);
                        }
                    }
                }
            }
            if !pruned {
                surviving.push((rg_idx, partial));
            }
        }
        surviving
    }

    pub(crate) fn collect_conjunct_roots(
        &self,
        indices: &[usize],
        arrow_schema: &Schema,
        roots: &mut Vec<usize>,
    ) -> Result<(), ConnectorError> {
        let schema = FileSchema::new(arrow_schema);
        for &idx in indices {
            if let Some(node) = &self.conjuncts[idx].row_filter {
                node.collect_roots(schema, roots)?;
            }
        }
        Ok(())
    }

    pub(crate) fn compile_arrow_predicate(
        &self,
        indices: &[usize],
        parquet_schema: &SchemaDescriptor,
        arrow_schema: &Schema,
    ) -> Result<Option<Box<dyn ArrowPredicate>>, ConnectorError> {
        let nodes: Vec<&FileNode> = indices
            .iter()
            .filter_map(|&idx| self.conjuncts[idx].row_filter.as_ref())
            .collect();
        if nodes.is_empty() {
            return Ok(None);
        }
        let schema = FileSchema::new(arrow_schema);
        Ok(Some(ExecutableNode::arrow_predicate(
            &nodes,
            parquet_schema,
            schema,
        )?))
    }

    pub(crate) fn compile_batch_filter(
        &self,
        indices: &[usize],
        batch_roots: &[usize],
        arrow_schema: &Schema,
    ) -> Result<Option<BatchRowFilter>, ConnectorError> {
        let nodes: Vec<&FileNode> = indices
            .iter()
            .filter_map(|&idx| self.conjuncts[idx].row_filter.as_ref())
            .collect();
        if nodes.is_empty() {
            return Ok(None);
        }
        let schema = FileSchema::new(arrow_schema);
        Ok(Some(BatchRowFilter::compile(&nodes, schema, batch_roots)?))
    }
}

enum PruningNode {
    Comparison {
        operator: ComparisonOperator,
        column: PruningColumn,
        value: FileValue,
    },
    InSet {
        column: PruningColumn,
        values: Box<[FileValue]>,
    },
    StartsWith {
        column: PruningColumn,
        prefix: Box<[u8]>,
    },
    IsNull(PruningColumn),
    IsNotNull(PruningColumn),
    /// A leaf false for every NULL row and otherwise not prunable.
    NonNull(PruningColumn),
    And(Box<[Self]>),
    Or(Box<[Self]>),
    AlwaysTrue,
    NeverTrue,
    Unprunable,
}

impl PruningNode {
    fn bind(
        node: FileNode,
        parquet_schema: &SchemaDescriptor,
        schema: FileSchema<'_>,
    ) -> Result<Self, ConnectorError> {
        let column = |name: &str| PruningColumn::bind(name, parquet_schema, schema);
        Ok(match node {
            FileNode::AlwaysTrue => Self::AlwaysTrue,
            FileNode::NeverTrue => Self::NeverTrue,
            FileNode::Comparison {
                operator,
                column: name,
                value,
            } => match column(&name)? {
                Some(column) => Self::Comparison {
                    operator,
                    column,
                    value,
                },
                None => Self::Unprunable,
            },
            FileNode::InSet {
                column: name,
                values,
            } => match column(&name)? {
                Some(column) => Self::InSet { column, values },
                None => Self::Unprunable,
            },
            FileNode::StartsWith {
                column: name,
                prefix:
                    FileValue::Utf8(prefix)
                    | FileValue::LargeUtf8(prefix)
                    | FileValue::Utf8View(prefix),
            } => match column(&name)? {
                Some(column) => Self::StartsWith {
                    column,
                    prefix: prefix.into_boxed_bytes(),
                },
                None => Self::Unprunable,
            },
            FileNode::StartsWith { .. } => Self::Unprunable,
            FileNode::IsNull(name)
            | FileNode::BooleanTest {
                kind: BooleanTestKind::IsUnknown,
                column: name,
            } => column(&name)?.map_or(Self::Unprunable, Self::IsNull),
            FileNode::IsNotNull(name)
            | FileNode::BooleanTest {
                kind: BooleanTestKind::IsNotUnknown,
                column: name,
            } => column(&name)?.map_or(Self::Unprunable, Self::IsNotNull),
            FileNode::BooleanTest {
                kind: kind @ (BooleanTestKind::IsTrue | BooleanTestKind::IsFalse),
                column: name,
            } => match column(&name)? {
                Some(column) => Self::Comparison {
                    operator: ComparisonOperator::Eq,
                    column,
                    value: FileValue::Bool(kind == BooleanTestKind::IsTrue),
                },
                None => Self::Unprunable,
            },
            // NOT TRUE / NOT FALSE accept NULL rows.
            FileNode::BooleanTest { .. } => Self::Unprunable,
            FileNode::IsNan(name) | FileNode::IsNotNan(name) => {
                column(&name)?.map_or(Self::Unprunable, Self::NonNull)
            }
            FileNode::And(children) => {
                Self::And(Self::bind_children(children, parquet_schema, schema)?)
            }
            FileNode::Or(children) => {
                Self::Or(Self::bind_children(children, parquet_schema, schema)?)
            }
        })
    }

    fn bind_children(
        children: Box<[FileNode]>,
        parquet_schema: &SchemaDescriptor,
        schema: FileSchema<'_>,
    ) -> Result<Box<[Self]>, ConnectorError> {
        children
            .into_vec()
            .into_iter()
            .map(|child| Self::bind(child, parquet_schema, schema))
            .collect()
    }

    fn evaluate_row_group(&self, row_group: &RowGroupMetaData) -> MatchResult {
        match self {
            Self::AlwaysTrue => MatchResult::FullyMatched,
            Self::NeverTrue => MatchResult::Pruned,
            Self::Unprunable => MatchResult::Partial,
            Self::Comparison {
                operator,
                column,
                value,
            } => column.evaluate_comparison(row_group, *operator, value),
            Self::InSet { column, values } => {
                if column.non_null_might_match(row_group, |statistics| {
                    values.iter().any(|value| {
                        ComparisonOperator::Eq
                            .might_match(value.row_group_range(statistics))
                    })
                }) {
                    MatchResult::Partial
                } else {
                    MatchResult::Pruned
                }
            }
            Self::StartsWith { column, prefix } => {
                if column.non_null_might_match(row_group, |statistics| {
                    PrefixRange::of(statistics).might_start_with(prefix)
                }) {
                    MatchResult::Partial
                } else {
                    MatchResult::Pruned
                }
            }
            Self::IsNull(column) => column.evaluate_null_test(row_group, true),
            Self::IsNotNull(column) => column.evaluate_null_test(row_group, false),
            Self::NonNull(column) => {
                if column.non_null_might_match(row_group, |_| true) {
                    MatchResult::Partial
                } else {
                    MatchResult::Pruned
                }
            }
            Self::And(children) => {
                let mut all_matched = true;
                for child in children {
                    match child.evaluate_row_group(row_group) {
                        MatchResult::Pruned => return MatchResult::Pruned,
                        MatchResult::FullyMatched => {}
                        MatchResult::Partial => all_matched = false,
                    }
                }
                if all_matched {
                    MatchResult::FullyMatched
                } else {
                    MatchResult::Partial
                }
            }
            Self::Or(children) => {
                let mut all_pruned = true;
                for child in children {
                    match child.evaluate_row_group(row_group) {
                        MatchResult::FullyMatched => {
                            return MatchResult::FullyMatched;
                        }
                        MatchResult::Pruned => {}
                        MatchResult::Partial => all_pruned = false,
                    }
                }
                if all_pruned {
                    MatchResult::Pruned
                } else {
                    MatchResult::Partial
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
struct PruningColumn {
    leaf: usize,
}

impl PruningColumn {
    /// The leaf of a primitive root column; nested roots are not pruned.
    fn bind(
        name: &str,
        parquet_schema: &SchemaDescriptor,
        schema: FileSchema<'_>,
    ) -> Result<Option<Self>, ConnectorError> {
        let root = schema.root(name)?;
        let root_type = parquet_schema
            .root_schema()
            .get_fields()
            .get(root)
            .ok_or_else(|| {
                ConnectorError::invalid_object_schema(
                    FormatKind::Parquet,
                    "Arrow and Parquet root schemas are inconsistent",
                )
            })?;
        if !root_type.is_primitive() {
            return Ok(None);
        }
        let leaf = (0..parquet_schema.num_columns())
            .find(|leaf| parquet_schema.get_column_root_idx(*leaf) == root)
            .ok_or_else(|| {
                ConnectorError::invalid_object_schema(
                    FormatKind::Parquet,
                    format!("filter column {name:?} has no Parquet leaf column"),
                )
            })?;
        Ok(Some(Self { leaf }))
    }

    fn statistics(self, row_group: &RowGroupMetaData) -> Option<&Statistics> {
        row_group.column(self.leaf).statistics()
    }

    /// Tri-state evaluation of a strict SQL comparison leaf. Proves
    /// `FullyMatched` only when `null_count == Some(0)` and exact min/max
    /// bounds satisfy the operator for every value in the row group.
    fn evaluate_comparison(
        self,
        row_group: &RowGroupMetaData,
        operator: ComparisonOperator,
        value: &FileValue,
    ) -> MatchResult {
        let Some(statistics) = self.statistics(row_group) else {
            return MatchResult::Partial;
        };
        let row_count = u64::try_from(row_group.num_rows()).ok();
        let null_count = statistics.null_count_opt();
        if null_count.is_some() && null_count == row_count {
            return MatchResult::Pruned;
        }
        let range = value.row_group_range(statistics);
        if !operator.might_match(range) {
            return MatchResult::Pruned;
        }
        if null_count == Some(0) && operator.must_match(range) {
            return MatchResult::FullyMatched;
        }
        MatchResult::Partial
    }

    fn evaluate_null_test(
        self,
        row_group: &RowGroupMetaData,
        want_null: bool,
    ) -> MatchResult {
        let Some(statistics) = self.statistics(row_group) else {
            return MatchResult::Partial;
        };
        let row_count = u64::try_from(row_group.num_rows()).ok();
        match statistics.null_count_opt() {
            Some(0) => {
                if want_null {
                    MatchResult::Pruned
                } else {
                    MatchResult::FullyMatched
                }
            }
            Some(nulls) if Some(nulls) == row_count => {
                if want_null {
                    MatchResult::FullyMatched
                } else {
                    MatchResult::Pruned
                }
            }
            _ => MatchResult::Partial,
        }
    }

    /// A leaf false for NULL: an all-NULL row group cannot match it.
    fn non_null_might_match(
        self,
        row_group: &RowGroupMetaData,
        might_match: impl FnOnce(&Statistics) -> bool,
    ) -> bool {
        let Some(statistics) = self.statistics(row_group) else {
            return true;
        };
        if statistics.null_count_opt() == u64::try_from(row_group.num_rows()).ok() {
            return false;
        }
        might_match(statistics)
    }
}

/// Exact row-group bounds compared with one value; `None` is unknown.
#[derive(Clone, Copy, Default)]
struct RangeOrdering {
    min: Option<Ordering>,
    max: Option<Ordering>,
}

impl RangeOrdering {
    fn of<T: Ord + ?Sized, S>(
        statistics: &ValueStatistics<S>,
        value: &T,
        project: impl Fn(&S) -> &T,
    ) -> Self {
        Self {
            min: statistics
                .min_is_exact()
                .then(|| statistics.min_opt().map(|min| project(min).cmp(value)))
                .flatten(),
            max: statistics
                .max_is_exact()
                .then(|| statistics.max_opt().map(|max| project(max).cmp(value)))
                .flatten(),
        }
    }
}

impl ComparisonOperator {
    fn might_match(self, range: RangeOrdering) -> bool {
        match self {
            Self::Eq => {
                range.min != Some(Ordering::Greater)
                    && range.max != Some(Ordering::Less)
            }
            // min/max do not encode value membership.
            Self::NotEq => true,
            Self::Lt => {
                range.min != Some(Ordering::Equal)
                    && range.min != Some(Ordering::Greater)
            }
            Self::Le => range.min != Some(Ordering::Greater),
            Self::Gt => {
                range.max != Some(Ordering::Equal)
                    && range.max != Some(Ordering::Less)
            }
            Self::Ge => range.max != Some(Ordering::Less),
        }
    }

    /// True only when exact `[min, max]` bounds guarantee every non-NULL value
    /// satisfies this operator.
    fn must_match(self, range: RangeOrdering) -> bool {
        match self {
            Self::Eq => {
                range.min == Some(Ordering::Equal)
                    && range.max == Some(Ordering::Equal)
            }
            Self::NotEq => {
                range.max == Some(Ordering::Less)
                    || range.min == Some(Ordering::Greater)
            }
            Self::Lt => range.max == Some(Ordering::Less),
            Self::Le => {
                matches!(range.max, Some(Ordering::Less | Ordering::Equal))
            }
            Self::Gt => range.min == Some(Ordering::Greater),
            Self::Ge => {
                matches!(range.min, Some(Ordering::Greater | Ordering::Equal))
            }
        }
    }
}

impl FileValue {
    /// Bounds use Parquet's physical sort order: signed for INT32/INT64
    /// (including Date32, Int16 and timestamps) and unsigned bytewise for
    /// strings and binary. Floats and decimals are never pruned.
    fn row_group_range(&self, statistics: &Statistics) -> RangeOrdering {
        match (self, statistics) {
            (Self::Bool(value), Statistics::Boolean(typed)) => {
                RangeOrdering::of(typed, value, |bound| bound)
            }
            (Self::I16(value), Statistics::Int32(typed)) => {
                RangeOrdering::of(typed, &i32::from(*value), |bound| bound)
            }
            (Self::I32(value) | Self::Date32(value), Statistics::Int32(typed)) => {
                RangeOrdering::of(typed, value, |bound| bound)
            }
            (
                Self::I64(value) | Self::Timestamp { value, .. },
                Statistics::Int64(typed),
            ) => RangeOrdering::of(typed, value, |bound| bound),
            (
                Self::Utf8(value) | Self::LargeUtf8(value) | Self::Utf8View(value),
                Statistics::ByteArray(typed),
            ) => RangeOrdering::of(typed, value.as_bytes(), |bound| bound.data()),
            (
                Self::Binary(value) | Self::LargeBinary(value),
                Statistics::ByteArray(typed),
            ) => RangeOrdering::of(typed, value.as_ref(), |bound| bound.data()),
            (Self::FixedSizeBinary(value), Statistics::FixedLenByteArray(typed)) => {
                RangeOrdering::of(typed, value.as_ref(), |bound| bound.data())
            }
            _ => RangeOrdering::default(),
        }
    }
}

/// Exact string bounds of a row group for prefix pruning.
struct PrefixRange<'a> {
    min: Option<&'a [u8]>,
    max: Option<&'a [u8]>,
}

impl<'a> PrefixRange<'a> {
    fn of(statistics: &'a Statistics) -> Self {
        let Statistics::ByteArray(typed) = statistics else {
            return Self {
                min: None,
                max: None,
            };
        };
        Self {
            min: typed
                .min_is_exact()
                .then(|| typed.min_opt().map(|min| min.data()))
                .flatten(),
            max: typed
                .max_is_exact()
                .then(|| typed.max_opt().map(|max| max.data()))
                .flatten(),
        }
    }

    /// Values starting with `prefix` lie in `[prefix, successor(prefix))`.
    fn might_start_with(&self, prefix: &[u8]) -> bool {
        if self.max.is_some_and(|max| max < prefix) {
            return false;
        }
        !self
            .min
            .is_some_and(|min| min > prefix && !min.starts_with(prefix))
    }
}
