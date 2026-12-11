//! Common table expressions computed once and read by every reference.

use lagodb_core::query_contract::{CteId, OutputId, RelationInstanceId};

use super::{QueryFragment, QueryNode, QueryPlanError, RowEstimate};

/// The body of one CTE: a derived relation whose outputs, in column order,
/// are the CTE's columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CteDefinition {
    body: QueryNode,
    outputs: Box<[OutputId]>,
    estimated_rows: RowEstimate,
    estimated_width: i32,
}

impl CteDefinition {
    pub fn try_new(
        body: QueryNode,
        outputs: Box<[OutputId]>,
        estimated_rows: f64,
        estimated_width: i32,
    ) -> Result<Self, QueryPlanError> {
        if outputs.is_empty() {
            return Err(QueryPlanError::UnsupportedTopology);
        }
        Ok(Self {
            body,
            outputs,
            estimated_rows: RowEstimate::try_new(estimated_rows)?,
            estimated_width,
        })
    }

    #[inline]
    pub fn body(&self) -> &QueryNode {
        &self.body
    }

    #[inline]
    pub fn outputs(&self) -> &[OutputId] {
        &self.outputs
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

/// CTEs computed once before the relation `input` that reads them. The
/// definition at position `i` is CTE `i`; its body may read only the CTEs
/// before it. The node emits `input`'s outputs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CteNode {
    definitions: Box<[CteDefinition]>,
    input: Box<QueryNode>,
}

impl CteNode {
    pub fn try_new(
        definitions: Box<[CteDefinition]>,
        input: QueryNode,
    ) -> Result<Self, QueryPlanError> {
        if definitions.is_empty() {
            return Err(QueryPlanError::UnsupportedTopology);
        }
        Ok(Self {
            definitions,
            input: Box::new(input),
        })
    }

    #[inline]
    pub fn definitions(&self) -> &[CteDefinition] {
        &self.definitions
    }

    #[inline]
    pub fn input(&self) -> &QueryNode {
        &self.input
    }

    pub(super) fn into_parts(self) -> (Box<[CteDefinition]>, QueryNode) {
        (self.definitions, *self.input)
    }

    pub(super) fn from_parts(
        definitions: Box<[CteDefinition]>,
        input: QueryNode,
    ) -> Self {
        Self {
            definitions,
            input: Box::new(input),
        }
    }
}

/// One reference to a CTE: its rows, with one new output per CTE column in
/// column order. Each reference is a distinct relation instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CteScanNode {
    cte: CteId,
    instance: RelationInstanceId,
    outputs: Box<[OutputId]>,
    estimated_rows: RowEstimate,
    estimated_width: i32,
}

impl CteScanNode {
    pub fn try_new(
        cte: CteId,
        instance: RelationInstanceId,
        outputs: Box<[OutputId]>,
        estimated_rows: f64,
        estimated_width: i32,
    ) -> Result<Self, QueryPlanError> {
        Ok(Self {
            cte,
            instance,
            outputs,
            estimated_rows: RowEstimate::try_new(estimated_rows)?,
            estimated_width,
        })
    }

    #[inline]
    pub const fn cte(&self) -> CteId {
        self.cte
    }

    #[inline]
    pub const fn instance(&self) -> RelationInstanceId {
        self.instance
    }

    #[inline]
    pub fn outputs(&self) -> &[OutputId] {
        &self.outputs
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
    /// The CTEs the fragment computes once for their readers, by CteId.
    pub fn cte_definitions(&self) -> &[CteDefinition] {
        self.cte_node().map_or(&[], CteNode::definitions)
    }

    /// The fragment's Cte node, over its whole relation tree.
    pub(crate) fn cte_node(&self) -> Option<&CteNode> {
        match self.relation_root()? {
            QueryNode::Cte(cte) => Some(cte),
            _ => None,
        }
    }
}
