//! UNION, INTERSECT and EXCEPT over derived relations.

use lagodb_core::query_contract::OutputId;

use super::{ProjectExpr, QueryNode, QueryPlanError, RowEstimate};

/// SQL set operation semantics. The distinct operations compare rows as
/// `IS NOT DISTINCT FROM`, as PostgreSQL's set operations do, and emit each
/// distinct row once; `INTERSECT ALL` and `EXCEPT ALL` are not represented.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SetOperationKind {
    UnionAll,
    Union,
    Intersect,
    Except,
}

impl SetOperationKind {
    pub(crate) const fn wire_id(self) -> i32 {
        match self {
            Self::UnionAll => 1,
            Self::Union => 2,
            Self::Intersect => 3,
            Self::Except => 4,
        }
    }

    pub(crate) const fn from_wire_id(id: i32) -> Option<Self> {
        match id {
            1 => Some(Self::UnionAll),
            2 => Some(Self::Union),
            3 => Some(Self::Intersect),
            4 => Some(Self::Except),
            _ => None,
        }
    }

    /// Whether the operation emits each distinct row once.
    #[inline]
    pub const fn is_distinct(self) -> bool {
        !matches!(self, Self::UnionAll)
    }

    /// INTERSECT and EXCEPT combine exactly two inputs, left first; a UNION
    /// combines any number.
    #[inline]
    pub const fn is_binary(self) -> bool {
        matches!(self, Self::Intersect | Self::Except)
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::UnionAll => "UNION ALL",
            Self::Union => "UNION",
            Self::Intersect => "INTERSECT",
            Self::Except => "EXCEPT",
        }
    }
}

/// A set operation over inputs of equal column lists. Each input is the exit
/// projection of a derived relation or a nested set operation, whose outputs
/// are its columns in order; the node defines one output per column and
/// hides those of its inputs, as a derived relation's exit does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetOperationNode {
    kind: SetOperationKind,
    inputs: Box<[QueryNode]>,
    outputs: Box<[OutputId]>,
    estimated_rows: RowEstimate,
    estimated_width: i32,
}

impl SetOperationNode {
    pub fn try_new(
        kind: SetOperationKind,
        inputs: Box<[QueryNode]>,
        outputs: Box<[OutputId]>,
        estimated_rows: f64,
        estimated_width: i32,
    ) -> Result<Self, QueryPlanError> {
        let arity_holds = if kind.is_binary() {
            inputs.len() == 2
        } else {
            inputs.len() >= 2
        };
        if outputs.is_empty()
            || !arity_holds
            || inputs.iter().any(|input| {
                Self::input_columns(input)
                    .is_none_or(|columns| columns.len() != outputs.len())
            })
        {
            return Err(QueryPlanError::UnsupportedTopology);
        }
        Ok(Self {
            kind,
            inputs,
            outputs,
            estimated_rows: RowEstimate::try_new(estimated_rows)?,
            estimated_width,
        })
    }

    /// The outputs an input emits as its columns, in column order.
    pub fn input_columns(input: &QueryNode) -> Option<Box<[OutputId]>> {
        match input {
            QueryNode::Project(project) => Some(
                project
                    .expressions()
                    .iter()
                    .map(ProjectExpr::output)
                    .collect(),
            ),
            QueryNode::SetOperation(operation) => Some(operation.outputs.clone()),
            _ => None,
        }
    }

    #[inline]
    pub const fn kind(&self) -> SetOperationKind {
        self.kind
    }

    #[inline]
    pub fn inputs(&self) -> &[QueryNode] {
        &self.inputs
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
