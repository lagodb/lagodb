//! Structural validation of a query fragment's operator tree.
//!
//! A fragment is its output shaping over one relation tree:
//!
//! ```text
//! fragment := Limit? Sort? Project(Cte(relation+, relation) | relation)
//! relation := Scan | CteScan | Filter(relation) | Join(relation, relation)
//!           | Aggregate(relation) | Project(relation) | Window(relation)
//!           | SetOperation(relation+)
//! ```
//!
//! Each node checks only its own contract with its inputs. An Aggregate is
//! a query level's grouping or DISTINCT stage or a decorrelated scalar
//! subquery, a Project the exit of a derived relation, and a set operation
//! reads each input's columns by position, so an input must name them in
//! order (`SetOperationNode::input_columns`). Each of them defines its own
//! outputs and hides those of its inputs, so outputs are scoped by the node
//! defining them; a join and a window emit their inputs' outputs beside
//! their own, which must therefore be disjoint. Sort and Limit order and
//! cut the fragment's output only. The fragment's
//! CTEs are one Cte node over its whole relation tree, so every CteScan is
//! in its scope; each definition's body may read only the CTEs before it,
//! and each CteScan defines one new output per column of its CTE.
//! Expression types are validated separately (`PlanExpressionValidator`).

use std::mem;

use lagodb_core::query_contract::OutputId;

use super::{ProjectExpr, QueryFragment, QueryNode, QueryPlanError, WindowCall};

/// The scans a fragment references, each exactly once, and its CTEs.
struct FragmentTopology {
    used_scans: Vec<bool>,
    output_count: usize,
    /// The column count of each CTE defined so far.
    cte_widths: Vec<usize>,
    /// The relation instances CteScans have taken.
    used_instances: Vec<bool>,
}

impl QueryFragment {
    pub(crate) fn validate(
        &self,
        scan_count: usize,
        output_count: usize,
    ) -> Result<(), QueryPlanError> {
        let project = self
            .output_project()
            .ok_or(QueryPlanError::RootNotProjection)?;
        let mut topology = FragmentTopology {
            used_scans: vec![false; scan_count],
            output_count,
            cte_widths: Vec::new(),
            used_instances: Vec::new(),
        };
        match project.input() {
            QueryNode::Cte(cte) => {
                for definition in cte.definitions() {
                    let emitted = topology.relation(definition.body())?;
                    if !definition.outputs().iter().all(|output| {
                        emitted.get(output.index()).copied() == Some(true)
                    }) {
                        return Err(QueryPlanError::UnsupportedTopology);
                    }
                    topology.cte_widths.push(definition.outputs().len());
                }
                topology.relation(cte.input())?;
            }
            relation => {
                topology.relation(relation)?;
            }
        }
        topology.define(project.expressions().iter().map(ProjectExpr::output))?;
        if let Some(index) = topology.used_scans.iter().position(|used| !used) {
            return Err(QueryPlanError::UnusedScan { index });
        }
        Ok(())
    }
}

impl FragmentTopology {
    /// Validate a relation tree, returning the outputs it emits.
    fn relation(&mut self, node: &QueryNode) -> Result<Vec<bool>, QueryPlanError> {
        match node {
            QueryNode::Scan(scan) => {
                let index = scan.scan().index();
                let used = self
                    .used_scans
                    .get_mut(index)
                    .ok_or(QueryPlanError::ScanOutOfBounds { index })?;
                if *used {
                    return Err(QueryPlanError::DuplicateScanReference { index });
                }
                *used = true;
                Ok(vec![false; self.output_count])
            }
            QueryNode::Filter(filter) => self.relation(filter.input()),
            QueryNode::Join(join) => {
                let mut outputs = self.relation(join.left())?;
                let right = self.relation(join.right())?;
                let mark = self.define(join.mark_output().into_iter())?;
                for other in [right, mark] {
                    for (index, (defined, other)) in
                        outputs.iter_mut().zip(other).enumerate()
                    {
                        if *defined && other {
                            return Err(QueryPlanError::DuplicateOutput { index });
                        }
                        *defined |= other;
                    }
                }
                Ok(outputs)
            }
            QueryNode::Aggregate(aggregate) => {
                self.relation(aggregate.input())?;
                self.define(aggregate.outputs())
            }
            QueryNode::Project(project) => {
                self.relation(project.input())?;
                self.define(project.expressions().iter().map(ProjectExpr::output))
            }
            // A window emits its input's outputs and its own.
            QueryNode::Window(window) => {
                let mut outputs = self.relation(window.input())?;
                let own =
                    self.define(window.calls().iter().map(WindowCall::output))?;
                for (index, (defined, own)) in outputs.iter_mut().zip(own).enumerate()
                {
                    if *defined && own {
                        return Err(QueryPlanError::DuplicateOutput { index });
                    }
                    *defined |= own;
                }
                Ok(outputs)
            }
            // `SetOperationNode::try_new` admits only inputs with columns.
            QueryNode::SetOperation(operation) => {
                for input in operation.inputs() {
                    self.relation(input)?;
                }
                self.define(operation.outputs().iter().copied())
            }
            QueryNode::CteScan(scan) => {
                if self.cte_widths.get(scan.cte().index())
                    != Some(&scan.outputs().len())
                {
                    return Err(QueryPlanError::UnsupportedTopology);
                }
                let instance = scan.instance().index();
                if self.used_instances.len() <= instance {
                    self.used_instances.resize(instance + 1, false);
                }
                if mem::replace(&mut self.used_instances[instance], true) {
                    return Err(QueryPlanError::UnsupportedTopology);
                }
                self.define(scan.outputs().iter().copied())
            }
            QueryNode::Cte(_) | QueryNode::Sort(_) | QueryNode::Limit(_) => {
                Err(QueryPlanError::UnsupportedTopology)
            }
        }
    }

    /// The outputs one node defines, each at most once.
    fn define(
        &self,
        outputs: impl Iterator<Item = OutputId>,
    ) -> Result<Vec<bool>, QueryPlanError> {
        let mut defined = vec![false; self.output_count];
        for output in outputs {
            let index = output.index();
            let slot = defined
                .get_mut(index)
                .ok_or(QueryPlanError::OutputOutOfBounds { index })?;
            if *slot {
                return Err(QueryPlanError::DuplicateOutput { index });
            }
            *slot = true;
        }
        Ok(defined)
    }
}
