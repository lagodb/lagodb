//! PostgreSQL equivalence-class rewrites for join keys hidden by SEMI/ANTI.
//!
//! Keys between relation-tree inputs are oriented here. An endpoint is a scan
//! column or an imported subquery's output; either, when hidden by a nested
//! SEMI/ANTI join, is replaced by a planner-proven equivalent of either kind.

use lagodb_core::expr::{ColumnRef, ExprType};
use lagodb_query::plan::{JoinKey, RelationValueRef};
use pgrx::{PgList, pg_sys};

use super::{RelationBinding, RelationNode, RelationTreePlanner};

impl RelationTreePlanner {
    /// Orient a key across the current children, replacing an endpoint that a
    /// nested SEMI/ANTI join has removed with a PostgreSQL-proven equivalent.
    pub(super) unsafe fn orient_join_key(
        &mut self,
        left: &RelationNode,
        right: &RelationNode,
        key: JoinKey,
    ) -> Option<JoinKey> {
        if let Some(oriented) = Self::orient_visible_key(left, right, key) {
            self.expressions.record_join_key(oriented).ok()?;
            return Some(oriented);
        }

        let (key_left, key_right) = (key.left(), key.right());
        let left_visible = Self::is_output_visible(left, right, key_left);
        let right_visible = Self::is_output_visible(left, right, key_right);
        if left_visible && right_visible {
            return None;
        }

        let left_equivalents = if left_visible {
            Vec::new()
        } else {
            unsafe { self.output_equivalents(left, right, key_left) }?
        };
        let right_equivalents = if right_visible {
            Vec::new()
        } else {
            unsafe { self.output_equivalents(left, right, key_right) }?
        };

        match (left_visible, right_visible) {
            (true, false) => right_equivalents.into_iter().find_map(|replacement| {
                self.orient_and_record(left, right, key_left, replacement, key)
            }),
            (false, true) => left_equivalents.into_iter().find_map(|replacement| {
                self.orient_and_record(left, right, replacement, key_right, key)
            }),
            (false, false) => {
                for replacement_left in left_equivalents {
                    for &replacement_right in &right_equivalents {
                        if let Some(oriented) = self.orient_and_record(
                            left,
                            right,
                            replacement_left,
                            replacement_right,
                            key,
                        ) {
                            return Some(oriented);
                        }
                    }
                }
                None
            }
            (true, true) => None,
        }
    }

    fn orient_and_record(
        &mut self,
        left: &RelationNode,
        right: &RelationNode,
        key_left: RelationValueRef,
        key_right: RelationValueRef,
        original: JoinKey,
    ) -> Option<JoinKey> {
        let candidate =
            JoinKey::try_new(key_left, key_right, original.operator()).ok()?;
        let oriented = Self::orient_visible_key(left, right, candidate)?;
        self.expressions.record_join_key(oriented).ok()?;
        Some(oriented)
    }

    fn orient_visible_key(
        left: &RelationNode,
        right: &RelationNode,
        key: JoinKey,
    ) -> Option<JoinKey> {
        let (key_left, key_right) = (key.left(), key.right());
        if left.emits_value(key_left) && right.emits_value(key_right) {
            return Some(key);
        }
        if left.emits_value(key_right) && right.emits_value(key_left) {
            return JoinKey::try_new(key_right, key_left, key.operator()).ok();
        }
        None
    }

    #[inline]
    fn is_output_visible(
        left: &RelationNode,
        right: &RelationNode,
        value: RelationValueRef,
    ) -> bool {
        left.emits_value(value) || right.emits_value(value)
    }

    /// Return the output-visible members of the equivalence class containing
    /// `pruned`. PostgreSQL creates these classes from merge/hash equality, so
    /// a replacement is a planner-proven semantic identity, not an inferred
    /// transitive equality owned by LagoDB.
    unsafe fn output_equivalents(
        &self,
        left: &RelationNode,
        right: &RelationNode,
        pruned: RelationValueRef,
    ) -> Option<Vec<RelationValueRef>> {
        let root = self.value_root(pruned)?;
        let equivalence_classes = unsafe {
            PgList::<pg_sys::EquivalenceClass>::from_pg((*root).eq_classes)
        };

        for equivalence_class in equivalence_classes.iter_ptr() {
            let members = unsafe {
                PgList::<pg_sys::EquivalenceMember>::from_pg(
                    (*equivalence_class).ec_members,
                )
            };
            let mut contains_pruned = false;
            let mut replacements = Vec::new();

            for member in members.iter_ptr() {
                let Some(value) =
                    (unsafe { self.member_value(root, (*member).em_expr.cast()) })
                else {
                    continue;
                };
                if Self::same_value(value, pruned) {
                    contains_pruned = true;
                    continue;
                }
                if Self::is_output_visible(left, right, value)
                    && !replacements.contains(&value)
                {
                    replacements.push(value);
                }
            }

            if contains_pruned {
                return (!replacements.is_empty()).then_some(replacements);
            }
        }
        None
    }

    /// The planner scope whose equivalence classes name `value`.
    fn value_root(
        &self,
        value: RelationValueRef,
    ) -> Option<*mut pg_sys::PlannerInfo> {
        match value {
            RelationValueRef::Column(column) => {
                self.scan_origin(column.scan).map(|origin| origin.root)
            }
            RelationValueRef::Output { output, .. } => {
                self.expressions.output_root(output)
            }
        }
    }

    /// The relation-tree value an equivalence member of `root` reads: a
    /// column of a scan, or a column of an imported subquery as its output.
    unsafe fn member_value(
        &self,
        root: *mut pg_sys::PlannerInfo,
        expression: *mut pg_sys::Node,
    ) -> Option<RelationValueRef> {
        let var = unsafe { Self::equivalence_member_var(expression) }?;
        let var_ref = unsafe { &*var };
        if var_ref.varlevelsup != 0 || var_ref.varattno <= 0 {
            return None;
        }
        match self.binding(root, var_ref.varno as pg_sys::Index)? {
            RelationBinding::Scan(binding) => {
                let value_type = ExprType {
                    type_oid: var_ref.vartype,
                    typmod: var_ref.vartypmod,
                    collation: var_ref.varcollid,
                };
                Some(RelationValueRef::Column(ColumnRef {
                    scan: binding.scan,
                    attno: var_ref.varattno,
                    declared_type: value_type,
                    value_type,
                }))
            }
            RelationBinding::Subquery(_)
            | RelationBinding::Append(_)
            | RelationBinding::Cte(_) => {
                unsafe { self.expressions.inspect_join_value(root, var.cast()) }.ok()
            }
        }
    }

    /// Whether two values read the same column or the same output, whatever
    /// type a key reads it in.
    fn same_value(left: RelationValueRef, right: RelationValueRef) -> bool {
        match (left, right) {
            (RelationValueRef::Column(left), RelationValueRef::Column(right)) => {
                left.scan == right.scan && left.attno == right.attno
            }
            (
                RelationValueRef::Output { output: left, .. },
                RelationValueRef::Output { output: right, .. },
            ) => left == right,
            _ => false,
        }
    }

    /// PostgreSQL may wrap an EC Var in binary relabels or a PlaceHolderVar.
    /// Only the underlying base-column identity participates in this rewrite.
    unsafe fn equivalence_member_var(
        mut node: *mut pg_sys::Node,
    ) -> Option<*mut pg_sys::Var> {
        while !node.is_null() {
            node = match unsafe { (*node).type_ } {
                pg_sys::NodeTag::T_RelabelType => unsafe {
                    (*node.cast::<pg_sys::RelabelType>()).arg.cast()
                },
                pg_sys::NodeTag::T_PlaceHolderVar => unsafe {
                    (*node.cast::<pg_sys::PlaceHolderVar>()).phexpr.cast()
                },
                pg_sys::NodeTag::T_Var => return Some(node.cast()),
                _ => return None,
            };
        }
        None
    }
}
