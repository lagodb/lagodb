//! Shared PostgreSQL relation-tree extraction for query offload.

mod class_admission;
mod consumed_plans;
mod costing;
mod cte;
mod eager_aggregate;
mod equivalence;
mod init_plan;
mod join_path;
mod node;
mod restriction;
mod selected_path;
mod set_operation;
mod shared_cte;
mod subplan;
mod subquery;
mod upper;

use std::cell::OnceCell;
use std::ptr;

use lagodb_core::expr::planning::PlanRelationResolver;
use lagodb_core::query_contract::ScanId;
use pgrx::pg_sys;

use super::candidate::{
    AppendRelation, CteRelation, DerivedQueryKind, ScannableRelation,
    SingleRelationCandidate, SubqueryRelation,
};
use super::expression::{ExpressionSourceCatalog, QueryExpressionPlanner};
use super::planner_info::PlannerInfoExt;
use consumed_plans::ConsumedPlans;
use cte::CteCatalog;
use node::RelationNode;
pub(super) use node::{MaterializedRelation, PlannedRelationInput};
use subplan::ScopeCorrelation;
pub(super) use upper::{PlannedUpperQuery, UpperSlot, UpperStage};

pub(super) struct PlannedRelationTree {
    input: PlannedRelationInput,
    expressions: QueryExpressionPlanner,
}

impl PlannedRelationTree {
    pub(super) fn contains_join(&self) -> bool {
        self.input.root.contains_join()
    }

    pub(super) fn into_parts(self) -> (PlannedRelationInput, QueryExpressionPlanner) {
        (self.input, self.expressions)
    }
}

/// One PostgreSQL PlannerInfo namespace. RTIs are dense inside this scope but
/// can repeat in another scope belonging to a lifted SubPlan or an imported
/// subquery.
struct PlannerRelationScope {
    root: *mut pg_sys::PlannerInfo,
    relations_by_rti: Box<[Option<RelationBinding>]>,
    /// The correlation of a correlated subquery scope read without it. Its
    /// relations' restrictions and join rows then differ from PostgreSQL's.
    correlation: Option<ScopeCorrelation>,
    /// Whether this level may receive a member of an ancestor's class as a
    /// clause that is no equality, found when first needed
    /// (`RelationTreePlanner::receives_folded_equalities`).
    receives_folded_equalities: OnceCell<bool>,
}

/// Origin needed for planner-scope-local equivalence-class inspection.
#[derive(Clone, Copy)]
struct ScanOrigin {
    root: *mut pg_sys::PlannerInfo,
}

/// Reconstructs PostgreSQL relation trees into the provider-neutral form used
/// by ordinary Join and Aggregate planning. ScanIds are global to the complete
/// tree; RTIs are resolved only together with their PlannerInfo scope.
pub(super) struct RelationTreePlanner {
    scopes: Vec<PlannerRelationScope>,
    scan_origins: Vec<ScanOrigin>,
    expressions: QueryExpressionPlanner,
    /// The first output identity the tree has not defined. Outputs a join
    /// or a window passes through must be disjoint, and an aggregate's keys
    /// name it in the fragment (`QueryFragment::eager_stage_keys`), so every
    /// node defining outputs numbers them from here.
    next_output: usize,
    ctes: CteCatalog,
    /// The plan id of each scalar InitPlan the tree computes for a HAVING,
    /// at the index of its ScalarId.
    init_plans: Vec<i32>,
    /// The SubPlans of the restrictions the tree lifted.
    consumed: ConsumedPlans,
}

/// The relation-tree input an RTI of a scope stands for. The members of an
/// appendrel are bound too: a pulled-up leaf as a scan, a pulled-up CTE
/// reference as a CTE relation, and a leaf subquery as a subquery relation,
/// so each shares the restriction and admission of its kind in FROM.
#[derive(Clone, Copy)]
pub(super) enum RelationBinding {
    Scan(ScanBinding),
    Subquery(SubqueryRelation),
    Append(AppendRelation),
    Cte(CteRelation),
}

/// A physical scan; ScanIds are allocated to these alone.
#[derive(Clone, Copy)]
pub(super) struct ScanBinding {
    pub(super) scan: ScanId,
    pub(super) relation: ScannableRelation,
}

impl RelationTreePlanner {
    pub(super) unsafe fn build_base(
        root: *mut pg_sys::PlannerInfo,
        relation: *mut pg_sys::RelOptInfo,
        rti: pg_sys::Index,
        allow_mark: bool,
    ) -> Option<PlannedRelationTree> {
        let mut planner = unsafe {
            Self::for_rtis(root, vec![rti], (*relation).relids, ptr::null_mut())
        }?;
        let relation_root =
            unsafe { planner.build_base_subtree(root, relation, rti, allow_mark) }?;
        planner.finish(relation_root)
    }

    /// A planner over the top level's final scan/join relation `input_rel`,
    /// and that relation's tree, which its upper stages read.
    unsafe fn for_upper_input(
        root: *mut pg_sys::PlannerInfo,
        input_rel: *mut pg_sys::RelOptInfo,
    ) -> Option<(Self, RelationNode)> {
        let planner = unsafe { &*root };
        let input = unsafe { &*input_rel };
        if !input.lateral_relids.is_null()
            || unsafe {
                !pg_sys::bms_equal(input.relids, planner.final_join_relids())
            }
        {
            return None;
        }
        let rtis = unsafe { Self::collect_base_relids(root, input.relids) }?;
        if unsafe { pg_sys::bms_num_members(planner.all_baserels) } as usize
            != rtis.len()
        {
            return None;
        }
        let mut planner =
            unsafe { Self::for_rtis(root, rtis, input.relids, ptr::null_mut()) }?;
        let relation_root = match input.reloptkind {
            pg_sys::RelOptKind::RELOPT_BASEREL => unsafe {
                planner.build_base_subtree(root, input_rel, input.relid, false)
            }?,
            pg_sys::RelOptKind::RELOPT_JOINREL => {
                unsafe { planner.build_selected_subtree(root, input_rel, false) }?
            }
            _ => return None,
        };
        Some((planner, relation_root))
    }

    unsafe fn for_rtis(
        root: *mut pg_sys::PlannerInfo,
        rtis: Vec<pg_sys::Index>,
        local_relids: *mut pg_sys::Bitmapset,
        runtime_outer_relids: *mut pg_sys::Bitmapset,
    ) -> Option<Self> {
        let mut mappings = Vec::with_capacity(rtis.len());
        let scope = unsafe {
            Self::build_scope(
                root,
                rtis,
                local_relids,
                runtime_outer_relids,
                0,
                &mut mappings,
            )
        }?;
        let scan_origins = mappings.iter().map(|_| ScanOrigin { root }).collect();
        let sources = ExpressionSourceCatalog::for_relations(
            root,
            &mappings,
            runtime_outer_relids,
        )?;
        let mut planner = Self {
            scopes: vec![scope],
            scan_origins,
            expressions: QueryExpressionPlanner::new(sources),
            next_output: 0,
            ctes: CteCatalog::default(),
            init_plans: Vec::new(),
            consumed: ConsumedPlans::default(),
        };
        unsafe { planner.register_uncorrelated_init_plans(root) };
        Some(planner)
    }

    /// Import `root`'s complete relation tree as a subtree of this tree: an
    /// uncorrelated subquery, or a correlated subquery read without
    /// its `correlation`.
    unsafe fn build_scope_subtree(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        correlation: Option<ScopeCorrelation>,
        allow_mark: bool,
    ) -> Option<RelationNode> {
        let relation = unsafe { Self::find_final_relation(root) }?;
        let rtis =
            unsafe { Self::collect_base_relids(root, (*root).final_join_relids()) }?;
        unsafe { self.add_scope(root, rtis, correlation) }?;
        unsafe { self.build_selected_subtree(root, relation, allow_mark) }
    }

    unsafe fn add_scope(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        rtis: Vec<pg_sys::Index>,
        correlation: Option<ScopeCorrelation>,
    ) -> Option<()> {
        if self.scopes.iter().any(|scope| scope.root == root) {
            return None;
        }
        let start = self.scan_origins.len();
        let mut mappings = Vec::with_capacity(rtis.len());
        let mut scope = unsafe {
            Self::build_scope(
                root,
                rtis,
                (*root).all_baserels,
                ptr::null_mut(),
                start,
                &mut mappings,
            )
        }?;
        self.expressions.add_source_relations(root, &mappings)?;
        if let Some(correlation) = &correlation {
            self.expressions
                .add_unset_parameters(correlation.parameters());
        }
        self.scan_origins
            .extend(mappings.iter().map(|_| ScanOrigin { root }));
        scope.correlation = correlation;
        self.scopes.push(scope);
        unsafe { self.register_uncorrelated_init_plans(root) };
        Some(())
    }

    unsafe fn build_scope(
        root: *mut pg_sys::PlannerInfo,
        rtis: Vec<pg_sys::Index>,
        local_relids: *mut pg_sys::Bitmapset,
        runtime_outer_relids: *mut pg_sys::Bitmapset,
        scan_start: usize,
        mappings: &mut Vec<(pg_sys::Index, ScanId)>,
    ) -> Option<PlannerRelationScope> {
        if unsafe { Self::plans_with_float_nan(root) } {
            return None;
        }
        let planner = unsafe { &*root };
        let mut relations_by_rti = vec![None; planner.simple_rel_array_size as usize];
        let mut next_scan = scan_start;
        for rti in rtis {
            let relation = unsafe { *planner.simple_rel_array.add(rti as usize) };
            let rte = unsafe { PlanRelationResolver::new(root).query_rte(rti) };
            if relation.is_null()
                || rte.is_null()
                || !unsafe {
                    SingleRelationCandidate::restrictions_are_safe(relation)
                }
            {
                return None;
            }
            let binding = match unsafe { (*rte).rtekind } {
                pg_sys::RTEKind::RTE_SUBQUERY if unsafe { (*rte).inh } => {
                    let append =
                        unsafe { AppendRelation::inspect(relation, rti, rte) }?;
                    for member in unsafe { planner.append_members(rti) }? {
                        if unsafe { pg_sys::is_dummy_rel(member.relation) } {
                            continue;
                        }
                        let member_rte = unsafe {
                            PlanRelationResolver::new(root).query_rte(member.relid)
                        };
                        if member_rte.is_null()
                            || !unsafe {
                                SingleRelationCandidate::restrictions_are_safe(
                                    member.relation,
                                )
                            }
                        {
                            return None;
                        }
                        let binding = match unsafe { (*member_rte).rtekind } {
                            pg_sys::RTEKind::RTE_SUBQUERY => {
                                RelationBinding::Subquery(unsafe {
                                    SubqueryRelation::inspect_append_member(
                                        member.relation,
                                        member.relid,
                                        member_rte,
                                    )
                                }?)
                            }
                            pg_sys::RTEKind::RTE_CTE => {
                                RelationBinding::Cte(unsafe {
                                    CteRelation::inspect_append_member(
                                        root,
                                        member.relation,
                                        member.relid,
                                        member_rte,
                                    )
                                }?)
                            }
                            _ => {
                                let relation = unsafe {
                                    ScannableRelation::inspect_append_member(
                                        member.relation,
                                        member.relid,
                                        member_rte,
                                        local_relids,
                                    )
                                }?;
                                Self::bind_scan(relation, &mut next_scan, mappings)?
                            }
                        };
                        relations_by_rti[member.relid as usize] = Some(binding);
                    }
                    RelationBinding::Append(append)
                }
                pg_sys::RTEKind::RTE_SUBQUERY => RelationBinding::Subquery(unsafe {
                    SubqueryRelation::inspect(relation, rti, rte)
                }?),
                pg_sys::RTEKind::RTE_CTE => RelationBinding::Cte(unsafe {
                    CteRelation::inspect(root, relation, rti, rte)
                }?),
                _ => {
                    let relation = unsafe {
                        ScannableRelation::inspect(
                            relation,
                            rti,
                            rte,
                            local_relids,
                            runtime_outer_relids,
                        )
                    }?;
                    Self::bind_scan(relation, &mut next_scan, mappings)?
                }
            };
            relations_by_rti[rti as usize] = Some(binding);
        }
        Some(PlannerRelationScope {
            root,
            relations_by_rti: relations_by_rti.into_boxed_slice(),
            correlation: None,
            receives_folded_equalities: OnceCell::new(),
        })
    }

    /// Allocate the next ScanId of a scope to `relation`.
    fn bind_scan(
        relation: ScannableRelation,
        next_scan: &mut usize,
        mappings: &mut Vec<(pg_sys::Index, ScanId)>,
    ) -> Option<RelationBinding> {
        let scan = ScanId::from_index(*next_scan);
        *next_scan = next_scan.checked_add(1)?;
        mappings.push((relation.range_table_index, scan));
        Some(RelationBinding::Scan(ScanBinding { scan, relation }))
    }

    /// The planned tree over `root`, with the InitPlans PostgreSQL still
    /// computes for the levels the CustomScan omits
    /// (`postgres_init_plans`).
    fn finish(mut self, root: RelationNode) -> Option<PlannedRelationTree> {
        // A CTE PostgreSQL still reads would be computed twice (`cte`).
        if !self.absorbs_every_cte() {
            return None;
        }
        unsafe {
            self.ctes.restrict_shared(
                &root,
                &mut self.scan_origins,
                &mut self.expressions,
            );
        }
        let consumed_plans = self.take_consumed_plans();
        let postgres_init_plans =
            unsafe { self.postgres_init_plans(&consumed_plans) }?;
        let computed_plans = self.computed_plans();
        Some(PlannedRelationTree {
            input: PlannedRelationInput {
                root,
                scan_count: self.scan_origins.len(),
                ctes: self.ctes.into_definitions(),
                consumed_plans,
                postgres_init_plans,
                computed_plans,
            },
            expressions: self.expressions,
        })
    }

    fn scope(&self, root: *mut pg_sys::PlannerInfo) -> Option<&PlannerRelationScope> {
        self.scopes.iter().find(|scope| scope.root == root)
    }

    fn scope_mut(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
    ) -> Option<&mut PlannerRelationScope> {
        self.scopes.iter_mut().find(|scope| scope.root == root)
    }

    /// Whether `root`'s scope is read without a correlation, so that its
    /// relation estimates are not PostgreSQL's.
    fn is_decorrelated(&self, root: *mut pg_sys::PlannerInfo) -> bool {
        self.scope(root)
            .is_some_and(|scope| scope.correlation.is_some())
    }

    /// Whether `root`'s level is read without a correlation, its own or an
    /// enclosing level's. The equalities taken out leave their Params with
    /// no setter, while any level below may still read one: a Var of an
    /// outer query becomes a Param of that query's level wherever it is
    /// read below it (`replace_outer_var`), in an InitPlan as well.
    fn reads_removed_correlation(&self, root: *mut pg_sys::PlannerInfo) -> bool {
        let mut level = root;
        while !level.is_null() {
            if self.is_decorrelated(level) {
                return true;
            }
            level = unsafe { (*level).parent_root };
        }
        false
    }

    fn binding(
        &self,
        root: *mut pg_sys::PlannerInfo,
        rti: pg_sys::Index,
    ) -> Option<RelationBinding> {
        self.scope(root)?
            .relations_by_rti
            .get(rti as usize)
            .copied()
            .flatten()
    }

    fn scan_binding(
        &self,
        root: *mut pg_sys::PlannerInfo,
        rti: pg_sys::Index,
    ) -> Option<ScanBinding> {
        match self.binding(root, rti)? {
            RelationBinding::Scan(binding) => Some(binding),
            RelationBinding::Subquery(_)
            | RelationBinding::Append(_)
            | RelationBinding::Cte(_) => None,
        }
    }

    fn scan_origin(&self, scan: ScanId) -> Option<ScanOrigin> {
        self.scan_origins.get(scan.index()).copied()
    }

    unsafe fn build_base_subtree(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        relation: *mut pg_sys::RelOptInfo,
        rti: pg_sys::Index,
        allow_mark: bool,
    ) -> Option<RelationNode> {
        match self.binding(root, rti)? {
            RelationBinding::Scan(binding) => {
                if binding.relation.input_rel != relation {
                    return None;
                }
                unsafe { self.build_scan_in_scope(root, binding, allow_mark) }
            }
            RelationBinding::Subquery(subquery) => {
                if subquery.input_rel != relation {
                    return None;
                }
                let node = match subquery.kind {
                    DerivedQueryKind::Query => unsafe {
                        self.build_upper_subquery(root, subquery, allow_mark)
                    },
                    DerivedQueryKind::SetOperation => unsafe {
                        self.build_set_operation_subquery(root, subquery)
                    },
                }?;
                unsafe {
                    self.restrict_relation(root, subquery.input_rel, node, allow_mark)
                }
            }
            RelationBinding::Append(append) => {
                if append.input_rel != relation {
                    return None;
                }
                unsafe { self.build_append_relation(root, append, allow_mark) }
            }
            RelationBinding::Cte(cte) => {
                if cte.input_rel != relation {
                    return None;
                }
                let node = unsafe { self.build_cte_reference(root, cte) }?;
                unsafe {
                    self.restrict_relation(root, cte.input_rel, node, allow_mark)
                }
            }
        }
    }
}
