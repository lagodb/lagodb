//! The standard PostgreSQL join path a child JOINREL is reconstructed from.
//!
//! The relation tree keeps PostgreSQL's logical join split, not its physical
//! algorithm, so any standard path whose restrictions can be recovered
//! completely is a valid source. Of a hash join it also keeps which input
//! PostgreSQL hashes. Right-oriented and unique-ified physical
//! alternatives are normalized here to the IR's left-oriented semantics.

use std::ptr;

use lagodb_query::plan::{HashBuildEstimate, JoinType};
use pgrx::pg_sys;

/// How many times the bytes of the probe input the build input PostgreSQL chose
/// may take for the engine to build it too.
///
/// PostgreSQL's choice weighs what bytes alone do not show: rows that share a
/// key make a build input expensive to probe, and a probe input that few
/// matches pass costs little whatever its size (`final_cost_hashjoin`). A build
/// input far larger than the other one costs the engine more than that saves,
/// as its hash table outgrows the cache and publishes its keys to the other
/// input's scan late. PrestoSQL's `SIZE_DIFFERENCE_THRESHOLD`, which flips a
/// join only for a side this much smaller, has the same value.
const MAX_BUILD_SIZE_RATIO: f64 = 8.0;

/// One join level read from a selected standard JoinPath.
pub(super) struct SelectedJoinPath {
    pub(super) left: *mut pg_sys::RelOptInfo,
    pub(super) right: *mut pg_sys::RelOptInfo,
    pub(super) join_type: JoinType,
    pub(super) restrictions: *mut pg_sys::List,
    /// Join clauses enforced inside the physical inner path's parameterized
    /// scan. `create_nestloop_path` removes them from `restrictions`
    /// (pathnode.c), so the level owns both lists.
    pub(super) parameterized: *mut pg_sys::List,
    /// Whether the engine should build `right`, which PostgreSQL hashes, even
    /// where it is the larger input.
    pub(super) prefers_right_build: bool,
}

impl SelectedJoinPath {
    /// The cheapest reconstructible standard join path of `relation`.
    ///
    /// # Safety
    ///
    /// `relation` must be a live JOINREL of the current planning callback.
    pub(super) unsafe fn select(relation: *mut pg_sys::RelOptInfo) -> Option<Self> {
        let path = unsafe { Self::cheapest_reconstructible(relation) }?;
        unsafe { Self::normalize(&*path.cast::<pg_sys::JoinPath>()) }
    }

    /// Map the physical join to the IR's left-oriented join.
    ///
    /// PostgreSQL implements a semijoin also as an inner join over a
    /// unique-ified RHS (JOIN_UNIQUE_INNER/OUTER, joinpath.c), which leaves
    /// JOIN_INNER on the JoinPath and a UniquePath on the RHS child. The RHS
    /// columns are invisible above the semijoin, so the level is the semijoin
    /// of the other input with the RHS relation.
    unsafe fn normalize(join_path: &pg_sys::JoinPath) -> Option<Self> {
        let outer = join_path.outerjoinpath;
        let inner = join_path.innerjoinpath;
        let (left, right, join_type) = match join_path.jointype {
            #[cfg(feature = "pg18")]
            pg_sys::JoinType::JOIN_RIGHT_SEMI => (inner, outer, JoinType::LeftSemi),
            #[cfg(any(feature = "pg16", feature = "pg17", feature = "pg18"))]
            pg_sys::JoinType::JOIN_RIGHT_ANTI => (inner, outer, JoinType::LeftAnti),
            pg_sys::JoinType::JOIN_INNER if unsafe { Self::is_unique(inner) } => {
                (outer, inner, JoinType::LeftSemi)
            }
            pg_sys::JoinType::JOIN_INNER if unsafe { Self::is_unique(outer) } => {
                (inner, outer, JoinType::LeftSemi)
            }
            join_type => (outer, inner, Self::join_type(join_type)?),
        };
        // The physical inner path, whatever the logical orientation: it is
        // the one whose parameterization removed join clauses.
        let parameter_info = unsafe { (*inner).param_info };
        let parameterized = if parameter_info.is_null() {
            ptr::null_mut()
        } else {
            unsafe { (*parameter_info).ppi_clauses }
        };
        Some(Self {
            left: unsafe { (*left).parent },
            right: unsafe { (*right).parent },
            join_type,
            restrictions: join_path.joinrestrictinfo,
            parameterized,
            prefers_right_build: unsafe {
                Self::prefers_right_build(join_path, join_type)
            },
        })
    }

    /// Whether `join_path`, a `join_type` join, hashes an input that fits
    /// `hash_mem` and is not far larger than the other one. PostgreSQL hashes
    /// the inner path, which is the right input of these join types.
    ///
    /// PostgreSQL may accept batches to avoid probing long bucket chains. A
    /// build that outgrows `hash_mem` makes the engine write and read back both
    /// inputs, which building the smaller input avoids or reduces.
    ///
    /// A semijoin or antijoin is left to the engine: PostgreSQL hashes the
    /// preserved input only since version 18 for the one and 16 for the other,
    /// so before that its path is no choice between the inputs.
    unsafe fn prefers_right_build(
        join_path: &pg_sys::JoinPath,
        join_type: JoinType,
    ) -> bool {
        if join_path.path.type_ != pg_sys::NodeTag::T_HashPath
            || !matches!(
                join_type,
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
            )
        {
            return false;
        }
        // The rows of the relation, not of the path, which under a Gather are
        // one worker's. For the same reason the build is sized here instead of
        // reading the path's `num_batches`, for which a Parallel Hash combines
        // the `hash_mem` of all workers.
        let size = |path: *mut pg_sys::Path| unsafe {
            HashBuildEstimate::new(
                (*(*path).parent).rows,
                (*(*path).pathtarget).width,
            )
        };
        let build = size(join_path.innerjoinpath);
        let probe = size(join_path.outerjoinpath);
        build.byte_size() <= MAX_BUILD_SIZE_RATIO * probe.byte_size()
            && build.fits_hash_memory()
    }

    fn join_type(join_type: pg_sys::JoinType::Type) -> Option<JoinType> {
        match join_type {
            pg_sys::JoinType::JOIN_INNER => Some(JoinType::Inner),
            pg_sys::JoinType::JOIN_LEFT => Some(JoinType::Left),
            pg_sys::JoinType::JOIN_RIGHT => Some(JoinType::Right),
            pg_sys::JoinType::JOIN_FULL => Some(JoinType::Full),
            pg_sys::JoinType::JOIN_SEMI => Some(JoinType::LeftSemi),
            pg_sys::JoinType::JOIN_ANTI => Some(JoinType::LeftAnti),
            // Right-oriented physical alternatives are normalized before
            // reaching this logical mapping.
            _ => None,
        }
    }

    unsafe fn cheapest_reconstructible(
        relation: *mut pg_sys::RelOptInfo,
    ) -> Option<*mut pg_sys::Path> {
        let paths = unsafe { (*relation).pathlist };
        let count = unsafe { pg_sys::list_length(paths) };
        let mut selected_candidate: *mut pg_sys::Path = ptr::null_mut();
        let mut selected_join: *mut pg_sys::Path = ptr::null_mut();
        for index in 0..count {
            let candidate =
                unsafe { pg_sys::list_nth(paths, index) }.cast::<pg_sys::Path>();
            if candidate.is_null() {
                continue;
            }
            let Some(join) = (unsafe { Self::unwrap_path(candidate) }) else {
                continue;
            };
            let parameter_info = unsafe { (*join).param_info };
            let required_outer = if parameter_info.is_null() {
                ptr::null_mut()
            } else {
                unsafe { (*parameter_info).ppi_req_outer }
            };
            if !unsafe {
                pg_sys::bms_equal(required_outer, (*relation).lateral_relids)
            } || !matches!(
                unsafe { (*join).type_ },
                pg_sys::NodeTag::T_NestPath
                    | pg_sys::NodeTag::T_MergePath
                    | pg_sys::NodeTag::T_HashPath
            ) || !unsafe {
                Self::inner_is_reconstructible(&*join.cast::<pg_sys::JoinPath>())
            } {
                continue;
            }
            if selected_candidate.is_null()
                || unsafe {
                    pg_sys::compare_path_costs(
                        candidate,
                        selected_candidate,
                        pg_sys::CostSelector::TOTAL_COST,
                    ) < 0
                }
            {
                selected_candidate = candidate;
                selected_join = join;
            }
        }
        (!selected_join.is_null()).then_some(selected_join)
    }

    /// A parameterized JOINREL inner path keeps no clause list
    /// (`get_joinrel_parampathinfo` leaves `ppi_clauses` NIL, relnode.c), and
    /// the child is rebuilt from its own unparameterized path, so the clauses
    /// it enforced could not be recovered. A parameterized base relation
    /// lists them in `ppi_clauses`.
    unsafe fn inner_is_reconstructible(join_path: &pg_sys::JoinPath) -> bool {
        let inner = join_path.innerjoinpath;
        unsafe {
            (*inner).param_info.is_null()
                || (*(*inner).parent).reloptkind == pg_sys::RelOptKind::RELOPT_BASEREL
        }
    }

    /// Whether `path` is a UniquePath under the wrappers a join input may
    /// carry.
    unsafe fn is_unique(mut path: *mut pg_sys::Path) -> bool {
        loop {
            path = match unsafe { (*path).type_ } {
                pg_sys::NodeTag::T_MaterialPath => unsafe {
                    (*path.cast::<pg_sys::MaterialPath>()).subpath
                },
                pg_sys::NodeTag::T_MemoizePath => unsafe {
                    (*path.cast::<pg_sys::MemoizePath>()).subpath
                },
                pg_sys::NodeTag::T_ProjectionPath => unsafe {
                    (*path.cast::<pg_sys::ProjectionPath>()).subpath
                },
                tag => return tag == pg_sys::NodeTag::T_UniquePath,
            };
        }
    }

    unsafe fn unwrap_path(mut path: *mut pg_sys::Path) -> Option<*mut pg_sys::Path> {
        loop {
            if path.is_null() {
                return None;
            }
            path = match unsafe { (*path).type_ } {
                pg_sys::NodeTag::T_GatherPath => unsafe {
                    (*path.cast::<pg_sys::GatherPath>()).subpath
                },
                pg_sys::NodeTag::T_GatherMergePath => unsafe {
                    (*path.cast::<pg_sys::GatherMergePath>()).subpath
                },
                pg_sys::NodeTag::T_SortPath => unsafe {
                    (*path.cast::<pg_sys::SortPath>()).subpath
                },
                pg_sys::NodeTag::T_MaterialPath => unsafe {
                    (*path.cast::<pg_sys::MaterialPath>()).subpath
                },
                pg_sys::NodeTag::T_ProjectionPath => unsafe {
                    (*path.cast::<pg_sys::ProjectionPath>()).subpath
                },
                _ => return Some(path),
            };
        }
    }
}
