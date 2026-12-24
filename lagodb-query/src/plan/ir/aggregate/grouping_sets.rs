//! Grouping sets of an aggregate and the `GROUPING` calls reading them.

use lagodb_core::expr::ExprType;
use lagodb_core::query_contract::OutputId;
use pgrx::pg_sys;

use super::super::QueryPlanError;
use super::AggCall;

/// PostgreSQL's limit on `GROUPING` arguments, whose result is an int4
/// bitmask (`transformGroupingFunc`, parse_agg.c).
const MAX_GROUPING_ARGUMENTS: usize = 31;

/// DataFusion's limit on the bits of its `__grouping_id`: one per grouping
/// expression and those numbering a repeated set (`group_id_array`).
const MAX_GROUPING_ID_BITS: usize = 64;

/// A `GROUPING(e1, ..., en)` call: bit `n - 1 - i` of its int4 result is set
/// when `ei` is not grouped in the row's grouping set, so the last argument
/// is the low bit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupingCall {
    groups: Box<[u16]>,
    output: OutputId,
}

impl GroupingCall {
    /// `groups` are the arguments' indexes among the aggregate's grouping
    /// expressions, in argument order.
    pub fn try_new(
        groups: Box<[u16]>,
        output: OutputId,
    ) -> Result<Self, QueryPlanError> {
        if groups.is_empty() || groups.len() > MAX_GROUPING_ARGUMENTS {
            return Err(QueryPlanError::UnsupportedAggregate);
        }
        Ok(Self { groups, output })
    }

    /// PostgreSQL's type of every call, a non-NULL int4.
    pub const fn result_type() -> ExprType {
        ExprType {
            type_oid: pg_sys::INT4OID,
            typmod: -1,
            collation: pg_sys::InvalidOid,
        }
    }

    #[inline]
    pub fn groups(&self) -> &[u16] {
        &self.groups
    }

    #[inline]
    pub const fn output(&self) -> OutputId {
        self.output
    }
}

/// The grouping sets an aggregate groups its input by, each a set of its
/// grouping expressions by index, as PostgreSQL expands them
/// (`expand_grouping_sets`): one output row per group of each set, the
/// expressions outside the set NULL in it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupingSets {
    sets: Box<[Box<[u16]>]>,
    calls: Box<[GroupingCall]>,
    group_count: usize,
}

impl GroupingSets {
    /// `sets` index `group_count` grouping expressions, each set in
    /// increasing order; `calls` read them.
    pub fn try_new(
        sets: Box<[Box<[u16]>]>,
        calls: Box<[GroupingCall]>,
        group_count: usize,
    ) -> Result<Self, QueryPlanError> {
        let in_range = |index: &u16| usize::from(*index) < group_count;
        if sets.is_empty()
            || sets.iter().any(|set| {
                !set.iter().all(in_range)
                    || set.windows(2).any(|pair| pair[0] >= pair[1])
            })
            || calls.iter().any(|call| !call.groups().iter().all(in_range))
        {
            return Err(QueryPlanError::UnsupportedAggregate);
        }
        // A call shifts each argument's bit to its position within the
        // `__grouping_id` width, which wraps past it.
        let id_width = Self::grouping_id_width(&sets, group_count)
            .ok_or(QueryPlanError::UnsupportedAggregate)?;
        if calls.iter().any(|call| call.groups().len() > id_width) {
            return Err(QueryPlanError::UnsupportedAggregate);
        }
        Ok(Self {
            sets,
            calls,
            group_count,
        })
    }

    /// The width of DataFusion's `__grouping_id`
    /// (`Aggregate::grouping_id_type`): the narrowest unsigned integer
    /// holding a bit per grouping expression and the ordinal of the most
    /// repeated set. `None` beyond 64 bits, which DataFusion rejects.
    fn grouping_id_width(sets: &[Box<[u16]>], group_count: usize) -> Option<usize> {
        let max_ordinal = sets
            .iter()
            .map(|set| sets.iter().filter(|other| *other == set).count())
            .max()
            .unwrap_or(1)
            - 1;
        let bits = group_count + (usize::BITS - max_ordinal.leading_zeros()) as usize;
        [8, 16, 32, MAX_GROUPING_ID_BITS]
            .into_iter()
            .find(|&width| bits <= width)
    }

    /// The number of grouping expressions the sets index.
    #[inline]
    pub const fn group_count(&self) -> usize {
        self.group_count
    }

    #[inline]
    pub fn sets(&self) -> &[Box<[u16]>] {
        &self.sets
    }

    #[inline]
    pub fn calls(&self) -> &[GroupingCall] {
        &self.calls
    }

    /// How the engine computes the sets of an aggregate with `aggregates` from
    /// each other, or `None` when each set groups the node's input itself.
    pub fn cascade(&self, aggregates: &[AggCall]) -> Option<GroupingCascade> {
        if aggregates.is_empty() || !aggregates.iter().all(AggCall::state_is_result) {
            return None;
        }
        let sets = self
            .sets
            .iter()
            .map(|set| set.iter().fold(0, |keys, &index| keys | (1_u64 << index)))
            .collect::<Vec<_>>();
        GroupingCascade::try_new(&sets, self.group_count)
    }

    /// Whether grouping expression `group` is NULL in the rows of a set
    /// without it.
    pub fn nulls_group(&self, group: usize) -> bool {
        self.sets
            .iter()
            .any(|set| !set.iter().any(|index| usize::from(*index) == group))
    }
}

/// The most sets that may combine the groups of one set.
///
/// The sets reading one set are grouped at the same time, each by an aggregate
/// with a memory reservation of its own. This conservative heuristic keeps a
/// long list of `GROUPING SETS` from starting an aggregate for every set at
/// once. It bounds neither the aggregates alive in the whole cascade nor their
/// memory, which the task's memory pool limits. A `ROLLUP` has one reader per
/// set and a `CUBE` of `n` keys at most `n`, so a `CUBE` of eight keys is over
/// the limit.
const MAX_SET_READERS: usize = 7;

/// Which grouping set each other set of an aggregate is computed from.
///
/// The groups of a set are unions of the groups of any set holding all of its
/// keys, so an aggregate whose partial states combine needs to read its input
/// once, for the finest set: every other set combines the states of a finer
/// one, as ClickHouse computes `ROLLUP` and `CUBE` (`RollupTransform`).
///
/// Planning prices the aggregate by this and execution runs it, so both derive
/// it here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupingCascade {
    sources: Box<[Option<usize>]>,
    /// How many sets combine the groups of the set most of them read.
    most_readers: usize,
}

impl GroupingCascade {
    /// The cascade over `sets`, bit `i` of each set for key `i` of
    /// `group_count`. `None` without a coarser set, for repeated sets, when no
    /// set holds every key, or when more than [`MAX_SET_READERS`] sets would
    /// combine one set's groups.
    pub fn try_new(sets: &[u64], group_count: usize) -> Option<Self> {
        if sets.len() < 2 || !(1..=MAX_GROUPING_ID_BITS).contains(&group_count) {
            return None;
        }
        let finest = u64::MAX >> (MAX_GROUPING_ID_BITS - group_count);
        let repeated = sets
            .iter()
            .enumerate()
            .any(|(index, set)| sets[..index].contains(set));
        if repeated || !sets.contains(&finest) {
            return None;
        }
        let mut sources = Vec::with_capacity(sets.len());
        let mut readers = vec![0_usize; sets.len()];
        let mut most_readers = 0;
        for &set in sets {
            // The set with the fewest keys has the fewest groups to read.
            let source = sets
                .iter()
                .enumerate()
                .filter(|&(_, &source)| source != set && set & !source == 0)
                .min_by_key(|(_, source)| source.count_ones())
                .map(|(index, _)| index);
            if let Some(source) = source {
                readers[source] += 1;
                most_readers = most_readers.max(readers[source]);
                if most_readers > MAX_SET_READERS {
                    return None;
                }
            }
            sources.push(source);
        }
        Some(Self {
            sources: sources.into_boxed_slice(),
            most_readers,
        })
    }

    /// For each set, the set whose groups it combines; `None` for the finest,
    /// which reads the input.
    #[inline]
    pub fn sources(&self) -> &[Option<usize>] {
        &self.sources
    }

    /// An upper bound of the rows the sets combine, given the rows all sets
    /// return together.
    pub fn combined_rows(&self, returned_rows: f64) -> f64 {
        self.most_readers as f64 * returned_rows
    }
}
