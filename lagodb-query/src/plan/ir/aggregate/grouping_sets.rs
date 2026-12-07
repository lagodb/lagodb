//! Grouping sets of an aggregate and the `GROUPING` calls reading them.

use lagodb_core::expr::ExprType;
use lagodb_core::query_contract::OutputId;
use pgrx::pg_sys;

use super::super::QueryPlanError;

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

    /// Whether grouping expression `group` is NULL in the rows of a set
    /// without it.
    pub fn nulls_group(&self, group: usize) -> bool {
        self.sets
            .iter()
            .any(|set| !set.iter().any(|index| usize::from(*index) == group))
    }
}
