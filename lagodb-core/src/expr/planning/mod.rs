//! Plan-stage expression inspection and relation metadata.

pub mod inspect;
pub(crate) mod parameterized;
pub(crate) mod relation;

pub(crate) use parameterized::ParameterizedCandidates;
pub use relation::PlanRelationResolver;
