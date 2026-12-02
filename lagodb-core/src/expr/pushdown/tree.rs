//! Provider-neutral predicate-tree translation.

use super::PredicateExpr;
use crate::expr::BooleanTestKind;

/// Provider-owned result of translating one predicate tree.
pub enum PredicateTranslation<P> {
    Unsupported,
    /// A safe widened tree whose provider artifact omits at least one child.
    /// The framework must reconstruct this predicate from independently
    /// normalized children before accepting it, so omitted runtime-value slots
    /// are compacted out and the retained ids are rebased.
    Partial(P),
    Conservative(P),
    Exact(P),
    /// Exact for its current truth set, but the provider predicate's native
    /// complement does not preserve SQL NULL semantics.
    ExactNoComplement(P),
}

impl<P> PredicateTranslation<P> {
    pub fn into_predicate(self) -> Option<P> {
        match self {
            Self::Unsupported => None,
            Self::Partial(predicate)
            | Self::Conservative(predicate)
            | Self::Exact(predicate)
            | Self::ExactNoComplement(predicate) => Some(predicate),
        }
    }

    /// Translate a conjunction. Unsupported children are safely omitted and
    /// mark the artifact dependency-incomplete; no accepted child means
    /// unsupported.
    pub fn conjunction(
        children: impl IntoIterator<Item = Self>,
        combine: impl FnOnce(Vec<P>) -> P,
    ) -> Self {
        let mut accepted = Vec::new();
        let mut exact = true;
        let mut complementable = true;
        let mut partial = false;
        for child in children {
            match child {
                Self::Unsupported => {
                    exact = false;
                    partial = true;
                }
                Self::Partial(predicate) => {
                    exact = false;
                    partial = true;
                    accepted.push(predicate);
                }
                Self::Conservative(predicate) => {
                    exact = false;
                    accepted.push(predicate);
                }
                Self::Exact(predicate) => accepted.push(predicate),
                Self::ExactNoComplement(predicate) => {
                    complementable = false;
                    accepted.push(predicate);
                }
            }
        }
        if accepted.is_empty() {
            Self::Unsupported
        } else if partial {
            Self::Partial(combine(accepted))
        } else if exact && complementable {
            Self::Exact(combine(accepted))
        } else if exact {
            Self::ExactNoComplement(combine(accepted))
        } else {
            Self::Conservative(combine(accepted))
        }
    }

    /// Translate a disjunction. Every branch must be accepted because
    /// omitting one would create false negatives.
    pub fn disjunction(
        children: impl IntoIterator<Item = Self>,
        combine: impl FnOnce(Vec<P>) -> P,
    ) -> Self {
        let mut accepted = Vec::new();
        let mut exact = true;
        let mut complementable = true;
        let mut partial = false;
        for child in children {
            match child {
                Self::Unsupported => return Self::Unsupported,
                Self::Partial(predicate) => {
                    exact = false;
                    partial = true;
                    accepted.push(predicate);
                }
                Self::Conservative(predicate) => {
                    exact = false;
                    accepted.push(predicate);
                }
                Self::Exact(predicate) => accepted.push(predicate),
                Self::ExactNoComplement(predicate) => {
                    complementable = false;
                    accepted.push(predicate);
                }
            }
        }
        if accepted.is_empty() {
            Self::Unsupported
        } else if partial {
            Self::Partial(combine(accepted))
        } else if exact && complementable {
            Self::Exact(combine(accepted))
        } else if exact {
            Self::ExactNoComplement(combine(accepted))
        } else {
            Self::Conservative(combine(accepted))
        }
    }

    /// Negation is safe only for an exact child whose provider-native
    /// complement preserves the same SQL truth set.
    pub fn negate(self, negate: impl FnOnce(P) -> P) -> Self {
        match self {
            Self::Exact(predicate) => Self::Exact(negate(predicate)),
            Self::ExactNoComplement(_)
            | Self::Partial(_)
            | Self::Conservative(_)
            | Self::Unsupported => Self::Unsupported,
        }
    }
}

/// Typed provider translator for one [`PredicateExpr`] specialization.
///
/// The shared tree walker owns AND widening, complete-OR, and exact-NOT
/// semantics. Implementations decide only leaf capability and construction of
/// their provider-owned immutable artifact.
pub trait PredicateTranslator<S, O> {
    type Predicate;
    type Error;

    fn always_true(
        &self,
    ) -> Result<PredicateTranslation<Self::Predicate>, Self::Error>;

    fn always_false(
        &self,
    ) -> Result<PredicateTranslation<Self::Predicate>, Self::Error>;

    fn strict_true(
        &self,
        value: &S,
    ) -> Result<PredicateTranslation<Self::Predicate>, Self::Error>;

    fn strict_false(
        &self,
        value: &S,
    ) -> Result<PredicateTranslation<Self::Predicate>, Self::Error>;

    fn comparison(
        &self,
        operator: &O,
        left: &S,
        right: &S,
    ) -> Result<PredicateTranslation<Self::Predicate>, Self::Error>;

    fn boolean_test(
        &self,
        kind: BooleanTestKind,
        value: &S,
    ) -> Result<PredicateTranslation<Self::Predicate>, Self::Error>;

    fn is_null(
        &self,
        value: &S,
    ) -> Result<PredicateTranslation<Self::Predicate>, Self::Error>;

    fn is_not_null(
        &self,
        value: &S,
    ) -> Result<PredicateTranslation<Self::Predicate>, Self::Error>;

    fn is_nan(
        &self,
        value: &S,
    ) -> Result<PredicateTranslation<Self::Predicate>, Self::Error>;

    fn is_not_nan(
        &self,
        value: &S,
    ) -> Result<PredicateTranslation<Self::Predicate>, Self::Error>;

    fn starts_with(
        &self,
        value: &S,
        prefix: &S,
    ) -> Result<PredicateTranslation<Self::Predicate>, Self::Error>;

    fn in_set(
        &self,
        operator: &O,
        value: &S,
        set: &S,
    ) -> Result<PredicateTranslation<Self::Predicate>, Self::Error>;

    fn conjunction(&self, children: Vec<Self::Predicate>) -> Self::Predicate;

    fn disjunction(&self, children: Vec<Self::Predicate>) -> Self::Predicate;

    fn negate(&self, predicate: Self::Predicate) -> Self::Predicate;
}

impl<S, O> PredicateExpr<S, O> {
    pub fn translate_with<P>(
        &self,
        translator: &P,
    ) -> Result<PredicateTranslation<P::Predicate>, P::Error>
    where
        P: PredicateTranslator<S, O>,
    {
        match self {
            Self::AlwaysTrue => translator.always_true(),
            Self::AlwaysFalse => translator.always_false(),
            Self::StrictTrue(value) => translator.strict_true(value),
            Self::StrictFalse(value) => translator.strict_false(value),
            Self::Comparison {
                operator,
                left,
                right,
            } => translator.comparison(operator, left, right),
            Self::BooleanTest { kind, value } => {
                translator.boolean_test(*kind, value)
            }
            Self::IsNull(value) => translator.is_null(value),
            Self::IsNotNull(value) => translator.is_not_null(value),
            Self::IsNan(value) => translator.is_nan(value),
            Self::IsNotNan(value) => translator.is_not_nan(value),
            Self::StartsWith { value, prefix } => {
                translator.starts_with(value, prefix)
            }
            Self::InSet {
                operator,
                value,
                set,
            } => translator.in_set(operator, value, set),
            Self::And(children) => {
                let children = children
                    .iter()
                    .map(|child| child.translate_with(translator))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(PredicateTranslation::conjunction(children, |children| {
                    translator.conjunction(children)
                }))
            }
            Self::Or(children) => {
                let children = children
                    .iter()
                    .map(|child| child.translate_with(translator))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(PredicateTranslation::disjunction(children, |children| {
                    translator.disjunction(children)
                }))
            }
            Self::Not(child) => {
                if let Self::BooleanTest { kind, value } = child.as_ref() {
                    return translator.boolean_test(kind.negated(), value);
                }
                let child = child.translate_with(translator)?;
                Ok(child.negate(|predicate| translator.negate(predicate)))
            }
        }
    }
}
