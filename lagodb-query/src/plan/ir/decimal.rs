//! Fixed-point decimal execution types and the Arrow arithmetic rules over them.
//!
//! PostgreSQL NUMERIC arithmetic has an unbounded result type, while Arrow
//! decimals carry a static precision and scale. A [`FixedDecimalType`] is the
//! static execution type of one engine value, and arithmetic, CASE and the
//! aggregates take DataFusion's own result types for it. The width follows
//! the precision: `Decimal128` up to 38 digits, `Decimal256` beyond.
//! Columns and constants are `Decimal128`; only DataFusion widens, where its
//! own result type is `Decimal256` (AVG over 35 digits or more), and values
//! computed from such a result stay `Decimal256`. Two `Decimal128` operands
//! therefore never compute in `Decimal256`, while one `Decimal256` operand
//! brings the other to their common type first, as DataFusion's coercion
//! does (`math_decimal_coercion`).
//!
//! `+ - * /` take Arrow's result types, the Hive rules capped at the width's
//! maximum precision (`arrow-arith` `decimal_op`). They compute in the width's
//! integer, `+ - *` over `Decimal128` in LagoDB's own kernels
//! (`datafusion::decimal_arithmetic`) and the rest in Arrow's, and neither
//! validates the declared precision. A type below the cap
//! therefore bounds its values, while a 38-digit type may carry any i128
//! coefficient and a 76-digit type any i256 coefficient, among which a
//! runtime bound compared with it is placed
//! ([`FixedDecimalType::value_domain`]). A result outside the integer raises
//! an error instead of wrapping, and division by zero raises. A dividend whose
//! scaling leaves the integer is divided digit by digit (`arrow-arith`
//! `scaled_div`), which raises where the magnitude of an operand or of the
//! quotient leaves it: the integer's minimum has none.
//!
//! SUM and AVG keep DataFusion's native aggregates where their wrapping
//! accumulator provably holds every sum of fewer than 2^64 values. Other SUMs
//! accumulate in their width's checked integer, i128 or i256, and other AVGs
//! of a `Decimal256` input in checked i256, raising PostgreSQL's NUMERIC
//! overflow error where a sum leaves it; they keep DataFusion's result
//! types.
//!
//! The result scale of `+ - *` equals the display scale PostgreSQL derives
//! from typmod-constrained columns and constants (`add_var`, `mul_var`), so
//! the fixed scale is also the PostgreSQL result scale. Division and AVG are
//! the exceptions: they keep DataFusion's scale, the dividend's scale plus 4,
//! and truncate, where PostgreSQL chooses a value-dependent scale
//! (`select_div_scale`) and rounds.

use arrow_schema::{DECIMAL128_MAX_PRECISION, DECIMAL256_MAX_PRECISION, DataType};
use lagodb_core::datum::{
    NumericCoefficientWidth, NumericScaledDomain, numeric_precision_scale,
    numeric_typmod,
};
use lagodb_core::expr::ExprType;
use pgrx::pg_sys;

use super::Decimal128Semantics;

const _: () = assert!(NumericScaledDomain::MAX_PRECISION == DECIMAL256_MAX_PRECISION);

/// The static `Decimal128` or `Decimal256` type of one NUMERIC engine value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FixedDecimalType {
    domain: NumericScaledDomain,
}

/// PostgreSQL NUMERIC operators with a native fixed-point implementation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DecimalOperator {
    Add,
    Subtract,
    Multiply,
    /// Arrow's division, truncated to `s1 + 4` fractional digits; PostgreSQL
    /// rounds to a value-dependent scale.
    Divide,
}

impl DecimalOperator {
    /// The operator implemented by a built-in NUMERIC function.
    pub const fn for_function(function_oid: u32) -> Option<Self> {
        match function_oid {
            pg_sys::F_NUMERIC_ADD => Some(Self::Add),
            pg_sys::F_NUMERIC_SUB => Some(Self::Subtract),
            pg_sys::F_NUMERIC_MUL => Some(Self::Multiply),
            pg_sys::F_NUMERIC_DIV => Some(Self::Divide),
            _ => None,
        }
    }

    pub(crate) const fn wire_id(self) -> i32 {
        match self {
            Self::Add => 1,
            Self::Subtract => 2,
            Self::Multiply => 3,
            Self::Divide => 4,
        }
    }

    pub(crate) const fn from_wire_id(id: i32) -> Option<Self> {
        match id {
            1 => Some(Self::Add),
            2 => Some(Self::Subtract),
            3 => Some(Self::Multiply),
            4 => Some(Self::Divide),
            _ => None,
        }
    }

    pub const fn symbol(self) -> &'static str {
        match self {
            Self::Add => "+",
            Self::Subtract => "-",
            Self::Multiply => "*",
            Self::Divide => "/",
        }
    }
}

/// How a NUMERIC value is rounded to a fixed scale. Both round half away
/// from zero (`round_var`, numeric.c), as Arrow's decimal rescale does
/// (`make_downscaler`, arrow-cast).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DecimalRounding {
    /// `numeric(value, typmod)`, the length coercion to `numeric(p, s)`: the
    /// value type keeps the typmod, and a rounded value of more than `p`
    /// digits raises, as Arrow's precision check does.
    Typmod,
    /// `round(value [, s])`: the value type is unconstrained `numeric`, and
    /// the execution type holds every rounded value ([`FixedDecimalType::rounded`]).
    Round,
}

impl DecimalRounding {
    pub(crate) const fn wire_id(self) -> i32 {
        match self {
            Self::Typmod => 1,
            Self::Round => 2,
        }
    }

    pub(crate) const fn from_wire_id(id: i32) -> Option<Self> {
        match id {
            1 => Some(Self::Typmod),
            2 => Some(Self::Round),
            _ => None,
        }
    }
}

impl FixedDecimalType {
    /// Digits a SUM can add to its input precision: a u64 row count is below
    /// 10^20. A native wrapping accumulator holds every sum of an input of at
    /// most its width's precision minus these digits: 18 for `Decimal128`,
    /// 56 for `Decimal256` ([`Self::has_native_sum`]).
    const SUM_COUNT_DIGITS: u8 = 20;
    /// Digits DataFusion's native SUM adds to its decimal input precision
    /// (`datafusion-functions-aggregate` `sum.rs`, Spark's rule).
    const NATIVE_SUM_DIGITS: u8 = 10;
    /// Digits DataFusion's native AVG adds to both the precision and the scale
    /// of its decimal input (`average.rs` `return_type`, Spark's rule).
    const NATIVE_AVERAGE_DIGITS: u8 = 4;
    /// Fractional digits Arrow's decimal division adds to the dividend's
    /// scale (`arrow-arith` `decimal_op`).
    const DIVISION_SCALE_DIGITS: u8 = 4;
    /// The smallest Decimal128 input precision for which native AVG keeps its
    /// running sum in `Decimal256(76, s)`: `avg_sum_data_type` reserves 13
    /// digits above the input and leaves Decimal128 beyond 38.
    const NATIVE_AVERAGE_WIDE_SUM_PRECISION: u8 = 26;
    /// The largest Decimal128 input precision whose native AVG sum holds in
    /// `Decimal128(38, s)` ([`Self::has_native_sum`]).
    const NATIVE_SUM_MAX_DECIMAL128_PRECISION: u8 =
        DECIMAL128_MAX_PRECISION - Self::SUM_COUNT_DIGITS;

    #[must_use]
    pub const fn new(precision: u8, scale: u8) -> Option<Self> {
        match NumericScaledDomain::new(precision, scale) {
            Some(domain) => Some(Self { domain }),
            None => None,
        }
    }

    /// The fixed type holding every value of a `numeric(p, s)` type
    /// ([`NumericScaledDomain::for_typmod`]), or `None` beyond Decimal256.
    /// Storage columns bind only as Decimal128, so a wider type is the
    /// execution type of a `Decimal256` engine result.
    #[must_use]
    pub fn for_type(value_type: ExprType) -> Option<Self> {
        if value_type.type_oid != pg_sys::NUMERICOID
            || value_type.collation != pg_sys::InvalidOid
        {
            return None;
        }
        let domain = NumericScaledDomain::for_typmod(value_type.typmod)?;
        Self::new(domain.precision(), domain.scale())
    }

    /// The exact decimal image of a PostgreSQL integer type.
    #[must_use]
    pub const fn for_integer(type_oid: pg_sys::Oid) -> Option<Self> {
        match type_oid {
            pg_sys::INT2OID => Self::new(5, 0),
            pg_sys::INT4OID => Self::new(10, 0),
            pg_sys::INT8OID => Self::new(19, 0),
            _ => None,
        }
    }

    #[inline]
    pub const fn precision(self) -> u8 {
        self.domain.precision()
    }

    #[inline]
    pub const fn scale(self) -> u8 {
        self.domain.scale()
    }

    /// The domain of this type's declared values, in which constants are
    /// bound exactly.
    #[inline]
    pub const fn domain(self) -> NumericScaledDomain {
        self.domain
    }

    /// The domain holding every value an engine value of this type can carry.
    /// Arithmetic and the checked SUM cap their result types at the width's
    /// maximum precision while their values may use any coefficient of the
    /// width, and Arrow never validates a declared decimal precision, so a
    /// type at the cap holds every coefficient of its width. A type below the
    /// cap holds only its declared values, and a literal of it stays within
    /// them, as an Iceberg scan predicate over a column of that type requires.
    pub const fn value_domain(self) -> NumericScaledDomain {
        match self.precision() {
            DECIMAL128_MAX_PRECISION => self
                .domain
                .with_coefficient_width(NumericCoefficientWidth::I128),
            DECIMAL256_MAX_PRECISION => self
                .domain
                .with_coefficient_width(NumericCoefficientWidth::I256),
            _ => self.domain,
        }
    }

    /// Whether a value of this type may hold any coefficient of its width,
    /// beyond the type's precision ([`Self::value_domain`]).
    #[inline]
    pub const fn holds_width_coefficients(self) -> bool {
        matches!(
            self.precision(),
            DECIMAL128_MAX_PRECISION | DECIMAL256_MAX_PRECISION
        )
    }

    /// The result type of a `numeric(p, s)` length coercion: the typmod's
    /// own, which PostgreSQL rounds to and checks against (`apply_typmod`,
    /// numeric.c). `None` for a negative scale, which rounds integer digits,
    /// or a scale above the precision, which bounds values below
    /// `10^(p - s)`: no decimal rescale computes either.
    #[must_use]
    pub fn for_typmod_coercion(typmod: i32) -> Option<Self> {
        let typmod = numeric_precision_scale(typmod)?;
        let precision = u8::try_from(typmod.precision).ok()?;
        let scale = u8::try_from(typmod.scale)
            .ok()
            .filter(|&scale| scale <= precision)?;
        Self::new(precision, scale)
    }

    /// Whether this type executes as `Decimal256`, which only DataFusion's
    /// own wider results and values computed from them have.
    #[inline]
    pub const fn is_decimal256(self) -> bool {
        self.precision() > DECIMAL128_MAX_PRECISION
    }

    pub fn data_type(self) -> DataType {
        if self.is_decimal256() {
            DataType::Decimal256(self.precision(), self.arrow_scale())
        } else {
            DataType::Decimal128(self.precision(), self.arrow_scale())
        }
    }

    /// The execution type in PostgreSQL typmod form, as carried by plan facts.
    pub fn value_type(self) -> ExprType {
        ExprType {
            type_oid: pg_sys::NUMERICOID,
            typmod: numeric_typmod(
                u32::from(self.precision()),
                i32::from(self.scale()),
            ),
            collation: pg_sys::InvalidOid,
        }
    }

    /// Arrow's result type for `self <operator> right`: the Hive rules with
    /// the precision capped at the width's maximum. Operands of two widths
    /// are first brought to their common `Decimal256` type
    /// ([`Self::common`]), as DataFusion's coercion does. `None` for a
    /// product scale beyond the cap, which Arrow rejects, and for a division
    /// whose dividend scaling factor has no value in the width's integer.
    #[must_use]
    pub fn arithmetic(self, operator: DecimalOperator, right: Self) -> Option<Self> {
        let (precision, scale, max_precision) =
            self.arithmetic_digits(operator, right)?;
        Self::new(precision.min(max_precision), scale)
    }

    /// Whether `self <operator> right` computes the result of every pair of
    /// operand values without overflow: the Hive rules' precision needs no
    /// cap, so every result, and a division's dividend scaled to the
    /// result's scale, fits the width's integer. A division by zero still
    /// raises.
    #[must_use]
    pub fn arithmetic_fits(self, operator: DecimalOperator, right: Self) -> bool {
        self.arithmetic_digits(operator, right).is_some_and(
            |(precision, scale, max_precision)| {
                precision <= max_precision && Self::new(precision, scale).is_some()
            },
        )
    }

    /// The uncapped precision, the scale and the width's maximum precision
    /// of [`Self::arithmetic`]'s result.
    fn arithmetic_digits(
        self,
        operator: DecimalOperator,
        right: Self,
    ) -> Option<(u8, u8, u8)> {
        if self.is_decimal256() != right.is_decimal256() {
            let common = self.common(right)?;
            return common.arithmetic_digits(operator, common);
        }
        let max_precision = self.max_precision();
        let (precision, scale) = match operator {
            DecimalOperator::Add | DecimalOperator::Subtract => {
                let scale = self.scale().max(right.scale());
                (
                    self.integer_digits().max(right.integer_digits()) + scale + 1,
                    scale,
                )
            }
            DecimalOperator::Multiply => (
                self.precision() + right.precision() + 1,
                self.scale() + right.scale(),
            ),
            // `arrow-arith` `decimal_op`: the dividend is scaled by
            // `10^(scale - s1 + s2)` and divided in the width's checked
            // integer, truncating. The quotient needs at most `p1 - s1 + s2`
            // integer digits.
            DecimalOperator::Divide => {
                let scale =
                    (self.scale() + Self::DIVISION_SCALE_DIGITS).min(max_precision);
                let factor_digits = scale - self.scale() + right.scale();
                if factor_digits > max_precision {
                    return None;
                }
                (self.precision() + factor_digits, scale)
            }
        };
        Some((precision, scale, max_precision))
    }

    /// The lossless common type of values of both types, used by CASE,
    /// COALESCE, set operations and arithmetic across widths. Unlike
    /// DataFusion's `type_union_coercion`, it is not capped at the width's
    /// maximum precision: a capped common type would make the branch or
    /// operand casts fail at run time, so `None` declines instead. Two
    /// `Decimal128` types have no `Decimal256` common type: DataFusion would
    /// not widen them, and neither does planning, preserving the invariant
    /// that a `Decimal256` type below 76 digits bounds its values to its
    /// declared precision.
    #[must_use]
    pub fn common(self, other: Self) -> Option<Self> {
        let scale = self.scale().max(other.scale());
        let common = Self::new(
            self.integer_digits().max(other.integer_digits()) + scale,
            scale,
        )?;
        (!common.is_decimal256() || self.is_decimal256() || other.is_decimal256())
            .then_some(common)
    }

    /// The lossless type in which values of both types compare.
    ///
    /// Uses [`Self::common`] whenever it exists. Two `Decimal128` types whose
    /// lossless common precision exceeds 38 digits compare in a temporary
    /// `Decimal256` type (`39..=76` digits) that is never propagated beyond
    /// the boolean comparison. Even a 38-digit `Decimal128` holding a
    /// full-width `i128` coefficient (`|c| <= 2^127 < 1.71e38`) scales by at
    /// most `10^38` to `< 1.71e76 < 2^255 - 1`, so Arrow's infallible upscale
    /// cast cannot wrap.
    #[must_use]
    pub fn comparison_type(self, other: Self) -> Option<Self> {
        if let Some(common) = self.common(other) {
            return Some(common);
        }
        let scale = self.scale().max(other.scale());
        Self::new(
            self.integer_digits().max(other.integer_digits()) + scale,
            scale,
        )
    }

    /// The result type of SUM over this type: the exact type of a sum of
    /// fewer than 2^64 values when native SUM computes it
    /// ([`Self::native_sum_input`]), otherwise the width's largest precision,
    /// `(38, s)` or `(76, s)`, which the checked SUM fills with any i128 or
    /// i256 coefficient.
    #[must_use]
    pub const fn sum(self) -> Self {
        let precision = if self.has_native_sum() {
            self.precision() + Self::SUM_COUNT_DIGITS
        } else {
            self.max_precision()
        };
        Self::new(precision, self.scale())
            .expect("a SUM result type stays within its input's width")
    }

    /// The operand type for which DataFusion's native SUM returns exactly
    /// [`Self::sum`], or `None` when the sum needs the checked SUM. The
    /// cast raises only the precision, which keeps every value and moves no
    /// data. A compiler-only type for the SUM call, never an execution type.
    #[must_use]
    pub fn native_sum_input(self) -> Option<DataType> {
        self.has_native_sum().then(|| {
            Self::new(
                self.precision() + Self::SUM_COUNT_DIGITS - Self::NATIVE_SUM_DIGITS,
                self.scale(),
            )
            .expect("a native SUM input widens within its width")
            .data_type()
        })
    }

    /// The type AVG returns: DataFusion's `(p + 4, s + 4)` for its input
    /// ([`Self::native_average_input`]), `Decimal256` beyond 38 digits and
    /// capped at 76.
    ///
    /// Native AVG sums a `Decimal128` input of at most 25 digits with a
    /// wrapping add in `Decimal128(38, s)`, which holds fewer than 2^64
    /// values of at most 18 digits, and wider inputs in `Decimal256(76, s)`,
    /// which cannot wrap. A `Decimal256` input also sums in
    /// `Decimal256(76, s)`, which holds those values only up to 56 digits
    /// ([`Self::has_native_sum`]); a wider one sums in the checked i256 AVG,
    /// which keeps DataFusion's result type. The final scaling and division
    /// are checked (`DecimalAverager::avg`), so an average beyond the result
    /// type raises an error.
    #[must_use]
    pub fn average(self) -> Self {
        Self::new(
            (self.native_average_precision() + Self::NATIVE_AVERAGE_DIGITS)
                .min(DECIMAL256_MAX_PRECISION),
            (self.scale() + Self::NATIVE_AVERAGE_DIGITS)
                .min(DECIMAL256_MAX_PRECISION),
        )
        .expect("an AVG result type is capped at Decimal256")
    }

    /// The operand type for DataFusion's native AVG, or `None` when a
    /// `Decimal256` input needs the checked AVG. A `Decimal128` input of 19
    /// to 25 digits has its precision raised to 26, a cast that moves no
    /// data, so native AVG keeps a Decimal256 sum. A compiler-only type for
    /// the AVG call, never an execution type.
    #[must_use]
    pub fn native_average_input(self) -> Option<DataType> {
        (!self.is_decimal256() || self.has_native_sum()).then(|| {
            Self::new(self.native_average_precision(), self.scale())
                .expect(
                    "a native AVG input keeps a supported fixed-decimal precision",
                )
                .data_type()
        })
    }

    const fn native_average_precision(self) -> u8 {
        if self.precision() <= Self::NATIVE_SUM_MAX_DECIMAL128_PRECISION
            || self.precision() >= Self::NATIVE_AVERAGE_WIDE_SUM_PRECISION
        {
            self.precision()
        } else {
            Self::NATIVE_AVERAGE_WIDE_SUM_PRECISION
        }
    }

    /// Whether a native wrapping SUM accumulator, in this type's width,
    /// holds every sum of fewer than 2^64 values of this type.
    const fn has_native_sum(self) -> bool {
        self.precision() + Self::SUM_COUNT_DIGITS <= self.max_precision()
    }

    /// The type of `round(value, scale)` over values of this type, in the
    /// same width: rounding away fractional digits can carry into one more
    /// integer digit, within the input's precision, whose type at the
    /// width's precision holds every coefficient of the width
    /// ([`Self::value_domain`]). `round` to more digits than the value has
    /// pads zeros, which PostgreSQL shows in the result's display scale;
    /// `None` when the integer digits and the padded scale exceed the width.
    #[must_use]
    pub fn rounded(self, scale: u8) -> Option<Self> {
        let precision = if scale < self.scale() {
            self.integer_digits() + scale + 1
        } else {
            self.integer_digits()
                .checked_add(scale)
                .filter(|&precision| precision <= self.max_precision())?
        };
        Self::new(precision, scale)
    }

    /// The largest precision of this type's width.
    const fn max_precision(self) -> u8 {
        if self.is_decimal256() {
            DECIMAL256_MAX_PRECISION
        } else {
            DECIMAL128_MAX_PRECISION
        }
    }

    const fn integer_digits(self) -> u8 {
        self.precision() - self.scale()
    }

    pub fn arrow_scale(self) -> i8 {
        i8::try_from(self.scale()).expect("a decimal scale of at most 76 fits i8")
    }
}

impl From<Decimal128Semantics> for FixedDecimalType {
    fn from(semantics: Decimal128Semantics) -> Self {
        Self::new(
            semantics.precision(),
            u8::try_from(semantics.scale())
                .expect("validated Decimal128 scale is non-negative"),
        )
        .expect("Decimal128 semantics are a fixed decimal type")
    }
}
