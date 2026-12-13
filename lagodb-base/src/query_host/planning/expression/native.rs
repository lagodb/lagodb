//! Catalog-bound PostgreSQL scalar-function classification.
//!
//! Native-first recursion is used, but the final decision is an exact
//! PostgreSQL function OID plus an explicit argument/result type contract. A
//! name lookup is never an execution identity.

use lagodb_core::expr::pg::{PgConst, PgExprRef};
use lagodb_query::plan::ScalarFunctionKind;
use pgrx::pg_sys;

use super::QueryExpressionPlanner;

mod arithmetic;

#[cfg(any(feature = "pg15", feature = "pg16", feature = "pg17"))]
const REVERSE_TEXT_FUNCTION_OID: u32 = pg_sys::F_REVERSE;
#[cfg(feature = "pg18")]
const REVERSE_TEXT_FUNCTION_OID: u32 = pg_sys::F_REVERSE_TEXT;

pub(super) struct NativeScalarCall {
    pub(super) kind: ScalarFunctionKind,
    pub(super) arguments: Vec<*mut pg_sys::Node>,
    pub(super) input_collation: pg_sys::Oid,
}

impl NativeScalarCall {
    pub(super) unsafe fn classify(node: *mut pg_sys::Node) -> Option<Self> {
        match unsafe { (*node).type_ } {
            pg_sys::NodeTag::T_FuncExpr => unsafe {
                Self::classify_function(node.cast())
            },
            pg_sys::NodeTag::T_OpExpr => unsafe {
                Self::classify_operator(node.cast())
            },
            pg_sys::NodeTag::T_MinMaxExpr => unsafe {
                Self::classify_minmax(node.cast())
            },
            // Conditional nodes are lowered by the shape planner. DataFusion
            // lowers COALESCE to CASE and its physical CASE expression evaluates
            // branch expressions only for the selected row subset. Keep these
            // nodes out of ordinary function classification so that conditional
            // placement remains explicit rather than maintaining a second,
            // drifting per-function fallibility registry here.
            pg_sys::NodeTag::T_CaseExpr
            | pg_sys::NodeTag::T_CoalesceExpr
            | pg_sys::NodeTag::T_NullIfExpr => None,
            _ => None,
        }
    }

    unsafe fn classify_function(expression: *mut pg_sys::FuncExpr) -> Option<Self> {
        let function = unsafe { &*expression };
        if function.funcretset || function.funcvariadic {
            return None;
        }
        match u32::from(function.funcid) {
            pg_sys::F_EXTRACT_TEXT_DATE => {
                return unsafe { Self::classify_extract(expression) };
            }
            pg_sys::F_CONCAT => return unsafe { Self::classify_concat(expression) },
            _ => {}
        }
        unsafe {
            Self::classify_call(
                expression.cast(),
                function.funcid,
                function.args,
                function.funcresulttype,
                function.inputcollid,
            )
        }
    }

    /// `extract(field from date)` whose constant field PostgreSQL decodes as
    /// the year, as `extract_date` does: `downcase_truncate_identifier`, then
    /// `DecodeUnits`, so every spelling of the unit is accepted. The field
    /// selects the native function, so only the date argument is lowered;
    /// its collation applies to no lowered argument.
    unsafe fn classify_extract(expression: *mut pg_sys::FuncExpr) -> Option<Self> {
        let [field, date] = unsafe { Self::arguments((*expression).args) }[..] else {
            return None;
        };
        let field = PgConst::try_from_expr(
            unsafe { PgExprRef::from_raw(field.cast()) }.without_relabels(),
        )?
        .text_bytes()?;
        let lowered = unsafe {
            pg_sys::downcase_truncate_identifier(
                field.as_ptr().cast(),
                i32::try_from(field.len()).ok()?,
                false,
            )
        };
        let mut unit = 0;
        let field_type = unsafe { pg_sys::DecodeUnits(0, lowered, &mut unit) };
        unsafe { pg_sys::pfree(lowered.cast()) };
        if field_type != pg_sys::UNITS as i32 || unit != pg_sys::DTK_YEAR as i32 {
            return None;
        }
        let kind = ScalarFunctionKind::ExtractYear;
        let result_type = QueryExpressionPlanner::expr_type(expression.cast());
        (unsafe { pg_sys::exprTypmod(expression.cast()) } == -1
            && kind.supports_signature(
                &[QueryExpressionPlanner::expr_type(date.cast())],
                pg_sys::InvalidOid,
                result_type,
            ))
        .then(|| Self {
            kind,
            arguments: vec![date],
            input_collation: pg_sys::InvalidOid,
        })
    }

    /// `concat(...)`, whose `"any"` arguments PostgreSQL leaves uncoerced:
    /// each must be a string type whose output text is its stored value, or an
    /// untyped `unknown` literal/NULL constant normalized to `text` at planning
    /// time.
    unsafe fn classify_concat(expression: *mut pg_sys::FuncExpr) -> Option<Self> {
        let result_type = QueryExpressionPlanner::expr_type(expression.cast());
        let mut arguments = unsafe { Self::arguments((*expression).args) };
        let mut argument_types = Vec::with_capacity(arguments.len());
        let mut all_unknown = !arguments.is_empty();
        for argument in &mut arguments {
            let argument_type = QueryExpressionPlanner::expr_type((*argument).cast());
            if argument_type.type_oid == pg_sys::UNKNOWNOID {
                let constant = PgConst::try_from_expr(
                    unsafe { PgExprRef::from_raw((*argument).cast()) }
                        .without_relabels(),
                )?;
                let coerced =
                    unsafe { constant.unknown_as_text(result_type.collation) }?;
                *argument = coerced.as_ptr().cast();
                argument_types
                    .push(QueryExpressionPlanner::expr_type(coerced.as_ptr()));
            } else {
                all_unknown = false;
                argument_types.push(argument_type);
            }
        }
        let raw_collation = unsafe { (*expression).inputcollid };
        // When every argument is an untyped `unknown` literal, PostgreSQL
        // leaves `inputcollid` as InvalidOid while assigning `funccollid` to
        // the result collation (`assign_expr_collations`, parse_collate.c).
        let input_collation = if all_unknown && raw_collation == pg_sys::InvalidOid {
            result_type.collation
        } else {
            raw_collation
        };
        let kind = ScalarFunctionKind::Concat;
        kind.supports_signature(&argument_types, input_collation, result_type)
            .then_some(Self {
                kind,
                arguments,
                input_collation,
            })
    }

    /// PostgreSQL evaluates an operator as a call of its function
    /// (`ExecInitExprRec`, `T_OpExpr`), so it is classified as one.
    unsafe fn classify_operator(expression: *mut pg_sys::OpExpr) -> Option<Self> {
        let operator = unsafe { &*expression };
        if operator.opretset {
            return None;
        }
        // eval_const_expressions sets opfuncid on the OpExprs of the query.
        // A clause the planner builds, such as an implied join equality
        // (make_opclause), may carry InvalidOid, which matches no signature.
        unsafe {
            Self::classify_call(
                expression.cast(),
                operator.opfuncid,
                operator.args,
                operator.opresulttype,
                operator.inputcollid,
            )
        }
    }

    unsafe fn classify_call(
        expression: *mut pg_sys::Expr,
        function: pg_sys::Oid,
        arguments: *mut pg_sys::List,
        declared_result: pg_sys::Oid,
        input_collation: pg_sys::Oid,
    ) -> Option<Self> {
        let signature = FunctionSignature::for_oid(function)?;
        let arguments = unsafe { Self::arguments(arguments) };
        let argument_types = arguments
            .iter()
            .map(|argument| QueryExpressionPlanner::expr_type((*argument).cast()))
            .collect::<Vec<_>>();
        let result_type = QueryExpressionPlanner::expr_type(expression);
        if !signature
            .argument_types
            .iter()
            .copied()
            .eq(argument_types.iter().map(|argument| argument.type_oid))
            || signature.result_type != declared_result
            || unsafe { pg_sys::exprTypmod(expression.cast()) } != -1
            || !signature.kind.supports_signature(
                &argument_types,
                input_collation,
                result_type,
            )
        {
            return None;
        }
        Some(Self {
            kind: signature.kind,
            arguments,
            input_collation,
        })
    }

    unsafe fn classify_minmax(expression: *mut pg_sys::MinMaxExpr) -> Option<Self> {
        let arguments = unsafe { Self::arguments((*expression).args) };
        if arguments.is_empty() {
            return None;
        }
        let result_type = unsafe { (*expression).minmaxtype };
        if !matches!(
            result_type,
            pg_sys::INT2OID | pg_sys::INT4OID | pg_sys::INT8OID
        ) || arguments.iter().any(|argument| unsafe {
            pg_sys::exprType((*argument).cast()) != result_type
        }) || unsafe { (*expression).inputcollid } != pg_sys::InvalidOid
        {
            return None;
        }
        let kind = match unsafe { (*expression).op } {
            pg_sys::MinMaxOp::IS_GREATEST => ScalarFunctionKind::Greatest,
            pg_sys::MinMaxOp::IS_LEAST => ScalarFunctionKind::Least,
            _ => return None,
        };
        Some(Self {
            kind,
            arguments,
            input_collation: unsafe { (*expression).inputcollid },
        })
    }

    unsafe fn arguments(list: *mut pg_sys::List) -> Vec<*mut pg_sys::Node> {
        let count = unsafe { pg_sys::list_length(list) };
        (0..count)
            .map(|index| unsafe { pg_sys::list_nth(list, index) }.cast())
            .collect()
    }
}

struct FunctionSignature {
    kind: ScalarFunctionKind,
    argument_types: &'static [pg_sys::Oid],
    result_type: pg_sys::Oid,
}

impl FunctionSignature {
    fn for_oid(oid: pg_sys::Oid) -> Option<Self> {
        let (kind, argument_types, result_type) = match u32::from(oid) {
            pg_sys::F_ASCII => (
                ScalarFunctionKind::Ascii,
                &[pg_sys::TEXTOID][..],
                pg_sys::INT4OID,
            ),
            pg_sys::F_REPEAT => (
                // PostgreSQL repeat(text, int4) maps directly to DataFusion's
                // vectorized repeat expression. PostgreSQL rejects results
                // above MaxAllocSize (1 GiB - 1), while DataFusion's Utf8
                // kernel uses the larger i32 offset limit. This known
                // allocation/error-semantics difference must be addressed by
                // a PostgreSQL-compatible native wrapper, not by disabling
                // conditional lazy evaluation or adding a fallibility table.
                ScalarFunctionKind::Repeat,
                &[pg_sys::TEXTOID, pg_sys::INT4OID][..],
                pg_sys::TEXTOID,
            ),
            pg_sys::F_STARTS_WITH => (
                ScalarFunctionKind::StartsWith,
                &[pg_sys::TEXTOID, pg_sys::TEXTOID][..],
                pg_sys::BOOLOID,
            ),
            pg_sys::F_REPLACE => (
                // As with repeat, replace remains vectorized. Its allocation
                // ceiling is not PostgreSQL's MaxAllocSize; a later semantic
                // wrapper must close that known difference without moving
                // the expression to the per-row PG fallback.
                ScalarFunctionKind::Replace,
                &[pg_sys::TEXTOID, pg_sys::TEXTOID, pg_sys::TEXTOID][..],
                pg_sys::TEXTOID,
            ),
            pg_sys::F_LENGTH_TEXT | pg_sys::F_CHAR_LENGTH_TEXT => (
                ScalarFunctionKind::CharacterLength,
                &[pg_sys::TEXTOID][..],
                pg_sys::INT4OID,
            ),
            pg_sys::F_SUBSTR_TEXT_INT4 | pg_sys::F_SUBSTRING_TEXT_INT4 => (
                ScalarFunctionKind::Substring,
                &[pg_sys::TEXTOID, pg_sys::INT4OID][..],
                pg_sys::TEXTOID,
            ),
            pg_sys::F_SUBSTR_TEXT_INT4_INT4 | pg_sys::F_SUBSTRING_TEXT_INT4_INT4 => (
                ScalarFunctionKind::Substring,
                &[pg_sys::TEXTOID, pg_sys::INT4OID, pg_sys::INT4OID][..],
                pg_sys::TEXTOID,
            ),
            pg_sys::F_TEXT_BPCHAR => (
                // The bpchar-to-text cast is `rtrim1`, which strips only
                // trailing U+0020 bytes; DataFusion's one-argument rtrim
                // trims the same single ASCII byte. Its varchar-cast use
                // has a VARCHAR result and is rejected by the result type.
                ScalarFunctionKind::Rtrim,
                &[pg_sys::BPCHAROID][..],
                pg_sys::TEXTOID,
            ),
            pg_sys::F_OCTET_LENGTH_TEXT => (
                ScalarFunctionKind::OctetLength,
                &[pg_sys::TEXTOID][..],
                pg_sys::INT4OID,
            ),
            pg_sys::F_OCTET_LENGTH_BPCHAR => (
                ScalarFunctionKind::OctetLength,
                &[pg_sys::BPCHAROID][..],
                pg_sys::INT4OID,
            ),
            // position(A IN B) is parsed as position(B, A), the argument
            // order of strpos(string, substring); both call textpos.
            pg_sys::F_STRPOS | pg_sys::F_POSITION_TEXT_TEXT => (
                ScalarFunctionKind::Strpos,
                &[pg_sys::TEXTOID, pg_sys::TEXTOID][..],
                pg_sys::INT4OID,
            ),
            pg_sys::F_TEXTCAT => (
                ScalarFunctionKind::TextConcat,
                &[pg_sys::TEXTOID, pg_sys::TEXTOID][..],
                pg_sys::TEXTOID,
            ),
            pg_sys::F_UPPER_TEXT => (
                ScalarFunctionKind::Upper,
                &[pg_sys::TEXTOID][..],
                pg_sys::TEXTOID,
            ),
            pg_sys::F_LOWER_TEXT => (
                ScalarFunctionKind::Lower,
                &[pg_sys::TEXTOID][..],
                pg_sys::TEXTOID,
            ),
            REVERSE_TEXT_FUNCTION_OID => (
                ScalarFunctionKind::Reverse,
                &[pg_sys::TEXTOID][..],
                pg_sys::TEXTOID,
            ),
            pg_sys::F_ABS_INT2 => (
                ScalarFunctionKind::Abs,
                &[pg_sys::INT2OID][..],
                pg_sys::INT2OID,
            ),
            pg_sys::F_ABS_INT4 => (
                ScalarFunctionKind::Abs,
                &[pg_sys::INT4OID][..],
                pg_sys::INT4OID,
            ),
            pg_sys::F_ABS_INT8 => (
                ScalarFunctionKind::Abs,
                &[pg_sys::INT8OID][..],
                pg_sys::INT8OID,
            ),
            pg_sys::F_ABS_FLOAT4 => (
                ScalarFunctionKind::Abs,
                &[pg_sys::FLOAT4OID][..],
                pg_sys::FLOAT4OID,
            ),
            pg_sys::F_ABS_FLOAT8 => (
                ScalarFunctionKind::Abs,
                &[pg_sys::FLOAT8OID][..],
                pg_sys::FLOAT8OID,
            ),
            pg_sys::F_CEIL_FLOAT8 | pg_sys::F_CEILING_FLOAT8 => (
                ScalarFunctionKind::Ceil,
                &[pg_sys::FLOAT8OID][..],
                pg_sys::FLOAT8OID,
            ),
            pg_sys::F_FLOOR_FLOAT8 => (
                ScalarFunctionKind::Floor,
                &[pg_sys::FLOAT8OID][..],
                pg_sys::FLOAT8OID,
            ),
            function => return Self::for_arithmetic(function),
        };
        Some(Self {
            kind,
            argument_types,
            result_type,
        })
    }
}
