//! Zero-copy borrowed views over PostgreSQL expression nodes.

use core::ffi::c_void;
use core::marker::PhantomData;
use core::ptr::NonNull;

use pgrx::{FromDatum, pg_sys};

use crate::expr::contract::{ParamKey, PgComparisonOp};
use crate::expr::{BooleanTestKind, PgComparisonKind, PgIntegerWidening};

#[derive(Clone, Copy)]
pub struct PgExprRef<'a> {
    ptr: NonNull<pg_sys::Expr>,
    _lifetime: PhantomData<&'a pg_sys::Expr>,
}

impl<'a> PgExprRef<'a> {
    /// # Safety
    ///
    /// `ptr` must identify a live PostgreSQL expression for all of `'a`.
    #[inline]
    pub unsafe fn from_raw(ptr: *mut pg_sys::Expr) -> Self {
        Self {
            ptr: NonNull::new(ptr)
                .expect("PgExprRef::from_raw requires a non-null expression"),
            _lifetime: PhantomData,
        }
    }

    /// # Safety
    ///
    /// A non-null `ptr` must satisfy [`Self::from_raw`].
    #[inline]
    pub unsafe fn from_raw_opt(ptr: *mut pg_sys::Expr) -> Option<Self> {
        NonNull::new(ptr).map(|ptr| Self {
            ptr,
            _lifetime: PhantomData,
        })
    }

    #[inline]
    pub fn as_ptr(self) -> *mut pg_sys::Expr {
        self.ptr.as_ptr()
    }

    #[inline]
    pub fn node_tag(self) -> pg_sys::NodeTag {
        // SAFETY: construction established a live Expr for `'a`.
        unsafe { (*self.ptr.as_ptr()).type_ }
    }

    #[inline]
    pub fn type_oid(self) -> pg_sys::Oid {
        // SAFETY: construction established a live expression node for `'a`.
        unsafe { pg_sys::exprType(self.as_ptr().cast()) }
    }

    #[inline]
    pub fn typmod(self) -> i32 {
        // SAFETY: construction established a live expression node for `'a`.
        unsafe { pg_sys::exprTypmod(self.as_ptr().cast()) }
    }

    #[inline]
    pub fn collation(self) -> pg_sys::Oid {
        // SAFETY: construction established a live expression node for `'a`.
        unsafe { pg_sys::exprCollation(self.as_ptr().cast()) }
    }

    #[inline]
    pub fn without_relabels(mut self) -> Self {
        while let Some(relabel) = PgRelabelType::try_from_expr(self) {
            let Some(inner) = relabel.arg() else {
                break;
            };
            self = inner;
        }
        self
    }

    /// Whether `self` and `other` are structurally equal under PostgreSQL's
    /// `equal()`, without stripping `RelabelType` wrappers.
    #[inline]
    pub fn structurally_equals(self, other: PgExprRef<'_>) -> bool {
        // SAFETY: both views were constructed from live PostgreSQL expression
        // nodes; PostgreSQL's `equal()` performs read-only structural
        // comparison.
        unsafe {
            pg_sys::equal(
                self.as_ptr().cast::<c_void>(),
                other.as_ptr().cast::<c_void>(),
            )
        }
    }
}

impl core::fmt::Debug for PgExprRef<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_tuple("PgExprRef").field(&self.ptr).finish()
    }
}

macro_rules! pg_node_view {
    ($wrapper:ident, $node:ident, $tag:ident) => {
        #[derive(Clone, Copy, Debug)]
        pub struct $wrapper<'a> {
            ptr: NonNull<pg_sys::$node>,
            _lifetime: PhantomData<&'a pg_sys::$node>,
        }

        impl<'a> $wrapper<'a> {
            #[inline]
            pub fn try_from_expr(expr: PgExprRef<'a>) -> Option<Self> {
                (expr.node_tag() == pg_sys::NodeTag::$tag).then(|| Self {
                    ptr: expr.ptr.cast(),
                    _lifetime: PhantomData,
                })
            }
        }
    };
}

pg_node_view!(PgVar, Var, T_Var);
pg_node_view!(PgConst, Const, T_Const);
pg_node_view!(PgParam, Param, T_Param);
pg_node_view!(PgOpExpr, OpExpr, T_OpExpr);
pg_node_view!(PgScalarArrayOpExpr, ScalarArrayOpExpr, T_ScalarArrayOpExpr);
pg_node_view!(PgBoolExpr, BoolExpr, T_BoolExpr);
pg_node_view!(PgNullTest, NullTest, T_NullTest);
pg_node_view!(PgBooleanTest, BooleanTest, T_BooleanTest);
pg_node_view!(PgRelabelType, RelabelType, T_RelabelType);
pg_node_view!(PgFuncExpr, FuncExpr, T_FuncExpr);

impl PgVar<'_> {
    #[inline]
    pub fn varno(self) -> core::ffi::c_int {
        unsafe { (*self.ptr.as_ptr()).varno }
    }

    #[inline]
    pub fn varattno(self) -> pg_sys::AttrNumber {
        unsafe { (*self.ptr.as_ptr()).varattno }
    }

    #[inline]
    pub fn varlevelsup(self) -> pg_sys::Index {
        unsafe { (*self.ptr.as_ptr()).varlevelsup }
    }

    #[inline]
    pub fn vartype(self) -> pg_sys::Oid {
        unsafe { (*self.ptr.as_ptr()).vartype }
    }

    #[inline]
    pub fn vartypmod(self) -> i32 {
        unsafe { (*self.ptr.as_ptr()).vartypmod }
    }

    #[inline]
    pub fn varcollid(self) -> pg_sys::Oid {
        unsafe { (*self.ptr.as_ptr()).varcollid }
    }
}

impl PgConst<'_> {
    #[inline]
    pub fn parts(self) -> (pg_sys::Oid, pg_sys::Oid, pg_sys::Datum, bool) {
        let node = unsafe { self.ptr.as_ref() };
        (
            node.consttype,
            node.constcollid,
            node.constvalue,
            node.constisnull,
        )
    }

    #[inline]
    pub fn typmod(self) -> i32 {
        unsafe { (*self.ptr.as_ptr()).consttypmod }
    }

    /// Read a non-NULL built-in `int4` constant.
    pub fn int4_value(self) -> Option<i32> {
        let (type_oid, _, datum, is_null) = self.parts();
        if type_oid != pg_sys::INT4OID {
            return None;
        }
        // SAFETY: the type check above makes this Const's datum an int4.
        unsafe { i32::from_datum(datum, is_null) }
    }

    /// Copy a non-NULL built-in `text` constant as server-encoding bytes.
    ///
    /// This intentionally does not assume the database encoding is UTF-8.
    pub fn text_bytes(self) -> Option<Vec<u8>> {
        let (type_oid, _, datum, is_null) = self.parts();
        if type_oid != pg_sys::TEXTOID || is_null {
            return None;
        }
        // SAFETY: this view owns a live Const datum for the current planning
        // context. PostgreSQL returns a NUL-terminated copy in that context;
        // copying the bytes makes the result independent from it.
        let ptr =
            unsafe { pg_sys::text_to_cstring(datum.cast_mut_ptr::<pg_sys::text>()) };
        Some(unsafe { std::ffi::CStr::from_ptr(ptr) }.to_bytes().to_vec())
    }
}

impl PgParam<'_> {
    #[inline]
    pub fn paramkind(self) -> pg_sys::ParamKind::Type {
        unsafe { (*self.ptr.as_ptr()).paramkind }
    }

    #[inline]
    pub fn paramid(self) -> core::ffi::c_int {
        unsafe { (*self.ptr.as_ptr()).paramid }
    }

    #[inline]
    pub fn paramtype(self) -> pg_sys::Oid {
        unsafe { (*self.ptr.as_ptr()).paramtype }
    }

    #[inline]
    pub fn paramtypmod(self) -> i32 {
        unsafe { (*self.ptr.as_ptr()).paramtypmod }
    }

    #[inline]
    pub fn paramcollid(self) -> pg_sys::Oid {
        unsafe { (*self.ptr.as_ptr()).paramcollid }
    }

    #[inline]
    pub fn key(self) -> ParamKey {
        ParamKey {
            paramkind: self.paramkind(),
            param_id: self.paramid(),
        }
    }
}

impl<'a> PgOpExpr<'a> {
    #[inline]
    pub fn comparison_op(self) -> PgComparisonOp {
        let node = unsafe { self.ptr.as_ref() };
        PgComparisonOp {
            opno: node.opno,
            opfuncid: node.opfuncid,
            opresulttype: node.opresulttype,
            opcollid: node.opcollid,
            inputcollid: node.inputcollid,
        }
    }

    #[inline]
    pub(crate) fn args_list(self) -> *mut pg_sys::List {
        unsafe { (*self.ptr.as_ptr()).args }
    }

    #[inline]
    pub fn arity(self) -> usize {
        unsafe { pg_sys::list_length(self.args_list()) as usize }
    }

    #[inline]
    pub fn binary_operands(self) -> Option<(PgExprRef<'a>, PgExprRef<'a>)> {
        if self.arity() != 2 {
            return None;
        }
        let args = self.args_list();
        let left = unsafe { pg_sys::list_nth(args, 0) } as *mut pg_sys::Expr;
        let right = unsafe { pg_sys::list_nth(args, 1) } as *mut pg_sys::Expr;
        Some((unsafe { PgExprRef::from_raw_opt(left) }?, unsafe {
            PgExprRef::from_raw_opt(right)
        }?))
    }

    pub fn builtin_starts_with_operands(
        self,
    ) -> Option<(PgExprRef<'a>, PgExprRef<'a>, pg_sys::Oid)> {
        let node = unsafe { self.ptr.as_ref() };
        if u32::from(node.opno) != pg_sys::TextPrefixOperator
            || u32::from(node.opfuncid) != pg_sys::F_STARTS_WITH
            || node.opresulttype != pg_sys::BOOLOID
            || node.opcollid != pg_sys::Oid::INVALID
        {
            return None;
        }
        let (value, prefix) = self.binary_operands()?;
        if value.type_oid() != pg_sys::TEXTOID || prefix.type_oid() != pg_sys::TEXTOID
        {
            return None;
        }
        Some((value, prefix, node.inputcollid))
    }
}

impl<'a> PgFuncExpr<'a> {
    #[inline]
    pub fn function_oid(self) -> pg_sys::Oid {
        unsafe { (*self.ptr.as_ptr()).funcid }
    }

    #[inline]
    pub fn result_type(self) -> pg_sys::Oid {
        unsafe { (*self.ptr.as_ptr()).funcresulttype }
    }

    #[inline]
    pub fn arity(self) -> usize {
        unsafe { pg_sys::list_length((*self.ptr.as_ptr()).args) as usize }
    }

    pub fn argument(self, index: usize) -> Option<PgExprRef<'a>> {
        if index >= self.arity() {
            return None;
        }
        let index = i32::try_from(index).ok()?;
        let argument = unsafe { pg_sys::list_nth((*self.ptr.as_ptr()).args, index) }
            as *mut pg_sys::Expr;
        unsafe { PgExprRef::from_raw_opt(argument) }
    }

    pub fn builtin_starts_with_operands(
        self,
    ) -> Option<(PgExprRef<'a>, PgExprRef<'a>, pg_sys::Oid)> {
        let node = unsafe { self.ptr.as_ref() };
        if u32::from(node.funcid) != pg_sys::F_STARTS_WITH
            || node.funcresulttype != pg_sys::BOOLOID
            || node.funcretset
            || node.funcvariadic
            || node.funccollid != pg_sys::Oid::INVALID
            || unsafe { pg_sys::list_length(node.args) } != 2
        {
            return None;
        }
        let value = unsafe { pg_sys::list_nth(node.args, 0) } as *mut pg_sys::Expr;
        let prefix = unsafe { pg_sys::list_nth(node.args, 1) } as *mut pg_sys::Expr;
        let value = unsafe { PgExprRef::from_raw_opt(value) }?;
        let prefix = unsafe { PgExprRef::from_raw_opt(prefix) }?;
        if value.type_oid() != pg_sys::TEXTOID || prefix.type_oid() != pg_sys::TEXTOID
        {
            return None;
        }
        Some((value, prefix, node.inputcollid))
    }

    /// Resolve one of PostgreSQL's three lossless integer widening casts and
    /// return its direct Var input.
    pub fn widened_integer_var(self) -> Option<PgVar<'a>> {
        let node = unsafe { self.ptr.as_ref() };
        if node.funcretset
            || node.funcvariadic
            || node.funccollid != pg_sys::Oid::INVALID
            || node.inputcollid != pg_sys::Oid::INVALID
            || unsafe { pg_sys::list_length(node.args) } != 1
        {
            return None;
        }
        let argument = unsafe { pg_sys::list_nth(node.args, 0) } as *mut pg_sys::Expr;
        let argument =
            unsafe { PgExprRef::from_raw_opt(argument) }?.without_relabels();
        let var = PgVar::try_from_expr(argument)?;
        PgIntegerWidening::for_function(
            node.funcid,
            var.vartype(),
            node.funcresulttype,
        )?;
        Some(var)
    }
}

impl<'a> PgScalarArrayOpExpr<'a> {
    /// True for `op ANY (array)`, false for `op ALL (array)`.
    #[inline]
    pub fn use_or(self) -> bool {
        unsafe { (*self.ptr.as_ptr()).useOr }
    }

    /// The operator applied to each element. The node stores no result type or
    /// result collation because its operator always yields boolean.
    #[inline]
    pub fn comparison_op(self) -> PgComparisonOp {
        let node = unsafe { self.ptr.as_ref() };
        PgComparisonOp {
            opno: node.opno,
            opfuncid: node.opfuncid,
            opresulttype: pg_sys::BOOLOID,
            opcollid: pg_sys::InvalidOid,
            inputcollid: node.inputcollid,
        }
    }

    /// Whether `kind` makes this node set membership: `= ANY` is IN and
    /// `<> ALL` is NOT IN. Returns whether the membership is negated.
    #[inline]
    pub fn membership_negation(self, kind: PgComparisonKind) -> Option<bool> {
        match (self.use_or(), kind) {
            (true, PgComparisonKind::Equal) => Some(false),
            (false, PgComparisonKind::NotEqual) => Some(true),
            _ => None,
        }
    }

    /// The scalar and array operands PostgreSQL supplies on every node.
    #[inline]
    pub fn operands(self) -> (PgExprRef<'a>, PgExprRef<'a>) {
        let args = unsafe { (*self.ptr.as_ptr()).args };
        let scalar = unsafe { pg_sys::list_nth(args, 0) } as *mut pg_sys::Expr;
        let array = unsafe { pg_sys::list_nth(args, 1) } as *mut pg_sys::Expr;
        (unsafe { PgExprRef::from_raw(scalar) }, unsafe {
            PgExprRef::from_raw(array)
        })
    }
}

impl PgBoolExpr<'_> {
    #[inline]
    pub fn boolop(self) -> pg_sys::BoolExprType::Type {
        unsafe { (*self.ptr.as_ptr()).boolop }
    }

    #[inline]
    pub(crate) fn args_list(self) -> *mut pg_sys::List {
        unsafe { (*self.ptr.as_ptr()).args }
    }
}

impl<'a> PgNullTest<'a> {
    #[inline]
    pub fn nulltesttype(self) -> pg_sys::NullTestType::Type {
        unsafe { (*self.ptr.as_ptr()).nulltesttype }
    }

    #[inline]
    pub fn argisrow(self) -> bool {
        unsafe { (*self.ptr.as_ptr()).argisrow }
    }

    #[inline]
    pub fn arg(self) -> Option<PgExprRef<'a>> {
        unsafe { PgExprRef::from_raw_opt((*self.ptr.as_ptr()).arg) }
    }
}

impl<'a> PgRelabelType<'a> {
    #[inline]
    pub fn arg(self) -> Option<PgExprRef<'a>> {
        unsafe { PgExprRef::from_raw_opt((*self.ptr.as_ptr()).arg) }
    }
}

impl<'a> PgBooleanTest<'a> {
    pub fn kind(self) -> BooleanTestKind {
        // SAFETY: the view was constructed from a BooleanTest node.
        match unsafe { (*self.ptr.as_ptr()).booltesttype } {
            pg_sys::BoolTestType::IS_TRUE => BooleanTestKind::IsTrue,
            pg_sys::BoolTestType::IS_NOT_TRUE => BooleanTestKind::IsNotTrue,
            pg_sys::BoolTestType::IS_FALSE => BooleanTestKind::IsFalse,
            pg_sys::BoolTestType::IS_NOT_FALSE => BooleanTestKind::IsNotFalse,
            pg_sys::BoolTestType::IS_UNKNOWN => BooleanTestKind::IsUnknown,
            pg_sys::BoolTestType::IS_NOT_UNKNOWN => BooleanTestKind::IsNotUnknown,
            _ => unreachable!("PostgreSQL BooleanTest has a valid test kind"),
        }
    }

    pub fn arg(self) -> PgExprRef<'a> {
        // SAFETY: PostgreSQL supplies the boolean operand of this test.
        unsafe { PgExprRef::from_raw((*self.ptr.as_ptr()).arg) }
    }
}
