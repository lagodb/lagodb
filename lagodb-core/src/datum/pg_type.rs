//! PostgreSQL type metadata used while binding storage codecs.

use std::ffi::CStr;

use pgrx::{PgTupleDesc, pg_sys};

/// A declared type, including typmods inherited from a domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgType {
    pub oid: pg_sys::Oid,
    pub typmod: i32,
}

#[derive(Debug, Clone)]
pub struct PgCompositeField {
    /// Physical attribute index, including positions occupied by dropped fields.
    pub index: usize,
    pub name: String,
    pub pg_type: PgType,
}

impl PgType {
    pub const fn new(oid: pg_sys::Oid, typmod: i32) -> Self {
        Self { oid, typmod }
    }

    /// PostgreSQL's display spelling, including any typmod (`numeric(8,2)`),
    /// as core diagnostics report type mismatches.
    pub fn display_name(self) -> String {
        // SAFETY: the caller supplies a catalog type on the backend thread;
        // PostgreSQL returns a current-context C string that is copied now.
        let name = unsafe { pg_sys::format_type_with_typemod(self.oid, self.typmod) };
        unsafe { CStr::from_ptr(name) }
            .to_string_lossy()
            .into_owned()
    }

    pub fn base(self) -> Self {
        if self.is_builtin_non_domain() {
            return self;
        }
        let mut typmod = self.typmod;
        // SAFETY: the caller supplies a catalog type on the backend thread.
        let oid = unsafe { pg_sys::getBaseTypeAndTypmod(self.oid, &mut typmod) };
        Self { oid, typmod }
    }

    pub fn element(self) -> Option<Self> {
        let base = self.base();
        if let Some(elem_oid) = base.builtin_array_element_oid() {
            return Some(Self::new(elem_oid, base.typmod));
        }
        if base.is_builtin_non_domain() {
            return None;
        }
        let oid = unsafe { pg_sys::get_element_type(base.oid) };
        (oid != pg_sys::InvalidOid).then_some(Self::new(oid, base.typmod))
    }

    pub fn is_composite(self) -> bool {
        let base = self.base();
        if base.is_builtin_non_domain() {
            return false;
        }
        unsafe { pg_sys::get_typtype(base.oid) as u8 == pg_sys::TYPTYPE_COMPOSITE }
    }

    pub fn is_enum(self) -> bool {
        unsafe { pg_sys::get_typtype(self.oid) as u8 == pg_sys::TYPTYPE_ENUM }
    }

    /// PostgreSQL object identifiers share an unsigned 32-bit representation.
    /// Their display names are search_path-dependent and are not an identity.
    pub fn is_object_id(self) -> bool {
        matches!(
            self.oid,
            pg_sys::OIDOID
                | pg_sys::REGPROCOID
                | pg_sys::REGPROCEDUREOID
                | pg_sys::REGOPEROID
                | pg_sys::REGOPERATOROID
                | pg_sys::REGCLASSOID
                | pg_sys::REGTYPEOID
                | pg_sys::REGCONFIGOID
                | pg_sys::REGDICTIONARYOID
                | pg_sys::REGNAMESPACEOID
                | pg_sys::REGROLEOID
                | pg_sys::REGCOLLATIONOID
        )
    }

    /// Snapshot live attributes without retaining a typcache pointer in a plan.
    pub fn composite_fields(self) -> Vec<PgCompositeField> {
        let base = self.base();
        // lookup_rowtype_tupdesc acquires the reference released by PgTupleDesc.
        let desc = unsafe {
            PgTupleDesc::from_pg(pg_sys::lookup_rowtype_tupdesc(
                base.oid,
                base.typmod,
            ))
        };
        desc.iter()
            .enumerate()
            .filter(|(_, attr)| !attr.attisdropped)
            .map(|(index, attr)| PgCompositeField {
                index,
                name: unsafe { CStr::from_ptr(attr.attname.data.as_ptr()) }
                    .to_string_lossy()
                    .into_owned(),
                pg_type: Self::new(attr.atttypid, attr.atttypmod),
            })
            .collect()
    }

    /// Bootstrap scalar and true-array OIDs have `typtype = TYPTYPE_BASE` and
    /// fixed `typelem` mappings in `pg_type.dat`, so resolving them directly
    /// avoids `SearchSysCache` calls on the backend and requires no live
    /// backend in host unit tests. Domains, user arrays, and composites fall
    /// back to PostgreSQL's syscache functions.
    #[inline]
    fn is_builtin_non_domain(self) -> bool {
        matches!(
            self.oid,
            pg_sys::BOOLOID
                | pg_sys::CHAROID
                | pg_sys::INT2OID
                | pg_sys::INT4OID
                | pg_sys::INT8OID
                | pg_sys::FLOAT4OID
                | pg_sys::FLOAT8OID
                | pg_sys::TEXTOID
                | pg_sys::VARCHAROID
                | pg_sys::BPCHAROID
                | pg_sys::NAMEOID
                | pg_sys::JSONOID
                | pg_sys::JSONBOID
                | pg_sys::BYTEAOID
                | pg_sys::UUIDOID
                | pg_sys::NUMERICOID
                | pg_sys::DATEOID
                | pg_sys::TIMEOID
                | pg_sys::TIMESTAMPOID
                | pg_sys::TIMESTAMPTZOID
                | pg_sys::INTERVALOID
        ) || self.is_object_id()
            || self.builtin_array_element_oid().is_some()
    }

    #[inline]
    fn builtin_array_element_oid(self) -> Option<pg_sys::Oid> {
        Some(match self.oid {
            pg_sys::BOOLARRAYOID => pg_sys::BOOLOID,
            pg_sys::INT2ARRAYOID => pg_sys::INT2OID,
            pg_sys::INT4ARRAYOID => pg_sys::INT4OID,
            pg_sys::INT8ARRAYOID => pg_sys::INT8OID,
            pg_sys::FLOAT4ARRAYOID => pg_sys::FLOAT4OID,
            pg_sys::FLOAT8ARRAYOID => pg_sys::FLOAT8OID,
            pg_sys::TEXTARRAYOID => pg_sys::TEXTOID,
            pg_sys::VARCHARARRAYOID => pg_sys::VARCHAROID,
            pg_sys::BPCHARARRAYOID => pg_sys::BPCHAROID,
            pg_sys::NAMEARRAYOID => pg_sys::NAMEOID,
            pg_sys::JSONARRAYOID => pg_sys::JSONOID,
            pg_sys::JSONBARRAYOID => pg_sys::JSONBOID,
            pg_sys::BYTEAARRAYOID => pg_sys::BYTEAOID,
            pg_sys::UUIDARRAYOID => pg_sys::UUIDOID,
            pg_sys::NUMERICARRAYOID => pg_sys::NUMERICOID,
            pg_sys::DATEARRAYOID => pg_sys::DATEOID,
            pg_sys::TIMEARRAYOID => pg_sys::TIMEOID,
            pg_sys::TIMESTAMPARRAYOID => pg_sys::TIMESTAMPOID,
            pg_sys::TIMESTAMPTZARRAYOID => pg_sys::TIMESTAMPTZOID,
            pg_sys::INTERVALARRAYOID => pg_sys::INTERVALOID,
            pg_sys::OIDARRAYOID => pg_sys::OIDOID,
            _ => return None,
        })
    }
}
