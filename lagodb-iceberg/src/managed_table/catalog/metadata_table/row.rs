//! Fixed 5-column heap tuple codec for `iceberg.iceberg_metadata`.

use lagodb_core::catalog::CatalogRelation;
use lagodb_core::handles::{HeapTupleGuard, HeapTupleRef};
use pgrx::prelude::TimestampWithTimeZone;
use pgrx::{FromDatum, IntoDatum, pg_sys};

use super::IcebergMetadata;
use crate::managed_table::catalog::error::MetadataCatalogError;
use crate::managed_table::{ManagedResult, ManagedTableError};

pub(super) const COLUMN_COUNT: usize = 5;

/// 1-based column numbers in `iceberg.iceberg_metadata`.
pub(super) mod column {
    pub const RELID: i16 = 1;
    pub const METADATA_LOCATION: i16 = 2;
    pub const PREVIOUS_METADATA_LOCATION: i16 = 3;
    pub const MAINTENANCE_DUE_AT: i16 = 4;
    pub const IS_PARTITIONED: i16 = 5;
}

/// Typed attribute reader over one scanned `iceberg.iceberg_metadata` tuple.
pub(super) struct MetadataTupleReader<'a> {
    catalog: &'a CatalogRelation,
    tuple: HeapTupleRef<'a>,
}

impl<'a> MetadataTupleReader<'a> {
    /// # Safety
    ///
    /// `tuple` must come from an active scan of `catalog`.
    #[inline]
    pub(super) unsafe fn new(
        catalog: &'a CatalogRelation,
        tuple: HeapTupleRef<'a>,
    ) -> Self {
        Self { catalog, tuple }
    }

    /// # Safety
    ///
    /// `attno` must identify a column in `iceberg.iceberg_metadata` whose
    /// PostgreSQL type matches `T`'s [`FromDatum`] implementation.
    #[inline]
    unsafe fn optional<T: FromDatum>(&self, attno: i16) -> Option<T> {
        // SAFETY: `self.tuple` was produced by `self.catalog` and `attno` is a
        // valid attribute in this 5-column catalog relation.
        let datum = unsafe { self.catalog.get_attr(self.tuple, attno as _)? };
        // SAFETY: `get_attr` verified the attribute is non-NULL, and the caller
        // guarantees `T` matches the column's PostgreSQL type.
        unsafe { T::from_datum(datum, false) }
    }

    /// # Safety
    ///
    /// Same as [`Self::optional`].
    unsafe fn required<T: FromDatum>(
        &self,
        attno: i16,
        field_name: &'static str,
    ) -> ManagedResult<T> {
        // SAFETY: forwarded from caller invariant.
        unsafe { self.optional::<T>(attno) }.ok_or_else(|| {
            ManagedTableError::MetadataCatalog(MetadataCatalogError::InvalidRecord(
                format!("{field_name} (attno {attno}) is null or undecodable"),
            ))
        })
    }

    pub(super) fn relid(&self) -> ManagedResult<pg_sys::Oid> {
        // SAFETY: column 1 (`relid`) is `regclass NOT NULL` (OID).
        unsafe { self.required(column::RELID, "relid") }
    }

    pub(super) fn metadata_location(&self) -> ManagedResult<String> {
        // SAFETY: column 2 (`metadata_location`) is `text NOT NULL`.
        unsafe { self.required(column::METADATA_LOCATION, "metadata_location") }
    }

    pub(super) fn previous_metadata_location(&self) -> Option<String> {
        // SAFETY: column 3 (`previous_metadata_location`) is nullable `text`.
        unsafe { self.optional(column::PREVIOUS_METADATA_LOCATION) }
    }

    pub(super) fn maintenance_due_at(&self) -> Option<pg_sys::TimestampTz> {
        // SAFETY: column 4 (`maintenance_due_at`) is nullable `timestamptz`.
        unsafe {
            self.optional::<TimestampWithTimeZone>(column::MAINTENANCE_DUE_AT)
                .map(TimestampWithTimeZone::into_inner)
        }
    }

    pub(super) fn is_partitioned(&self) -> ManagedResult<bool> {
        // SAFETY: column 5 (`is_partitioned`) is `boolean NOT NULL`.
        unsafe { self.required(column::IS_PARTITIONED, "is_partitioned") }
    }

    pub(super) fn decode(&self) -> ManagedResult<IcebergMetadata> {
        Ok(IcebergMetadata {
            relid: self.relid()?,
            metadata_location: self.metadata_location()?,
            previous_metadata_location: self.previous_metadata_location(),
            maintenance_due_at: self.maintenance_due_at(),
            is_partitioned: self.is_partitioned()?,
        })
    }
}

/// Stack-allocated `values`/`nulls` arrays for forming a 5-column metadata tuple.
pub(super) struct MetadataTupleBuilder {
    values: [pg_sys::Datum; COLUMN_COUNT],
    nulls: [bool; COLUMN_COUNT],
}

impl MetadataTupleBuilder {
    pub(super) fn new() -> Self {
        // Default every slot to SQL NULL so any unset NOT NULL column triggers
        // PostgreSQL's catalog constraint check rather than writing a zero Datum.
        Self {
            values: [pg_sys::Datum::from(0); COLUMN_COUNT],
            nulls: [true; COLUMN_COUNT],
        }
    }

    #[inline]
    pub(super) fn set<T: IntoDatum>(&mut self, attno: i16, value: Option<T>) {
        let idx = (attno - 1) as usize;
        let datum = value.into_datum();
        self.values[idx] = datum.unwrap_or(pg_sys::Datum::from(0));
        self.nulls[idx] = datum.is_none();
    }

    /// # Safety
    ///
    /// `tup_desc` must be the live 5-column descriptor of `iceberg.iceberg_metadata`.
    pub(super) unsafe fn form(
        mut self,
        tup_desc: pg_sys::TupleDesc,
    ) -> HeapTupleGuard {
        debug_assert_eq!(unsafe { (*tup_desc).natts } as usize, COLUMN_COUNT);
        // SAFETY: `values` and `nulls` have length `COLUMN_COUNT == tup_desc.natts`,
        // and `heap_form_tuple` allocates an owned tuple freed by `HeapTupleGuard`.
        unsafe {
            HeapTupleGuard::new(pg_sys::heap_form_tuple(
                tup_desc,
                self.values.as_mut_ptr(),
                self.nulls.as_mut_ptr(),
            ))
        }
    }
}

/// Stack-allocated builder for `heap_modify_tuple` over `iceberg.iceberg_metadata`.
pub(super) struct MetadataTupleUpdate {
    fields: MetadataTupleBuilder,
    repls: [bool; COLUMN_COUNT],
}

impl MetadataTupleUpdate {
    pub(super) fn new() -> Self {
        Self {
            fields: MetadataTupleBuilder::new(),
            repls: [false; COLUMN_COUNT],
        }
    }

    #[inline]
    pub(super) fn set<T: IntoDatum>(&mut self, attno: i16, value: Option<T>) {
        self.fields.set(attno, value);
        self.repls[(attno - 1) as usize] = true;
    }

    /// # Safety
    ///
    /// `tup_desc` and `old_tuple` must belong to the open `iceberg.iceberg_metadata`
    /// relation.
    pub(super) unsafe fn apply(
        mut self,
        tup_desc: pg_sys::TupleDesc,
        old_tuple: pg_sys::HeapTuple,
    ) -> HeapTupleGuard {
        debug_assert_eq!(unsafe { (*tup_desc).natts } as usize, COLUMN_COUNT);
        // SAFETY: `old_tuple` matches `tup_desc`, all three stack arrays match
        // `tup_desc.natts`, and `HeapTupleGuard` owns the returned copy.
        unsafe {
            HeapTupleGuard::new(pg_sys::heap_modify_tuple(
                old_tuple,
                tup_desc,
                self.fields.values.as_mut_ptr(),
                self.fields.nulls.as_mut_ptr(),
                self.repls.as_mut_ptr(),
            ))
        }
    }
}
