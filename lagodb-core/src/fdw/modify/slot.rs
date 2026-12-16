//! Provider-facing modify slot and value API.

use std::ptr;

use pgrx::memcxt::PgMemoryContexts;
use pgrx::pg_sys;

use super::contract::{ForeignModifyOperation, ForeignModifyOutcome};
use super::error::ForeignModifyError;
use super::executor::map_outcome;
use super::row_layout::ModifyRowLayout;
use super::slot_buffer::ModifySlotBuffer;
use crate::datum::Cell;
use crate::diag::PgReportError;
use crate::handles::ValidItemPointer;
use crate::tuple::{PgDatumRef, TupleSlotBatch, TupleSlotRow};

/// Mutable, relation-shaped view of a slot passed to a modify callback.
pub struct ModifySlot<'slot> {
    columns: ModifySlotBuffer,
    layout: &'slot mut ModifyRowLayout,
    relation_oid: pg_sys::Oid,
    returned_item_pointer_required: bool,
    returned_item_pointer: Option<ValidItemPointer>,
    representation_dirty: bool,
    slot_arrays_complete: bool,
}

impl<'slot> ModifySlot<'slot> {
    /// # Safety
    ///
    /// `slot` and `layout` are live executor objects for the duration of the
    /// provider callback, and the layout was built for this slot's relation.
    /// Semantic codecs are bound lazily per target column;
    /// raw-Datum providers and SQL NULL writes therefore do not incur an
    /// unrelated column's semantic capability check.
    /// `conversion_context` is the context in which provider conversions that
    /// write pass-by-reference datums must allocate. When
    /// `returned_item_pointer_required` is true, `slot` must support storing a
    /// heap tuple.
    pub(crate) unsafe fn from_raw(
        slot: *mut pg_sys::TupleTableSlot,
        conversion_context: pg_sys::MemoryContext,
        layout: &'slot mut ModifyRowLayout,
        returned_item_pointer_required: bool,
    ) -> Self {
        let relation_oid = layout.relation_oid();
        Self {
            columns: unsafe {
                ModifySlotBuffer::from_raw(slot, layout, conversion_context)
            },
            layout,
            relation_oid,
            returned_item_pointer_required,
            returned_item_pointer: None,
            representation_dirty: false,
            slot_arrays_complete: false,
        }
    }

    /// Build a returned-row view for PostgreSQL's DELETE callback. The slot
    /// supplied by PostgreSQL is intentionally empty; initialize it only when
    /// a DELETE consumer needs a provider/framework-owned returned row.
    ///
    /// # Safety
    ///
    /// `slot`, `layout`, and `conversion_context` must be live callback
    /// objects. The supplied slot may be empty; PostgreSQL's DELETE callback
    /// contract supplies the relation-shaped descriptor and arrays. When
    /// `returned_item_pointer_required` is true, `slot` must support storing a
    /// heap tuple.
    pub(crate) unsafe fn from_delete_raw(
        slot: *mut pg_sys::TupleTableSlot,
        conversion_context: pg_sys::MemoryContext,
        layout: &'slot mut ModifyRowLayout,
        returned_item_pointer_required: bool,
    ) -> Self {
        let relation_oid = layout.relation_oid();
        let columns = unsafe {
            ModifySlotBuffer::from_delete_raw(slot, layout, conversion_context)
        };
        Self {
            columns,
            layout,
            relation_oid,
            returned_item_pointer_required,
            returned_item_pointer: None,
            representation_dirty: false,
            slot_arrays_complete: true,
        }
    }
    #[inline]
    pub fn natts(&self) -> usize {
        self.columns.natts()
    }

    #[inline]
    pub fn relation_oid(&self) -> pg_sys::Oid {
        self.relation_oid
    }

    /// Raw relation-shaped slot for a synchronous provider encoder.
    ///
    /// The pointer is valid only for the current modify callback and must not
    /// be retained after the borrowed [`ModifySlot`] is dropped.
    pub fn as_raw(&self) -> *mut pg_sys::TupleTableSlot {
        self.columns.as_raw()
    }

    /// Borrow the callback's input row in the slot-first representation used
    /// by relation-bound columnar encoders.
    ///
    /// The view cannot outlive this mutable borrow, so a provider cannot retain
    /// PostgreSQL-owned datum pointers across modify callbacks. Descriptor and
    /// source-OID validation remains a Begin-time responsibility of the bound
    /// encoder; no per-datum type check is added here.
    pub fn tuple_row(&mut self) -> TupleSlotRow<'_> {
        // SAFETY: ModifySlot was constructed from this live callback slot and
        // the returned lifetime is bounded by the exclusive borrow of self.
        unsafe { TupleSlotRow::from_raw(self.columns.as_raw()) }
    }

    /// Read a provider column derived from this slot's relation metadata.
    ///
    /// # Safety
    ///
    /// `index` must identify a live, non-dropped attribute in this slot's
    /// relation layout.
    pub unsafe fn datum(&mut self, index: usize) -> PgDatumRef<'_> {
        let attr = unsafe { self.layout.attribute_unchecked(index) };
        // SAFETY: the caller supplied a relation-derived index, and the
        // callback constructor established equal slot/layout widths.
        let (datum, is_null) = unsafe { self.columns.load_datum_unchecked(index) };
        PgDatumRef::from_parts(datum, is_null, attr.type_oid, attr.type_mod, index)
    }

    /// # Safety
    ///
    /// `attno` must identify a live, non-dropped user attribute in this slot's
    /// relation layout.
    pub unsafe fn datum_by_attno(
        &mut self,
        attno: pg_sys::AttrNumber,
    ) -> PgDatumRef<'_> {
        let index = (attno as i32 - 1) as usize;
        unsafe { self.datum(index) }
    }

    /// Set one row value through Cell's type-aware conversion path.
    ///
    /// The row owns target attribute lookup, PostgreSQL memory-context switching,
    /// and the slot write. A view Cell is consumed before this method returns,
    /// so it cannot outlive the source buffer merely because it was passed
    /// through this API.
    /// # Safety
    ///
    /// `index` must identify a live, non-dropped attribute in this slot's
    /// relation layout.
    /// A widened integer cell must retain its declared PG value domain, as
    /// required by `BoundColumnDatumCodec::cell_to_datum`.
    pub unsafe fn set_cell(
        &mut self,
        index: usize,
        value: Option<Cell>,
    ) -> Result<(), ForeignModifyError> {
        let datum = match value {
            Some(cell) => {
                let codec = unsafe { self.layout.codec_for_unchecked(index) }?;
                let converted = unsafe {
                    PgMemoryContexts::For(self.columns.conversion_context())
                        .switch_to(|_| codec.cell_to_datum(cell))
                };
                Some(converted.map_err(PgReportError::from_domain_error)?)
            }
            None => None,
        };
        // SAFETY: the caller supplied a relation-derived target index; the slot
        // buffer retains PostgreSQL's lazy-deform operation.
        unsafe { self.columns.set_datum_after_deform_unchecked(index, datum) };
        self.representation_dirty = true;
        Ok(())
    }

    /// # Safety
    ///
    /// `attno` must identify a live, non-dropped user attribute in this slot's
    /// relation layout.
    pub unsafe fn set_cell_by_attno(
        &mut self,
        attno: pg_sys::AttrNumber,
        value: Option<Cell>,
    ) -> Result<(), ForeignModifyError> {
        let index = (attno as i32 - 1) as usize;
        unsafe { self.set_cell(index, value) }
    }

    /// Write a raw PostgreSQL Datum for a provider-specific representation.
    ///
    /// Providers should use set_cell for ordinary values. This method remains
    /// available for a provider that owns a PostgreSQL-specific datum
    /// construction path, but the caller must uphold the target attribute's
    /// type, typmod, memory-context, alignment, and lifetime requirements.
    ///
    /// # Safety
    ///
    /// `index` must identify a live, non-dropped attribute in this slot's
    /// relation layout. If value is Some, it must be a valid Datum for that
    /// attribute and any referenced memory must remain valid in the target
    /// slot's lifetime.
    pub unsafe fn set_raw_datum(
        &mut self,
        index: usize,
        value: Option<pg_sys::Datum>,
    ) {
        // SAFETY: the caller supplied a relation-derived target index.
        unsafe { self.columns.set_datum_after_deform_unchecked(index, value) };
        self.representation_dirty = true;
    }

    /// Write a raw Datum addressed by a one-based PostgreSQL attribute number.
    ///
    /// # Safety
    ///
    /// `attno` must identify a live, non-dropped user attribute in this slot's
    /// relation layout. The same Datum validity and lifetime requirements as
    /// set_raw_datum apply.
    pub unsafe fn set_raw_datum_by_attno(
        &mut self,
        attno: pg_sys::AttrNumber,
        value: Option<pg_sys::Datum>,
    ) {
        let index = (attno as i32 - 1) as usize;
        unsafe { self.set_raw_datum(index, value) }
    }

    pub(crate) fn set_plan_datum(
        &mut self,
        index: usize,
        datum: pg_sys::Datum,
        is_null: bool,
    ) {
        let copied = if is_null { None } else { Some(datum) };
        // SAFETY: the return layout validated the relation index at Begin, and
        // DELETE starts from a slot whose arrays are already initialized.
        unsafe {
            self.columns
                .set_datum_without_deform_unchecked(index, copied)
        };
        self.representation_dirty = true;
    }

    /// # Safety
    ///
    /// `index` must identify a live, non-dropped attribute in this slot's
    /// relation layout.
    #[inline]
    pub unsafe fn set_null(&mut self, index: usize) {
        // SAFETY: the caller supplied a relation-derived target index.
        unsafe { self.columns.set_datum_after_deform_unchecked(index, None) };
        self.representation_dirty = true;
    }

    /// Set the provider-defined ItemPointer carried by the returned row.
    /// PostgreSQL tuple-header fields are written by the framework when the
    /// returned slot is materialized.
    #[inline]
    pub fn set_returned_item_pointer(&mut self, item_pointer: &ValidItemPointer) {
        self.returned_item_pointer = Some(*item_pointer);
        self.representation_dirty = true;
    }

    pub(crate) fn finish(
        &mut self,
        return_slot_required: bool,
    ) -> Result<(), ForeignModifyError> {
        if self.returned_item_pointer_required && self.returned_item_pointer.is_none()
        {
            return Err(ForeignModifyError::framework(
                "foreign provider returned no required item-pointer identity",
            ));
        }
        if return_slot_required
            && self.representation_dirty
            && (self.returned_item_pointer_required || !self.slot_arrays_complete)
        {
            self.materialize_returned_slot();
        }
        Ok(())
    }

    /// Rebuild the physical representation used by PostgreSQL's modify slot
    /// after the provider has changed its datum arrays.
    fn materialize_returned_slot(&mut self) {
        let slot = self.columns.as_raw();
        // SAFETY: the row is callback-scoped and was built from a live slot.
        unsafe {
            if self.slot_arrays_complete {
                // DELETE starts from ExecStoreAllNullTuple, so its arrays are
                // complete already. Re-mark the slot virtual before building
                // a physical tuple for a returned ctid.
                pg_sys::ExecClearTuple(slot);
                pg_sys::ExecStoreVirtualTuple(slot);
            } else {
                // INSERT/UPDATE may preserve untouched values from a lazy
                // input tuple and therefore still need to deform it here.
                pg_sys::slot_getallattrs(slot);
            }
            let slot_context = (*slot).tts_mcxt;
            let prior_context = pg_sys::MemoryContextSwitchTo(slot_context);
            let tuple = pg_sys::heap_form_tuple(
                (*slot).tts_tupleDescriptor,
                (*slot).tts_values,
                (*slot).tts_isnull,
            );
            pg_sys::MemoryContextSwitchTo(prior_context);
            (*(*tuple).t_data).t_choice.t_heap.t_xmin = 0.into();
            (*(*tuple).t_data).t_choice.t_heap.t_xmax = 0.into();
            (*(*tuple).t_data).t_choice.t_heap.t_field3.t_cid = 0;
            if let Some(item_pointer) = self.returned_item_pointer {
                (*tuple).t_self = item_pointer.to_pg_sys();
                (*(*tuple).t_data).t_ctid = item_pointer.to_pg_sys();
            }
            pg_sys::ExecForceStoreHeapTuple(tuple, slot, true);
            if !self.slot_arrays_complete {
                // Preserve the existing INSERT/UPDATE post-materialization
                // state; DELETE's complete virtual arrays do not need this.
                pg_sys::slot_getallattrs(slot);
            }
        }
        self.representation_dirty = false;
    }
}

/// Callback-scoped view of the slots supplied to `ExecForeignBatchInsert`.
///
/// PostgreSQL continues to own every input slot and its pointer array, and
/// later clears and drops every entry in that array. Accepted rows are either
/// acknowledged as a whole via [`Self::tuple_batch`] +
/// [`Self::accept_all_input_slots`], or compacted into the leading prefix in
/// place by swapping slot pointers via [`Self::process_each`] /
/// [`Self::process_each_with`], keeping the input array a permutation of the
/// original slots so PostgreSQL never loses or double-frees a slot.
/// The accepted-row count is kept separately because PostgreSQL consumes it
/// even when no returned slot is required.
pub struct ForeignInsertBatch<'layout> {
    slots: *mut *mut pg_sys::TupleTableSlot,
    len: usize,
    layout: &'layout mut ModifyRowLayout,
    conversion_context: pg_sys::MemoryContext,
    returned_item_pointer_required: bool,
    return_slot_required: bool,
    processed: bool,
    accepted_rows: usize,
}

impl<'layout> ForeignInsertBatch<'layout> {
    /// # Safety
    ///
    /// PostgreSQL supplies a live array of `len` relation-shaped slots and a
    /// conversion context valid for the callback. `layout` must describe the
    /// same relation and remain live until the batch is finished.
    pub(crate) unsafe fn from_raw(
        slots: *mut *mut pg_sys::TupleTableSlot,
        len: usize,
        layout: &'layout mut ModifyRowLayout,
        conversion_context: pg_sys::MemoryContext,
        returned_item_pointer_required: bool,
        return_slot_required: bool,
    ) -> Self {
        Self {
            slots,
            len,
            layout,
            conversion_context,
            returned_item_pointer_required,
            return_slot_required,
            processed: false,
            accepted_rows: 0,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Whether the PostgreSQL executor requires the provider to return a
    /// relation-shaped slot after each accepted row.
    #[inline]
    pub fn return_slot_required(&self) -> bool {
        self.return_slot_required
    }

    /// Borrow all callback-scoped input slots as a [`TupleSlotBatch`] for a
    /// format-native batch writer.
    ///
    /// The returned view cannot outlive this borrow of the batch, preserving
    /// PostgreSQL's callback-scoped slot ownership without constructing per-row
    /// [`ModifySlot`] wrappers.
    #[inline]
    pub fn tuple_batch(&self) -> TupleSlotBatch<'_> {
        if self.len == 0 {
            TupleSlotBatch::empty()
        } else {
            // SAFETY: PostgreSQL supplied a live array of `self.len`
            // relation-shaped slots for this callback, and the returned
            // lifetime is bounded by `&self`.
            unsafe { TupleSlotBatch::from_raw(self.slots, self.len) }
        }
    }

    /// Accept every original input slot unmodified after a whole-batch
    /// provider write succeeds.
    ///
    /// PostgreSQL's input slot array already holds every relation-shaped slot
    /// in order, so both no-return paths and `AFTER ROW` triggers consume the
    /// original prefix directly without copying slot pointers.
    pub fn accept_all_input_slots(&mut self) -> Result<(), ForeignModifyError> {
        if self.returned_item_pointer_required {
            return Err(ForeignModifyError::framework(
                "whole-batch accept cannot satisfy a required returned item pointer",
            ));
        }
        if self.processed {
            return Err(ForeignModifyError::framework(
                "whole-batch accept cannot be combined with another batch processing path",
            ));
        }
        self.processed = true;
        self.accepted_rows = self.len;
        Ok(())
    }

    /// Process every input slot with the ordinary row contract and retain all
    /// rows whose provider outcome is [`ForeignModifyOutcome::Applied`].
    ///
    /// This method is the correctness-preserving default for providers that
    /// have not implemented a format-native batch encoder. It keeps the
    /// callback and state lifecycle at batch scope; it does not add a format
    /// lookup, catalog lookup, or allocation to the individual row operation.
    pub fn process_each<F>(&mut self, operation: F) -> Result<(), ForeignModifyError>
    where
        F: FnMut(
            usize,
            &mut ModifySlot<'_>,
        ) -> Result<ForeignModifyOutcome, ForeignModifyError>,
    {
        self.process_each_with(operation, |error| error)
    }

    /// Process every input slot while allowing an adapter to preserve its own
    /// provider error type. Framework errors are converted through
    /// `map_framework_error`.
    pub fn process_each_with<E, F, M>(
        &mut self,
        mut operation: F,
        mut map_framework_error: M,
    ) -> Result<(), E>
    where
        F: FnMut(usize, &mut ModifySlot<'_>) -> Result<ForeignModifyOutcome, E>,
        M: FnMut(ForeignModifyError) -> E,
    {
        if self.processed {
            return Err(map_framework_error(ForeignModifyError::framework(
                "per-row batch processing cannot be invoked more than once per batch",
            )));
        }
        self.processed = true;
        let return_slot_required = self.return_slot_required;
        for index in 0..self.len {
            let returned_slot = unsafe {
                self.with_slot_unchecked(index, |slot| {
                    let outcome = operation(index, slot)?;
                    map_outcome(
                        ForeignModifyOperation::Insert,
                        None,
                        return_slot_required,
                        slot,
                        outcome,
                    )
                    .map_err(&mut map_framework_error)
                })?
            };
            if !returned_slot.is_null() {
                if self.accepted_rows != index {
                    // `map_outcome` returns either null or the original input
                    // slot at `index`. Swapping pointers compacts accepted rows
                    // into the prefix while keeping `slots[..self.len]` a
                    // permutation of PostgreSQL's owned slots (preserving
                    // cleanup and `ExecDropSingleTupleTableSlot` ownership even
                    // if a later row errors).
                    // SAFETY: `self.accepted_rows < index < self.len`, so both
                    // entries are distinct valid elements of PostgreSQL's
                    // callback-scoped slot pointer array.
                    unsafe {
                        ptr::swap(
                            self.slots.add(self.accepted_rows),
                            self.slots.add(index),
                        );
                    }
                }
                self.accepted_rows += 1;
            }
        }
        Ok(())
    }

    /// Runs one provider operation against an input slot without performing a
    /// per-call bounds or relation-shape check.
    ///
    /// # Safety
    ///
    /// `index` must be less than [`Self::len`]. The PostgreSQL callback contract
    /// must hold for the slot at that index, and the provider must not retain
    /// the `ModifySlot` or any borrow derived from it after `operation` returns.
    unsafe fn with_slot_unchecked<R, E>(
        &mut self,
        index: usize,
        operation: impl FnOnce(&mut ModifySlot<'_>) -> Result<R, E>,
    ) -> Result<R, E> {
        let slot = unsafe { *self.slots.add(index) };
        let mut row = unsafe {
            ModifySlot::from_raw(
                slot,
                self.conversion_context,
                self.layout,
                self.returned_item_pointer_required,
            )
        };
        operation(&mut row)
    }

    pub(crate) fn finish(self) -> (*mut *mut pg_sys::TupleTableSlot, usize) {
        (self.slots, self.accepted_rows)
    }
}
