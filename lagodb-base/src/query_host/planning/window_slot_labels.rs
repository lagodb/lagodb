//! Deparse-only labels for the window results in a CustomScan's scan tuple.
//!
//! `custom_scan_tlist` keeps the WindowFuncs the engine computes until
//! `set_customscan_references` has matched the CustomScan's target list
//! against it, as `make_sort_from_pathkeys` did a PostgreSQL Sort's keys
//! above it, both by `equal()`. Once the statement is planned the list only
//! describes the scan tuple: `ExecInitCustomScan` reads its types
//! (`ExecTypeFromTL`) and EXPLAIN deparses the slots from it
//! (`set_deparse_plan`). PostgreSQL 18 deparses a WindowFunc only under the
//! WindowAgg computing it and fails anywhere else, so each WindowFunc in the
//! list is replaced by a deparse-only slot descriptor: a call of the window
//! function with its arguments, result type and collations, which nothing
//! evaluates. Every PostgreSQL version gets the same labels. EXPLAIN shows a
//! label without OVER, `count(*)` as `count()`; the engine plan shows the
//! window.

use std::ffi::c_void;
use std::ptr;

use lagodb_core::customscan::PlannedStatement;
use pgrx::{pg_guard, pg_sys};

use crate::query_host::gucs::QueryOffloadMode;
use crate::query_host::methods;

pub(in crate::query_host) struct WindowSlotLabels;

impl WindowSlotLabels {
    /// Label the window results of every query-offload CustomScan.
    ///
    /// # Safety
    ///
    /// `planned` must be the live result of this planner call, before it is
    /// executed or saved in a plan cache.
    pub(in crate::query_host) unsafe fn install(planned: *mut pg_sys::PlannedStmt) {
        // The planner builds no query-offload path in this mode.
        if QueryOffloadMode::current() == QueryOffloadMode::Off {
            return;
        }
        let scan_methods = ptr::from_ref(methods::tables().scan());
        // SAFETY: the caller passes the live result of this planner call, which
        // nothing else modifies before it is returned.
        let mut statement = unsafe { PlannedStatement::new(&mut *planned) };
        statement.for_each_custom_scan(|scan| {
            if ptr::eq(unsafe { (*scan).methods }, scan_methods) {
                unsafe { Self::label(scan) };
            }
        });
    }

    unsafe fn label(scan: *mut pg_sys::CustomScan) {
        let target_list = unsafe { (*scan).custom_scan_tlist }.cast::<pg_sys::Node>();
        if !unsafe { pg_sys::contain_window_function(target_list) } {
            return;
        }
        // The mutator builds a new list of copied TargetEntries, keeping their
        // resno, resname and resjunk, and leaves the planned nodes as they are.
        unsafe {
            (*scan).custom_scan_tlist =
                Self::relabel(target_list, ptr::null_mut()).cast();
        }
    }

    #[pg_guard]
    unsafe extern "C-unwind" fn relabel(
        node: *mut pg_sys::Node,
        context: *mut c_void,
    ) -> *mut pg_sys::Node {
        if node.is_null() {
            return ptr::null_mut();
        }
        if unsafe { (*node).type_ } != pg_sys::NodeTag::T_WindowFunc {
            return unsafe {
                pg_sys::expression_tree_mutator(
                    node,
                    Some(WindowSlotLabels::relabel),
                    context,
                )
            };
        }
        let window = unsafe { &*node.cast::<pg_sys::WindowFunc>() };
        // Window function calls never nest, so the arguments are copied as
        // they are.
        let arguments = unsafe { pg_sys::copyObjectImpl(window.args.cast()) }
            .cast::<pg_sys::List>();
        unsafe {
            pg_sys::makeFuncExpr(
                window.winfnoid,
                window.wintype,
                arguments,
                window.wincollid,
                window.inputcollid,
                pg_sys::CoercionForm::COERCE_EXPLICIT_CALL,
            )
        }
        .cast()
    }
}
