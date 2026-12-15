//! Float to NUMERIC conversion that keeps distinct float numbers distinct.

use std::ffi::{c_char, c_int};

use pgrx::pg_sys;

unsafe extern "C-unwind" {
    // common/shortest_dec.h: these write into caller-owned buffers and neither
    // allocate nor raise PG errors. They are not included in pgrx's bindings.
    fn float_to_shortest_decimal_buf(value: f32, result: *mut c_char) -> c_int;
    fn double_to_shortest_decimal_buf(value: f64, result: *mut c_char) -> c_int;
    // DirectFunctionCall needs the native C entry point, not a Rust wrapper.
    #[link_name = "numeric_in"]
    fn pg_numeric_in(fcinfo: pg_sys::FunctionCallInfo) -> pg_sys::Datum;
}

/// The NUMERIC whose text is PostgreSQL's shortest round-trip output of
/// `value` (`float8out` and `float4out` with `extra_float_digits > 0`).
///
/// `float4_numeric`/`float8_numeric` round to FLT_DIG/DBL_DIG digits
/// instead, which maps distinct floats to one NUMERIC: 10^16 and 10^16 + 2
/// both become 10000000000000000. The shortest output reads back as the same
/// float, so distinct finite floats and the two infinities stay distinct
/// NUMERIC values, whatever the session's `extra_float_digits`. PostgreSQL
/// writes every NaN, whatever its bits, as `NaN`, which becomes NUMERIC's one
/// NaN; NUMERIC has no negative zero, so -0 becomes 0, as the casts do. The
/// output text and the `numeric_in` call frame stay on the stack.
///
/// # Safety
///
/// PostgreSQL must be active on this thread with the destination memory
/// context current; the returned Numeric is allocated there. When
/// `single_precision` is true, `value` must originate from a float4. Errors
/// propagate to the caller's PostgreSQL error boundary.
pub unsafe fn numeric_from_float(
    value: f64,
    single_precision: bool,
) -> pg_sys::Datum {
    let mut text = [0 as c_char; 32];
    // SAFETY: the shortest forms need at most 16/25 bytes including NUL,
    // "-Infinity" included.
    unsafe {
        if single_precision {
            float_to_shortest_decimal_buf(value as f32, text.as_mut_ptr());
        } else {
            double_to_shortest_decimal_buf(value, text.as_mut_ptr());
        }
    }
    // SAFETY: the shortest output is valid NUMERIC input. numeric_in needs no
    // FmgrInfo and allocates a non-NULL Numeric in the current context. The
    // stack buffer stays live through parsing; Numeric does not borrow it.
    unsafe {
        pg_sys::DirectFunctionCall3Coll(
            Some(pg_numeric_in),
            pg_sys::InvalidOid,
            pg_sys::Datum::from(text.as_ptr()),
            pg_sys::Datum::from(pg_sys::InvalidOid),
            pg_sys::Datum::from(-1_i32),
        )
    }
}
