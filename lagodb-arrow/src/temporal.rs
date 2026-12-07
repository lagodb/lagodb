//! PostgreSQL ⇄ Arrow temporal value math.
//!
//! Stateless conversions shared by the scalar/container readers, writers, and
//! nested JSONB codecs. Shared PG↔Unix epoch shifts live in
//! `lagodb_core::datum`.

use lagodb_core::datum::{
    PG_EPOCH_DAYS_DIFF, PG_EPOCH_USECS_DIFF, pg_epoch_days_to_unix_days,
    pg_epoch_micros_to_unix_micros,
};
use pgrx::datum::USECS_PER_DAY;
use pgrx::pg_sys;

use crate::error::{ArrowConversionError, ArrowConversionResult};

// Finite PostgreSQL date/timestamp bounds (`IS_VALID_DATE` and
// `IS_VALID_TIMESTAMP` in `datatype/timestamp.h`), shifted into Unix-epoch
// Arrow units so each read performs a single range check without calling
// `pgrx`'s `DATE_NOT_FINITE!`/`TIMESTAMP_NOT_FINITE!` + `IS_VALID_*!` wrappers.
const PG_MIN_DATE: pg_sys::DateADT =
    pg_sys::DATETIME_MIN_JULIAN as i32 - pg_sys::POSTGRES_EPOCH_JDATE as i32;
const PG_END_DATE: pg_sys::DateADT =
    (pg_sys::DATE_END_JULIAN - pg_sys::POSTGRES_EPOCH_JDATE) as i32;

const ARROW_MIN_DATE: i32 = PG_MIN_DATE + PG_EPOCH_DAYS_DIFF;
const ARROW_END_DATE: i32 = PG_END_DATE + PG_EPOCH_DAYS_DIFF;

const ARROW_MIN_TIMESTAMP_MICROS: i64 = pg_sys::MIN_TIMESTAMP + PG_EPOCH_USECS_DIFF;
const _: () = assert!(i64::MAX - PG_EPOCH_USECS_DIFF < pg_sys::END_TIMESTAMP);

/// Whether `arrow_days`, a date in Arrow's Unix-epoch days, is a finite
/// PostgreSQL date (`IS_VALID_DATE`). Day arithmetic does not depend on the
/// epoch, so a sum of Arrow days is checked here as PostgreSQL checks its own.
#[inline]
pub const fn is_pg_finite_date(arrow_days: i32) -> bool {
    ARROW_MIN_DATE <= arrow_days && arrow_days < ARROW_END_DATE
}

#[inline]
pub(crate) fn pg_date_from_arrow_days(
    arrow_days: i32,
) -> ArrowConversionResult<pg_sys::DateADT> {
    if !is_pg_finite_date(arrow_days) {
        return Err(ArrowConversionError::datetime_out_of_range(format!(
            "date value {arrow_days} days is outside PostgreSQL date range"
        )));
    }
    Ok(arrow_days - PG_EPOCH_DAYS_DIFF)
}

/// PostgreSQL's `-infinity` and `infinity` dates have no Arrow date. Every
/// finite PostgreSQL date fits the shifted `i32`, so a valid `DateADT` fails
/// only as an infinity.
#[inline]
pub(crate) fn arrow_days_from_pg_date(
    pg_days: pg_sys::DateADT,
) -> ArrowConversionResult<i32> {
    pg_epoch_days_to_unix_days(pg_days).ok_or_else(|| {
        ArrowConversionError::datetime_out_of_range(
            "PostgreSQL date infinity has no Arrow date value",
        )
    })
}

/// Arrow `Time64(Microsecond)` requires `[0, USECS_PER_DAY)` (`Schema.fbs`),
/// whereas PostgreSQL `time` also admits `24:00:00` (`USECS_PER_DAY`). Enforce
/// the half-open Arrow domain explicitly so read and write boundaries agree.
#[inline]
pub(crate) fn pg_time_micros_from_arrow(
    micros: i64,
) -> ArrowConversionResult<pg_sys::TimeADT> {
    if !(0..USECS_PER_DAY).contains(&micros) {
        return Err(ArrowConversionError::datetime_out_of_range(format!(
            "time value {micros} microseconds is outside the Arrow time range"
        )));
    }
    Ok(micros)
}

/// PG includes `24:00:00`; Arrow `Time64` excludes the end-of-day boundary.
/// All other PG time values already satisfy the Arrow range.
#[inline]
pub(crate) fn arrow_time_from_pg_time(
    micros: pg_sys::TimeADT,
) -> ArrowConversionResult<i64> {
    if micros == USECS_PER_DAY {
        return Err(ArrowConversionError::datetime_out_of_range(
            "PostgreSQL time 24:00:00 is outside the Arrow time range",
        ));
    }
    Ok(micros)
}

#[inline]
pub(crate) fn pg_timestamp_from_unix_micros(
    unix_micros: i64,
) -> ArrowConversionResult<pg_sys::Timestamp> {
    if unix_micros < ARROW_MIN_TIMESTAMP_MICROS {
        return Err(ArrowConversionError::datetime_out_of_range(format!(
            "timestamp value {unix_micros} microseconds is outside PostgreSQL range"
        )));
    }
    Ok(unix_micros - PG_EPOCH_USECS_DIFF)
}

/// PostgreSQL's `-infinity` and `infinity` timestamps have no Arrow timestamp.
#[inline]
pub(crate) fn unix_micros_from_timestamp(
    pg_micros: i64,
) -> ArrowConversionResult<i64> {
    pg_epoch_micros_to_unix_micros(pg_micros).ok_or_else(|| {
        if matches!(pg_micros, pg_sys::Timestamp::MIN | pg_sys::Timestamp::MAX) {
            ArrowConversionError::datetime_out_of_range(
                "PostgreSQL timestamp infinity has no Arrow timestamp value",
            )
        } else {
            ArrowConversionError::datetime_out_of_range(format!(
                "PostgreSQL timestamp value {pg_micros} microseconds overflows Unix epoch"
            ))
        }
    })
}

/// Convert PG-epoch microseconds to Unix-epoch nanoseconds. PostgreSQL stores
/// microsecond resolution, so the result is always a multiple of 1000.
#[inline]
pub(crate) fn unix_nanos_from_timestamp(
    pg_micros: i64,
) -> ArrowConversionResult<i64> {
    let unix_micros = unix_micros_from_timestamp(pg_micros)?;
    unix_micros.checked_mul(1_000).ok_or_else(|| {
        ArrowConversionError::datetime_out_of_range(format!(
            "PostgreSQL timestamp value {pg_micros} microseconds overflows the i64 \
             nanosecond range"
        ))
    })
}

/// Convert Unix-epoch nanoseconds to microseconds with floor division, so
/// chronological order is preserved for negative (pre-epoch) timestamps and
/// `read(write(x)) == x` holds.
#[inline]
pub(crate) fn unix_micros_from_nanos(unix_nanos: i64) -> i64 {
    unix_nanos.div_euclid(1_000)
}
