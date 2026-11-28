//! Constants and epoch shifts shared by PostgreSQL and Unix temporal representations.

use pgrx::pg_sys::{self, POSTGRES_EPOCH_JDATE, UNIX_EPOCH_JDATE};

/// PostgreSQL epoch (2000-01-01) minus Unix epoch (1970-01-01) in days.
pub const PG_EPOCH_DAYS_DIFF: i32 = (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) as i32;

/// PostgreSQL epoch (2000-01-01) minus Unix epoch (1970-01-01) in microseconds.
pub const PG_EPOCH_USECS_DIFF: i64 =
    (PG_EPOCH_DAYS_DIFF as i64) * pgrx::datum::USECS_PER_DAY;

/// Convert PostgreSQL-epoch days (since 2000-01-01) to Unix-epoch days (since
/// 1970-01-01).
///
/// Returns `None` for PostgreSQL's `-infinity` and `infinity`
/// (`DATE_NOT_FINITE` in `utils/date.h`), which have no Unix-epoch day, and on
/// `i32` overflow: `infinity` overflows the shift, and `-infinity` would
/// otherwise become a finite day about 5.9 million years BC.
#[inline]
pub fn pg_epoch_days_to_unix_days(pg_days: i32) -> Option<i32> {
    if pg_days == pg_sys::DateADT::MIN {
        return None;
    }
    pg_days.checked_add(PG_EPOCH_DAYS_DIFF)
}

/// Convert PostgreSQL-epoch microseconds (since 2000-01-01) to Unix-epoch
/// microseconds (since 1970-01-01).
///
/// Returns `None` for PostgreSQL's `-infinity` and `infinity`
/// (`TIMESTAMP_NOT_FINITE` in `datatype/timestamp.h`), which have no Unix-epoch
/// instant, and on `i64` overflow: `infinity` overflows the shift, and
/// `-infinity` would otherwise become an instant about 290,000 years BC.
#[inline]
pub fn pg_epoch_micros_to_unix_micros(pg_micros: i64) -> Option<i64> {
    if pg_micros == pg_sys::Timestamp::MIN {
        return None;
    }
    pg_micros.checked_add(PG_EPOCH_USECS_DIFF)
}
