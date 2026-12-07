//! # lagodb-arrow
//!
//! Format-neutral PostgreSQL ⇄ Arrow interoperability shared by LagoDB's
//! storage providers, file connectors, and query runtime.
//!
//! Read and write bindings are separated by direction while sharing stateless
//! temporal and numeric primitives:
//!
//! - [`ReadBinding`] and [`ReadRepresentation`] bind Arrow fields to PostgreSQL
//!   target types for [`ReadColumnBinding`], [`ArrowColumnDecoder`], and
//!   [`PgDatumArrayReader`].
//! - [`WriteBinding`] and [`WriteRepresentation`] bind PostgreSQL source types
//!   to full Arrow `FieldRef` targets (preserving physical offset widths and
//!   timestamp timezone strings) for [`SlotWriteBuffer`], [`DatumWriteBuffer`],
//!   and [`PgDatumArrayBuilder`].
//! - [`JsonbReadBinding`] and [`JsonbWriteBinding`] compile recursive `Struct` /
//!   `List` / `Map` ↔ `jsonb` conversions without leaking write defaults into
//!   read bindings.
//! - [`scan`] provides the typed table-scan SPI and Arrow C Stream adapter.
//!
//! Semantic UTF-8 conversions validate PostgreSQL's `PG_UTF8` server encoding
//! once during binding. Conversion errors are returned as
//! [`ArrowConversionError`] and reported once at the caller's PostgreSQL FFI
//! boundary.

mod error;
mod interval;
mod jsonb;
mod read;
pub mod scan;
mod temporal;
mod write;

pub use error::{ArrowConversionError, ArrowConversionResult};
pub use jsonb::{
    JsonbReadBinding, JsonbWriteBinding, JsonbWriteDefault, JsonbWriteDefaults,
};
pub use read::{
    ArrowColumnDecoder, BoundBatch, BoundColumn, PgDatumArrayReader, ReadBinding,
    ReadColumnBinding, ReadRepresentation,
};
pub use temporal::is_pg_finite_date;
pub use write::{
    DatumWriteBuffer, PgDatumArrayBuilder, SlotWriteBuffer, SlotWriteColumnBinding,
    WriteBinding, WriteRepresentation,
};
