//! Directional Arrow → PostgreSQL read bindings, representations, and batch
//! decoders.

mod binding;
mod decoder;
mod list;
mod reader;
mod scalar;

pub use binding::{ReadBinding, ReadRepresentation};
pub use decoder::{
    ArrowColumnDecoder, BoundBatch, BoundColumn, PgDatumArrayReader,
    ReadColumnBinding,
};
