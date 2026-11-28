//! Schema-bound, recursive Arrow ⇄ JSONB conversion.
//!
//! Providers supply semantic Arrow fields (notably UUID versus fixed binary).
//! Shared recursive layout (`JsonbLayout`), read bindings (`JsonbReadBinding`),
//! and write bindings (`JsonbWriteBinding`, optionally carrying write defaults)
//! are separated so read bindings carry zero write-only state.

mod defaults;
mod read;
mod read_scalar;
mod schema;
mod write;
mod write_map;
mod write_scalar;

use arrow_schema::FieldRef;

use crate::ArrowConversionResult;

pub use defaults::{JsonbWriteDefault, JsonbWriteDefaults};
pub(crate) use read::JsonbArrayReader;
use schema::JsonbLayout;
pub(crate) use write::JsonbColumnWriter;

/// Direction-specific read binding for materializing an Arrow container column
/// (`Struct`, `List`, or `Map`) as PostgreSQL `jsonb`.
#[derive(Debug, Clone)]
pub struct JsonbReadBinding {
    layout: JsonbLayout,
}

/// Direction-specific write binding for encoding PostgreSQL `jsonb` into an
/// Arrow container column (`Struct`, `List`, or `Map`), optionally carrying
/// provider write defaults for omitted struct fields.
#[derive(Debug, Clone)]
pub struct JsonbWriteBinding {
    layout: JsonbLayout,
    defaults: Option<JsonbWriteDefaults>,
}

impl JsonbReadBinding {
    fn new(layout: JsonbLayout) -> ArrowConversionResult<Self> {
        layout.require_container()?;
        Ok(Self { layout })
    }

    pub fn from_field(field: &FieldRef) -> ArrowConversionResult<Self> {
        Self::new(JsonbLayout::from_field(field)?)
    }

    pub fn field(&self) -> &FieldRef {
        self.layout.field()
    }

    fn layout(&self) -> &JsonbLayout {
        &self.layout
    }
}

impl JsonbWriteBinding {
    fn new(layout: JsonbLayout) -> ArrowConversionResult<Self> {
        layout.require_container()?;
        Ok(Self {
            layout,
            defaults: None,
        })
    }

    pub fn from_field(field: &FieldRef) -> ArrowConversionResult<Self> {
        Self::new(JsonbLayout::from_field(field)?)
    }

    /// Attach a provider's write defaults, validating default shapes against
    /// the compiled layout once during binding construction.
    pub fn with_defaults(
        mut self,
        defaults: JsonbWriteDefaults,
    ) -> ArrowConversionResult<Self> {
        self.layout.validate_defaults(&defaults)?;
        self.defaults = Some(defaults);
        Ok(self)
    }

    pub fn field(&self) -> &FieldRef {
        self.layout.field()
    }

    fn layout(&self) -> &JsonbLayout {
        &self.layout
    }

    fn defaults(&self) -> Option<&JsonbWriteDefaults> {
        self.defaults.as_ref()
    }
}
