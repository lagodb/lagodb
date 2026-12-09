//! Managed schema-evolution operations prepared against a loaded table.

use iceberg_lite::table::Table;
use iceberg_lite::transaction::{AddColumn, PreparedSchemaUpdate, Transaction};
use lagodb_core::handles::RelationHandle;

use super::super::definition::schema_builder::ManagedSchema;
use crate::error::IcebergError;
use crate::managed_table::ManagedResult;
use crate::schema::RelationLayout;

#[derive(Debug, Clone)]
enum SchemaEvolutionOp {
    AddNullableColumn { name: String },
    DropColumn { name: String },
    RenameColumn { old_name: String, new_name: String },
    DropNotNull { name: String },
}

#[derive(Debug, Default, Clone)]
pub(in crate::managed_table) struct SchemaEvolutionUpdate {
    ops: Vec<SchemaEvolutionOp>,
}

impl SchemaEvolutionUpdate {
    pub(in crate::managed_table) fn new() -> Self {
        Self { ops: Vec::new() }
    }

    #[must_use]
    pub(in crate::managed_table) fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    pub(in crate::managed_table) fn add_nullable_column(
        &mut self,
        name: impl Into<String>,
    ) {
        self.ops
            .push(SchemaEvolutionOp::AddNullableColumn { name: name.into() });
    }

    pub(in crate::managed_table) fn drop_column(&mut self, name: impl Into<String>) {
        self.ops
            .push(SchemaEvolutionOp::DropColumn { name: name.into() });
    }

    pub(in crate::managed_table) fn rename_column(
        &mut self,
        old_name: impl Into<String>,
        new_name: impl Into<String>,
    ) {
        self.ops.push(SchemaEvolutionOp::RenameColumn {
            old_name: old_name.into(),
            new_name: new_name.into(),
        });
    }

    pub(in crate::managed_table) fn drop_not_null(
        &mut self,
        name: impl Into<String>,
    ) {
        self.ops
            .push(SchemaEvolutionOp::DropNotNull { name: name.into() });
    }

    pub(super) fn preflight(&self, table: &Table) -> ManagedResult<()> {
        if !self.requires_existing_schema_preflight() {
            return Ok(());
        }
        let mut action = Transaction::new(table).update_schema();
        for op in &self.ops {
            action = match op {
                SchemaEvolutionOp::AddNullableColumn { .. } => action,
                SchemaEvolutionOp::DropColumn { name } => {
                    action.delete_column(name.as_str())
                }
                SchemaEvolutionOp::RenameColumn { old_name, new_name } => {
                    action.rename_column(old_name.as_str(), new_name.as_str())
                }
                SchemaEvolutionOp::DropNotNull { name } => {
                    action.make_column_optional(name.as_str())
                }
            };
        }
        action.prepare(table)?;
        Ok(())
    }

    pub(super) fn prepare_for_relation(
        &self,
        relation: &RelationHandle<'_>,
        table: &Table,
    ) -> ManagedResult<PreparedSchemaUpdate> {
        let layout = self
            .has_add_column()
            .then(|| RelationLayout::from_relation(relation))
            .transpose()?;
        let mut action = Transaction::new(table).update_schema();
        for op in &self.ops {
            action = match op {
                SchemaEvolutionOp::AddNullableColumn { name } => {
                    let layout = layout
                        .as_ref()
                        .expect("ADD COLUMN captures relation layout above");
                    let pg_type = layout
                        .live_column_by_name(name)
                        .ok_or_else(|| IcebergError::ColumnNotFound(name.clone()))?
                        .pg_type();
                    action.add_column(AddColumn::optional(
                        name.as_str(),
                        ManagedSchema::column_type(pg_type)?,
                    ))
                }
                SchemaEvolutionOp::DropColumn { name } => {
                    action.delete_column(name.as_str())
                }
                SchemaEvolutionOp::RenameColumn { old_name, new_name } => {
                    action.rename_column(old_name.as_str(), new_name.as_str())
                }
                SchemaEvolutionOp::DropNotNull { name } => {
                    action.make_column_optional(name.as_str())
                }
            };
        }
        Ok(action.prepare(table)?)
    }

    fn has_add_column(&self) -> bool {
        self.ops
            .iter()
            .any(|op| matches!(op, SchemaEvolutionOp::AddNullableColumn { .. }))
    }

    pub(in crate::managed_table) fn drop_column_names(
        &self,
    ) -> impl Iterator<Item = &str> {
        self.ops.iter().filter_map(|op| match op {
            SchemaEvolutionOp::DropColumn { name } => Some(name.as_str()),
            SchemaEvolutionOp::AddNullableColumn { .. }
            | SchemaEvolutionOp::RenameColumn { .. }
            | SchemaEvolutionOp::DropNotNull { .. } => None,
        })
    }

    pub(in crate::managed_table) fn has_drop_column(&self) -> bool {
        self.ops
            .iter()
            .any(|op| matches!(op, SchemaEvolutionOp::DropColumn { .. }))
    }

    pub(super) fn requires_existing_schema_preflight(&self) -> bool {
        self.ops
            .iter()
            .any(|op| !matches!(op, SchemaEvolutionOp::AddNullableColumn { .. }))
    }
}
