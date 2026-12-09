//! Immutable command and validation decisions for one mutation session.

use std::mem;

use iceberg_lite::expr::Predicate;
use iceberg_lite::spec::TableProperties;
use iceberg_lite::transaction::{
    IsolationLevel, RowDeltaValidation, RowLevelCommand,
};
use pgrx::pg_sys;

use super::row_identity::IcebergModifyScanContext;
use crate::error::IcebergError;
use crate::isolation::PgTransactionIsolation;
use crate::managed_table::ManagedResult;
use crate::write::MutationOutput;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ModifyCommand {
    Insert,
    Delete,
    Update,
    Merge,
}

impl ModifyCommand {
    pub(super) fn from_pg(cmd_type: pg_sys::CmdType::Type) -> ManagedResult<Self> {
        match cmd_type {
            pg_sys::CmdType::CMD_INSERT => Ok(Self::Insert),
            pg_sys::CmdType::CMD_DELETE => Ok(Self::Delete),
            pg_sys::CmdType::CMD_UPDATE => Ok(Self::Update),
            pg_sys::CmdType::CMD_MERGE => Ok(Self::Merge),
            _ => Err(IcebergError::NotImplemented(
                "unsupported PostgreSQL mutation command for Iceberg table",
            )
            .into()),
        }
    }

    fn row_level_command(self) -> Option<RowLevelCommand> {
        match self {
            Self::Insert => None,
            Self::Delete => Some(RowLevelCommand::Delete),
            Self::Update => Some(RowLevelCommand::Update),
            Self::Merge => Some(RowLevelCommand::Merge),
        }
    }

    pub(super) fn table_isolation_level(
        self,
        table_properties: TableProperties<'_>,
    ) -> ManagedResult<Option<IsolationLevel>> {
        Ok(match self {
            Self::Insert => None,
            Self::Delete => Some(table_properties.write_delete_isolation_level()?),
            Self::Update => Some(table_properties.write_update_isolation_level()?),
            Self::Merge => Some(table_properties.write_merge_isolation_level()?),
        })
    }
}

/// Closed conflict-validation configuration for one relation-local mutation session.
///
/// Pure inserts (`INSERT`, `COPY`) and target-less `MERGE` branches produce
/// [`Self::None`]; row-level commands bound to a target scan capture their
/// complete validation state once when the modify session opens.
#[derive(Debug, PartialEq)]
pub(super) enum PreparedMutationValidation {
    None,
    RowDelta {
        command: RowLevelCommand,
        starting_snapshot_id: Option<i64>,
        isolation_level: IsolationLevel,
        conflict_filter: Predicate,
    },
}

impl PreparedMutationValidation {
    pub(super) fn new(
        command: ModifyCommand,
        table_properties: TableProperties<'_>,
        transaction_isolation: PgTransactionIsolation,
        scan_context: Option<&IcebergModifyScanContext>,
    ) -> ManagedResult<Self> {
        let Some((row_command, table_isolation)) = command
            .row_level_command()
            .zip(command.table_isolation_level(table_properties)?)
        else {
            return Ok(Self::None);
        };
        let Some(context) = scan_context else {
            return Ok(Self::None);
        };
        Ok(Self::RowDelta {
            command: row_command,
            starting_snapshot_id: context.starting_snapshot_id,
            isolation_level: transaction_isolation.effective_iceberg(table_isolation),
            conflict_filter: context.conflict_filter.clone(),
        })
    }

    pub(super) fn take_row_delta_validation(
        &mut self,
        output: &MutationOutput,
    ) -> Option<RowDeltaValidation> {
        let plan = mem::replace(self, Self::None);
        if !output.has_delta() {
            return None;
        }
        match plan {
            Self::None => None,
            Self::RowDelta {
                command,
                starting_snapshot_id,
                isolation_level,
                conflict_filter,
            } => Some(
                RowDeltaValidation::new(command, conflict_filter, isolation_level)
                    .with_starting_snapshot_id(starting_snapshot_id)
                    .with_referenced_data_files(output.referenced_data_files()),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::rc::Rc;

    use iceberg_lite::expr::Predicate;
    use iceberg_lite::spec::TableProperties;
    use iceberg_lite::transaction::{IsolationLevel, RowLevelCommand};

    use super::super::IcebergModifyScanContext;
    use super::{ModifyCommand, PreparedMutationValidation};
    use crate::isolation::PgTransactionIsolation;
    use crate::write::MutationTaskInventory;

    #[test]
    fn commands_read_their_own_isolation_property() {
        let cases = [
            (
                TableProperties::PROPERTY_WRITE_DELETE_ISOLATION_LEVEL,
                ModifyCommand::Delete,
            ),
            (
                TableProperties::PROPERTY_WRITE_UPDATE_ISOLATION_LEVEL,
                ModifyCommand::Update,
            ),
            (
                TableProperties::PROPERTY_WRITE_MERGE_ISOLATION_LEVEL,
                ModifyCommand::Merge,
            ),
        ];

        for (snapshot_property, snapshot_command) in cases {
            let raw_properties = HashMap::from([(
                snapshot_property.to_owned(),
                "snapshot".to_owned(),
            )]);
            let properties = TableProperties::new(&raw_properties);

            for command in [
                ModifyCommand::Delete,
                ModifyCommand::Update,
                ModifyCommand::Merge,
            ] {
                let expected = if command == snapshot_command {
                    IsolationLevel::Snapshot
                } else {
                    IsolationLevel::Serializable
                };
                assert_eq!(
                    command.table_isolation_level(properties).unwrap(),
                    Some(expected)
                );
            }
        }
    }

    #[test]
    fn prepared_mutation_validation_distinguishes_independent_and_target_bound_mutations()
     {
        let raw_properties = HashMap::new();
        let properties = TableProperties::new(&raw_properties);
        let empty_scan = IcebergModifyScanContext::new(
            None,
            Predicate::AlwaysTrue,
            Rc::new(MutationTaskInventory::new(Vec::new())),
        );

        let target_bound = PreparedMutationValidation::new(
            ModifyCommand::Delete,
            properties,
            PgTransactionIsolation::ReadCommitted,
            Some(&empty_scan),
        )
        .unwrap();
        assert_eq!(
            target_bound,
            PreparedMutationValidation::RowDelta {
                command: RowLevelCommand::Delete,
                starting_snapshot_id: None,
                isolation_level: IsolationLevel::Serializable,
                conflict_filter: Predicate::AlwaysTrue,
            }
        );

        let independent = PreparedMutationValidation::new(
            ModifyCommand::Merge,
            properties,
            PgTransactionIsolation::ReadCommitted,
            None,
        )
        .unwrap();
        assert_eq!(independent, PreparedMutationValidation::None);
    }
}
