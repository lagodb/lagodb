//! ALTER TABLE parse-tree planning and Iceberg AM probes.

use std::ffi::{CStr, c_char};

use lagodb_core::hooks::HookError;
use lagodb_core::options::TableOptionAlterations;
use pgrx::pg_sys;
use pgrx::prelude::PgSqlErrorCode;

use super::column_types::ColumnDefExt;
use crate::error::IcebergError;
use crate::managed_table::catalog::IcebergAccessMethod;
use crate::managed_table::catalog::schema_evolution::SchemaEvolutionUpdate;
use crate::managed_table::options::ICEBERG_TABLE_OPTIONS;

#[derive(Debug, Clone, Copy)]
pub(super) enum AlterTableRejection {
    Unsupported(&'static str),
    InvalidUtf8ColumnName,
}

impl AlterTableRejection {
    pub(super) fn into_hook_error(self) -> HookError {
        match self {
            Self::Unsupported(message) => HookError::with_code(
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                message,
            ),
            Self::InvalidUtf8ColumnName => IcebergError::SchemaBuildError(
                "PostgreSQL column names must be valid UTF-8 for Iceberg".to_owned(),
            )
            .into(),
        }
    }
}

/// Validate a non-null PostgreSQL parse-tree column name pointer as UTF-8.
///
/// # Safety
///
/// `ptr` must be a non-null, NUL-terminated C string owned by the current
/// utility statement's parse-tree memory context.
pub(super) unsafe fn parse_tree_column_name<'a>(
    ptr: *const c_char,
) -> Result<&'a str, IcebergError> {
    debug_assert!(!ptr.is_null());
    // SAFETY: guaranteed by the caller for PostgreSQL parse-tree identifiers.
    unsafe { CStr::from_ptr(ptr) }.to_str().map_err(|_| {
        IcebergError::SchemaBuildError(
            "PostgreSQL column names must be valid UTF-8 for Iceberg".to_owned(),
        )
    })
}

#[derive(Debug, Default)]
pub(super) struct AlterTableIcebergOperations {
    pub(super) alters_table_options: bool,
    pub(super) schema_update: SchemaEvolutionUpdate,
    pub(super) rejection: Option<AlterTableRejection>,
    required_lockmode: pg_sys::LOCKMODE,
}

#[derive(Debug, Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum AlterTableSchemaPass {
    Drop,
    AddColumn,
}

#[derive(Debug)]
enum AlterTableSchemaOp {
    AddNullableColumn(String),
    DropColumn(String),
    DropNotNull(String),
}

#[derive(Debug)]
struct PlannedSchemaOp {
    pass: AlterTableSchemaPass,
    original_index: i32,
    op: AlterTableSchemaOp,
}

#[derive(Debug, Default)]
struct AlterTableSchemaPlan {
    ops: Vec<PlannedSchemaOp>,
}

/// Parse-tree probes that decide whether a DDL statement targets the Iceberg
/// AM. These live in the hook layer because they depend on PostgreSQL
/// parse-tree types; the catalog layer only owns the AM identity itself.
pub(super) struct IcebergStmtProbe;

impl IcebergStmtProbe {
    /// True iff the cluster-default `default_table_access_method` is Iceberg.
    fn default_is_iceberg() -> bool {
        // SAFETY: PostgreSQL's boot value keeps `default_table_access_method`
        // set to a valid NUL-terminated C string for the backend's lifetime.
        IcebergAccessMethod::matches_name(unsafe {
            CStr::from_ptr(pg_sys::default_table_access_method)
        })
    }

    /// True iff the user-supplied AM pointer (or the cluster default, if the
    /// pointer is null) names the Iceberg AM and that AM is installed. Without
    /// it, PostgreSQL reports the missing access method itself.
    ///
    /// # Safety
    ///
    /// If `am` is non-null it must point to a NUL-terminated C string owned by
    /// the current parse-tree context.
    unsafe fn explicit_or_default_is_iceberg(am: *const std::ffi::c_char) -> bool {
        let names_iceberg = if am.is_null() {
            Self::default_is_iceberg()
        } else {
            IcebergAccessMethod::matches_name(unsafe { CStr::from_ptr(am) })
        };
        names_iceberg && IcebergAccessMethod::oid().is_some()
    }

    pub(super) fn create_stmt_may_use_iceberg(stmt: &pg_sys::CreateStmt) -> bool {
        // A declarative partition is never managed: core's provider hierarchy
        // guard rejects an Iceberg child from pg_inherits. PG17 lets a child
        // inherit its parent's AM, so neither the statement nor the default
        // identifies it.
        if !stmt.partbound.is_null() {
            return false;
        }

        // PostgreSQL applies the default AM only to relations with storage, so
        // a root without USING stays native. pg_restore relies on this: it
        // leaves the previous table's default in place for a partitioned root.
        if !stmt.partspec.is_null() && stmt.accessMethod.is_null() {
            return false;
        }

        // SAFETY: `stmt.accessMethod` is owned by the same parse-tree node we
        // were handed by the utility hook.
        unsafe { Self::explicit_or_default_is_iceberg(stmt.accessMethod) }
    }

    pub(super) fn create_table_as_stmt_uses_iceberg(
        stmt: &pg_sys::CreateTableAsStmt,
    ) -> bool {
        // SAFETY: PostgreSQL's grammar always populates `CreateTableAsStmt.into`,
        // and `into.accessMethod` is owned by the same parse-tree node.
        let into = unsafe { &*stmt.into };
        unsafe { Self::explicit_or_default_is_iceberg(into.accessMethod) }
    }
}

impl AlterTableSchemaOp {
    fn append_to(self, update: &mut SchemaEvolutionUpdate) {
        match self {
            Self::AddNullableColumn(name) => update.add_nullable_column(name),
            Self::DropColumn(name) => update.drop_column(name),
            Self::DropNotNull(name) => update.drop_not_null(name),
        }
    }
}

impl AlterTableSchemaPlan {
    fn push(
        &mut self,
        pass: AlterTableSchemaPass,
        original_index: i32,
        op: AlterTableSchemaOp,
    ) {
        self.ops.push(PlannedSchemaOp {
            pass,
            original_index,
            op,
        });
    }

    fn into_update(mut self) -> SchemaEvolutionUpdate {
        self.ops.sort_by_key(|op| (op.pass, op.original_index));
        let mut update = SchemaEvolutionUpdate::new();
        for op in self.ops {
            op.op.append_to(&mut update);
        }
        update
    }
}

impl AlterTableIcebergOperations {
    pub(super) fn from_command_list(cmds: *mut pg_sys::List) -> Self {
        let mut result = Self::default();
        let mut schema_plan = AlterTableSchemaPlan::default();
        result.alters_table_options = unsafe {
            TableOptionAlterations::commands_contain_options(
                cmds,
                ICEBERG_TABLE_OPTIONS,
            )
        };
        if result.alters_table_options {
            // PostgreSQL cannot infer a lock level for AM-owned option names.
            // Serialize catalog replacement and rd_amcache invalidation.
            result.require_lock(pg_sys::AccessExclusiveLock as _);
        }
        for idx in 0..unsafe { pg_sys::list_length(cmds) } {
            // SAFETY: an `AlterTableStmt.cmds` list holds live `AlterTableCmd` nodes.
            let command = unsafe {
                &*pg_sys::list_nth(cmds, idx).cast::<pg_sys::AlterTableCmd>()
            };

            // CREATE TABLE LIKE expands copied defaults, generated expressions,
            // and CHECK constraints into internal ALTER subcommands. PG owns
            // their installation on the new table; they are not schema evolution.
            if unsafe { Self::is_create_table_expansion(command) } {
                continue;
            }
            match command.subtype {
                // Core's provider hierarchy guard rejects AT_SetAccessMethod,
                // and AmDdl::relation_copy_data rejects actual tablespace
                // storage migration. Both run after this hook's lookup, so
                // neither subcommand may take a weaker lock here.
                pg_sys::AlterTableType::AT_SetAccessMethod
                | pg_sys::AlterTableType::AT_SetTableSpace => {
                    result.require_lock(pg_sys::AccessExclusiveLock as _);
                }
                pg_sys::AlterTableType::AT_SetLogged
                | pg_sys::AlterTableType::AT_SetUnLogged => {
                    result.require_lock(pg_sys::AccessExclusiveLock as _);
                    result.reject_schema_operation(
                        "ALTER TABLE SET LOGGED/UNLOGGED is not supported for Iceberg relations",
                    );
                }
                pg_sys::AlterTableType::AT_AddColumn => {
                    result.require_lock(pg_sys::AccessExclusiveLock as _);
                    if let Some(op) = result.inspect_add_column(command) {
                        schema_plan.push(AlterTableSchemaPass::AddColumn, idx, op);
                    }
                }
                pg_sys::AlterTableType::AT_DropColumn => {
                    result.require_lock(pg_sys::AccessExclusiveLock as _);
                    if let Some(op) = result.inspect_drop_column(command) {
                        schema_plan.push(AlterTableSchemaPass::Drop, idx, op);
                    }
                }
                pg_sys::AlterTableType::AT_DropNotNull => {
                    result.require_lock(pg_sys::AccessExclusiveLock as _);
                    if let Some(op) = result.inspect_drop_not_null(command) {
                        schema_plan.push(AlterTableSchemaPass::Drop, idx, op);
                    }
                }
                pg_sys::AlterTableType::AT_ColumnDefault => {
                    result.require_lock(pg_sys::AccessExclusiveLock as _);
                    result.reject_schema_operation(
                        "ALTER COLUMN SET/DROP DEFAULT is not supported for Iceberg relations",
                    );
                }
                pg_sys::AlterTableType::AT_SetNotNull => {
                    result.require_lock(pg_sys::AccessExclusiveLock as _);
                    result.reject_schema_operation(
                        "ALTER COLUMN SET NOT NULL is not supported for Iceberg relations",
                    );
                }
                pg_sys::AlterTableType::AT_AlterColumnType => {
                    result.require_lock(pg_sys::AccessExclusiveLock as _);
                    result.reject_schema_operation(
                        "ALTER COLUMN TYPE is not supported for Iceberg relations",
                    );
                }
                pg_sys::AlterTableType::AT_AddConstraint => {
                    result.require_lock(Self::add_constraint_lockmode(command));
                    result.reject_schema_operation(
                        "column constraints, identity, and generated columns are not supported for Iceberg relations",
                    );
                }
                pg_sys::AlterTableType::AT_DropConstraint
                | pg_sys::AlterTableType::AT_AlterConstraint
                | pg_sys::AlterTableType::AT_AddIdentity
                | pg_sys::AlterTableType::AT_SetIdentity
                | pg_sys::AlterTableType::AT_DropIdentity
                | pg_sys::AlterTableType::AT_DropExpression => {
                    result.require_lock(pg_sys::AccessExclusiveLock as _);
                    result.reject_schema_operation(
                        "column constraints, identity, and generated columns are not supported for Iceberg relations",
                    );
                }
                #[cfg(any(feature = "pg17", feature = "pg18"))]
                pg_sys::AlterTableType::AT_SetExpression => {
                    result.require_lock(pg_sys::AccessExclusiveLock as _);
                    result.reject_schema_operation(
                        "column constraints, identity, and generated columns are not supported for Iceberg relations",
                    );
                }
                _ => {}
            }
        }

        result.schema_update = schema_plan.into_update();
        result
    }

    /// The command must be a live PostgreSQL ALTER subcommand. In
    /// expandTableLikeClause, copied CHECK constraints carry cooked_expr;
    /// user-written ADD CONSTRAINT carries raw_expr instead.
    unsafe fn is_create_table_expansion(command: &pg_sys::AlterTableCmd) -> bool {
        match command.subtype {
            pg_sys::AlterTableType::AT_CookedColumnDefault => true,
            pg_sys::AlterTableType::AT_AddConstraint => {
                let constraint =
                    unsafe { &*command.def.cast::<pg_sys::Constraint>() };
                constraint.contype == pg_sys::ConstrType::CONSTR_CHECK
                    && !constraint.cooked_expr.is_null()
            }
            _ => false,
        }
    }

    fn require_lock(&mut self, lockmode: pg_sys::LOCKMODE) {
        if lockmode > self.required_lockmode {
            self.required_lockmode = lockmode;
        }
    }

    pub(super) fn lockmode(&self) -> pg_sys::LOCKMODE {
        debug_assert!(self.has_guarded_operation());
        if self.required_lockmode == pg_sys::NoLock as pg_sys::LOCKMODE {
            pg_sys::AccessShareLock as pg_sys::LOCKMODE
        } else {
            self.required_lockmode
        }
    }

    fn add_constraint_lockmode(command: &pg_sys::AlterTableCmd) -> pg_sys::LOCKMODE {
        // SAFETY: `AT_AddConstraint` always populates `def` with a `Constraint`.
        let constraint = unsafe { &*command.def.cast::<pg_sys::Constraint>() };
        if constraint.contype == pg_sys::ConstrType::CONSTR_FOREIGN {
            pg_sys::ShareRowExclusiveLock as _
        } else {
            pg_sys::AccessExclusiveLock as _
        }
    }

    pub(super) fn has_guarded_operation(&self) -> bool {
        self.alters_table_options
            || !self.schema_update.is_empty()
            || self.rejection.is_some()
    }

    fn reject_schema_operation(&mut self, message: &'static str) {
        if self.rejection.is_none() {
            self.rejection = Some(AlterTableRejection::Unsupported(message));
        }
    }

    fn parse_column_name(&mut self, ptr: *const c_char) -> Option<String> {
        // SAFETY: PostgreSQL's grammar guarantees non-null column name pointers
        // on AT_AddColumn, AT_DropColumn, and AT_DropNotNull parse-tree nodes.
        match unsafe { parse_tree_column_name(ptr) } {
            Ok(name) => Some(name.to_owned()),
            Err(_) => {
                if self.rejection.is_none() {
                    self.rejection = Some(AlterTableRejection::InvalidUtf8ColumnName);
                }
                None
            }
        }
    }

    fn inspect_add_column(
        &mut self,
        command: &pg_sys::AlterTableCmd,
    ) -> Option<AlterTableSchemaOp> {
        if command.missing_ok {
            self.reject_schema_operation(
                "ALTER TABLE ADD COLUMN IF NOT EXISTS is not supported for Iceberg relations",
            );
            return None;
        }

        // SAFETY: PostgreSQL's grammar always populates `def` with a `ColumnDef`
        // for `AT_AddColumn`.
        let coldef = unsafe { &*command.def.cast::<pg_sys::ColumnDef>() };
        if coldef.is_serial_pseudo_type() {
            self.reject_schema_operation(
                "ALTER TABLE ADD COLUMN with SERIAL is not supported for Iceberg relations",
            );
            return None;
        }
        if coldef.is_not_null {
            self.reject_schema_operation(
                "ALTER TABLE ADD COLUMN with NOT NULL is not supported for Iceberg relations",
            );
            return None;
        }
        // Type-level defaults are checked by ManagedColumnTypes::alter after
        // resolving the declaration and confirming the relation uses Iceberg.
        if !coldef.raw_default.is_null() || !coldef.cooked_default.is_null() {
            self.reject_schema_operation(
                "ALTER TABLE ADD COLUMN with DEFAULT is not supported for Iceberg relations",
            );
            return None;
        }
        if coldef.identity != 0 {
            self.reject_schema_operation(
                "ALTER TABLE ADD COLUMN with identity is not supported for Iceberg relations",
            );
            return None;
        }
        if coldef.generated != 0 {
            self.reject_schema_operation(
                "ALTER TABLE ADD COLUMN with generated expression is not supported for Iceberg relations",
            );
            return None;
        }
        if Self::has_extra_column_constraints(coldef) {
            self.reject_schema_operation(
                "ALTER TABLE ADD COLUMN constraints are not supported for Iceberg relations",
            );
            return None;
        }

        self.parse_column_name(coldef.colname)
            .map(AlterTableSchemaOp::AddNullableColumn)
    }

    fn inspect_drop_column(
        &mut self,
        command: &pg_sys::AlterTableCmd,
    ) -> Option<AlterTableSchemaOp> {
        if command.missing_ok {
            self.reject_schema_operation(
                "ALTER TABLE DROP COLUMN IF EXISTS is not supported for Iceberg relations",
            );
            return None;
        }
        if command.behavior == pg_sys::DropBehavior::DROP_CASCADE {
            self.reject_schema_operation(
                "ALTER TABLE DROP COLUMN CASCADE is not supported for Iceberg relations",
            );
            return None;
        }

        self.parse_column_name(command.name)
            .map(AlterTableSchemaOp::DropColumn)
    }

    fn inspect_drop_not_null(
        &mut self,
        command: &pg_sys::AlterTableCmd,
    ) -> Option<AlterTableSchemaOp> {
        self.parse_column_name(command.name)
            .map(AlterTableSchemaOp::DropNotNull)
    }

    fn has_extra_column_constraints(coldef: &pg_sys::ColumnDef) -> bool {
        (0..unsafe { pg_sys::list_length(coldef.constraints) }).any(|idx| {
            // SAFETY: `ColumnDef.constraints` cells hold live `Constraint` nodes.
            let constraint = unsafe {
                &*pg_sys::list_nth(coldef.constraints, idx)
                    .cast::<pg_sys::Constraint>()
            };
            constraint.contype != pg_sys::ConstrType::CONSTR_NULL
        })
    }
}
