# Managed Iceberg schema evolution locking, rollback, and catalog CAS retry:
# - Uncommitted ALTER TABLE ADD COLUMN + INSERT holds AccessExclusiveLock and
#   blocks concurrent SELECT until COMMIT or ROLLBACK.
# - On COMMIT, blocked readers and observers atomically see the evolved column
#   and new rows; on ROLLBACK, both pg_attribute and table data stay unchanged.
# - A concurrent catalog tuple update on iceberg.iceberg_metadata (such as a
#   maintenance_due_at deferral) forces PreCommit CAS conflict during ALTER TABLE
#   publication; commit_all rebases and replays the staged schema + data actions.
# - Cross-DataEpoch DML split by ALTER TABLE ADD COLUMN on an initially empty
#   table (INSERT -> ADD COLUMN -> DELETE) validates prior-epoch data files and
#   Serializable rules without false self-conflict across CAS replay.

setup
{
  CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;
  CREATE SCHEMA IF NOT EXISTS schema_evolution_iso;

  CREATE TABLE schema_evolution_iso.t (id integer)
    USING iceberg WITH (autovacuum_enabled = off);
  INSERT INTO schema_evolution_iso.t VALUES (1);
}

teardown
{
  DROP SCHEMA IF EXISTS schema_evolution_iso CASCADE;
}

session s1
step s1_begin     { BEGIN; }
step s1_setup_empty
{
  CREATE TABLE schema_evolution_iso.empty_t (id integer)
    USING iceberg WITH (autovacuum_enabled = off);
}
step s1_add_col       { ALTER TABLE schema_evolution_iso.t ADD COLUMN extra integer; }
step s1_insert        { INSERT INTO schema_evolution_iso.t (id, extra) VALUES (2, 20); }
step s1_insert_empty  { INSERT INTO schema_evolution_iso.empty_t VALUES (1), (2); }
step s1_add_col_empty { ALTER TABLE schema_evolution_iso.empty_t ADD COLUMN extra integer; }
step s1_delete_empty  { DELETE FROM schema_evolution_iso.empty_t WHERE id = 1; }
step s1_commit        { COMMIT; }
step s1_rollback      { ROLLBACK; }

session s2
step s2_begin     { BEGIN; }
step s2_select_id { SELECT id FROM schema_evolution_iso.t ORDER BY id; }
step s2_touch_meta
{
  UPDATE iceberg.iceberg_metadata
  SET maintenance_due_at = 'infinity'
  WHERE relid = 'schema_evolution_iso.t'::regclass;
}
step s2_touch_empty_meta
{
  UPDATE iceberg.iceberg_metadata
  SET maintenance_due_at = 'infinity'
  WHERE relid = 'schema_evolution_iso.empty_t'::regclass;
}
step s2_commit    { COMMIT; }

session obs
step obs_cols
{
  SELECT string_agg(attname, ',' ORDER BY attnum) AS cols
  FROM pg_attribute
  WHERE attrelid = 'schema_evolution_iso.t'::regclass
    AND attnum > 0
    AND NOT attisdropped;
}
step obs_rows_evolved { SELECT id, extra FROM schema_evolution_iso.t ORDER BY id; }
step obs_rows_base    { SELECT id FROM schema_evolution_iso.t ORDER BY id; }
step obs_empty_rows   { SELECT id, extra FROM schema_evolution_iso.empty_t ORDER BY id; }

# Uncommitted ADD COLUMN + INSERT blocks concurrent SELECT until COMMIT, after
# which the evolved column and both rows become visible atomically.
permutation s1_begin s1_add_col s1_insert s2_select_id s1_commit obs_cols obs_rows_evolved

# Rolled-back ADD COLUMN + INSERT blocks concurrent SELECT until ROLLBACK,
# leaving pg_attribute and the table's original row intact.
permutation s1_begin s1_add_col s1_insert s2_select_id s1_rollback obs_cols obs_rows_base

# Concurrent metadata tuple update blocks ALTER TABLE + INSERT at cas_update;
# once s2 commits, s1 rebases and replays both staged schema and data actions.
permutation
  s1_begin s1_add_col s1_insert
  s2_begin s2_touch_meta
  s1_commit s2_commit obs_cols obs_rows_evolved

# Cross-DataEpoch DML split by ALTER TABLE on an empty table (starting snapshot
# None, default Serializable) with forced CAS retry: DataEpoch 2 deletes from
# DataEpoch 1's file without false missing-file or Serializable self-conflict.
permutation
  s1_setup_empty
  s1_begin s1_insert_empty s1_add_col_empty s1_delete_empty
  s2_begin s2_touch_empty_meta
  s1_commit s2_commit obs_empty_rows
