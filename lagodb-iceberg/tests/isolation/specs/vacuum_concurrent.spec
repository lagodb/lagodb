# Foreground VACUUM and VACUUM (FULL) concurrency against concurrent DML,
# snapshot readers, and catalog schedule updates:
# - Compaction rebases across a concurrent INSERT and preserves its schedule.
# - Compaction retries when a concurrent maintenance_due_at update modifies
#   the catalog row at the same metadata location, preserving that deadline.
# - Compaction rejects a concurrent DELETE on a rewritten file to prevent row
#   resurrection and cleans up its staged rewrite output.
# - Compaction rebases safely across a concurrent DELETE on an unrewritten
#   partition whose file-scoped delete does not target rewritten inputs.
# - Orphan-only VACUUM (FULL) retries its no-op catalog tuple check after a
#   concurrent maintenance_due_at update before publishing orphan deletion.
# - Compaction under default snapshot retention keeps prior snapshot files
#   readable for an active SERIALIZABLE reader and isolates it from rows
#   inserted and compacted after its snapshot was frozen.

setup
{
  CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;
  CREATE SCHEMA IF NOT EXISTS vacuum_concurrent_iso;

  CREATE TABLE vacuum_concurrent_iso.t (id integer) USING iceberg
    WITH (autovacuum_enabled = off);
  INSERT INTO vacuum_concurrent_iso.t VALUES (1);
  INSERT INTO vacuum_concurrent_iso.t VALUES (2);
  INSERT INTO vacuum_concurrent_iso.t VALUES (3);
  INSERT INTO vacuum_concurrent_iso.t VALUES (4);
  INSERT INTO vacuum_concurrent_iso.t VALUES (5);
  INSERT INTO vacuum_concurrent_iso.t VALUES (6);

  CREATE TABLE vacuum_concurrent_iso.expected_due (due_at timestamptz);
}

# Clear setup-stamped deadline in a separate transaction after Iceberg
# pre-commit publication.
setup
{
  UPDATE iceberg.iceberg_metadata
  SET maintenance_due_at = NULL
  WHERE relid = 'vacuum_concurrent_iso.t'::regclass;
}

teardown
{
  DROP SCHEMA IF EXISTS vacuum_concurrent_iso CASCADE;
}

session s1
step s1_begin              { BEGIN; }
step s1_begin_serializable { BEGIN ISOLATION LEVEL SERIALIZABLE; }
step s1_commit             { COMMIT; }
step s1_lock_t
{
  SELECT 1 AS locked
  FROM iceberg.iceberg_metadata
  WHERE relid = 'vacuum_concurrent_iso.t'::regclass
  FOR UPDATE;
}
step s1_touch_t
{
  UPDATE iceberg.iceberg_metadata
  SET maintenance_due_at = 'infinity'
  WHERE relid = 'vacuum_concurrent_iso.t'::regclass;
}
step s1_setup_parted
{
  CREATE TABLE vacuum_concurrent_iso.parted (id integer, region text)
    PARTITION BY LIST (region) USING iceberg
    WITH (autovacuum_enabled = off);
  INSERT INTO vacuum_concurrent_iso.parted VALUES (1, 'east');
  INSERT INTO vacuum_concurrent_iso.parted VALUES (2, 'east');
  INSERT INTO vacuum_concurrent_iso.parted VALUES (3, 'east');
  INSERT INTO vacuum_concurrent_iso.parted VALUES (4, 'east');
  INSERT INTO vacuum_concurrent_iso.parted VALUES (5, 'east');
  INSERT INTO vacuum_concurrent_iso.parted VALUES (100, 'west');
}
step s1_lock_parted
{
  SELECT 1 AS locked
  FROM iceberg.iceberg_metadata
  WHERE relid = 'vacuum_concurrent_iso.parted'::regclass
  FOR UPDATE;
}
step s1_setup_orphan
{
  CREATE TABLE vacuum_concurrent_iso.orphan_t (id integer) USING iceberg
    WITH (autovacuum_enabled = off);
  INSERT INTO vacuum_concurrent_iso.orphan_t VALUES (1);
}
# Clear setup-stamped deadline after orphan_t commits and plant one aged
# unreferenced file in its Iceberg data directory.
step s1_plant_orphan
{
  UPDATE iceberg.iceberg_metadata
  SET maintenance_due_at = NULL
  WHERE relid = 'vacuum_concurrent_iso.orphan_t'::regclass;

  DO $$
  DECLARE
    relative_path text := (
      SELECT pg_relation_filepath('vacuum_concurrent_iso.orphan_t'::regclass)
               || '_iceberg/data/orphan.parquet'
    );
    absolute_path text :=
      current_setting('data_directory') || '/' || relative_path;
  BEGIN
    EXECUTE format('COPY (SELECT %L) TO %L', 'orphan', absolute_path);
    EXECUTE format(
      'COPY (SELECT '''') TO PROGRAM %L',
      'touch -t 200001010000 ' || absolute_path
    );
  END
  $$;
}
step s1_touch_orphan
{
  UPDATE iceberg.iceberg_metadata
  SET maintenance_due_at = 'infinity'
  WHERE relid = 'vacuum_concurrent_iso.orphan_t'::regclass;
}
step s1_insert_t
{
  INSERT INTO vacuum_concurrent_iso.t VALUES (7);
  INSERT INTO vacuum_concurrent_iso.expected_due
  VALUES (
    transaction_timestamp()
      + make_interval(
          secs => current_setting(
            'lagodb_iceberg.auto_maintenance_naptime_s'
          )::integer
        )
  );
}
step s1_delete_t           { DELETE FROM vacuum_concurrent_iso.t WHERE id = 2; }
step s1_delete_west
{
  DELETE FROM vacuum_concurrent_iso.parted
  WHERE region = 'west' AND id = 100;
}
step s1_read_t
{
  SELECT array_agg(id ORDER BY id) AS ids
  FROM vacuum_concurrent_iso.t;
}

session s2
step s2_insert_t           { INSERT INTO vacuum_concurrent_iso.t VALUES (7); }
step s2_vacuum_t           { VACUUM vacuum_concurrent_iso.t; }
step s2_vacuum_parted      { VACUUM vacuum_concurrent_iso.parted; }
step s2_vacuum_full_orphan { VACUUM (FULL) vacuum_concurrent_iso.orphan_t; }
step s2_verify_t_rebase
{
  SELECT current_data_objects
  FROM lagodb.table_maintenance_stats('vacuum_concurrent_iso.t');
  SELECT maintenance_due_at
           = (SELECT due_at FROM vacuum_concurrent_iso.expected_due)
           AS write_due_preserved
  FROM iceberg.iceberg_metadata
  WHERE relid = 'vacuum_concurrent_iso.t'::regclass;
  SELECT array_agg(id ORDER BY id) AS ids
  FROM vacuum_concurrent_iso.t;
}
step s2_verify_t_due_preserved
{
  SELECT current_data_objects
  FROM lagodb.table_maintenance_stats('vacuum_concurrent_iso.t');
  SELECT maintenance_due_at
  FROM iceberg.iceberg_metadata
  WHERE relid = 'vacuum_concurrent_iso.t'::regclass;
  SELECT array_agg(id ORDER BY id) AS ids
  FROM vacuum_concurrent_iso.t;
}
step s2_verify_t_conflict
{
  SELECT current_data_objects
  FROM lagodb.table_maintenance_stats('vacuum_concurrent_iso.t');
  SELECT count(*) AS vacuum_files
  FROM pg_ls_dir(
    pg_relation_filepath('vacuum_concurrent_iso.t'::regclass)
      || '_iceberg/data',
    true,
    false
  )
  WHERE pg_ls_dir LIKE 'vacuum-%';
  SELECT array_agg(id ORDER BY id) AS ids
  FROM vacuum_concurrent_iso.t;
}
step s2_verify_parted
{
  SELECT current_data_objects
  FROM lagodb.table_maintenance_stats('vacuum_concurrent_iso.parted');
  SELECT array_agg(id ORDER BY id) AS ids
  FROM vacuum_concurrent_iso.parted;
}
step s2_verify_orphan
{
  SELECT array_agg(id ORDER BY id) AS ids
  FROM vacuum_concurrent_iso.orphan_t;
  SELECT count(*) AS orphan_files
  FROM pg_ls_dir(
    pg_relation_filepath('vacuum_concurrent_iso.orphan_t'::regclass)
      || '_iceberg/data',
    true,
    false
  )
  WHERE pg_ls_dir = 'orphan.parquet';
  SELECT maintenance_due_at
  FROM iceberg.iceberg_metadata
  WHERE relid = 'vacuum_concurrent_iso.orphan_t'::regclass;
}
step s2_verify_t_retained
{
  SELECT current_data_objects, retained_data_objects
  FROM lagodb.table_maintenance_stats('vacuum_concurrent_iso.t');
  SELECT array_agg(id ORDER BY id) AS ids
  FROM vacuum_concurrent_iso.t;
}

# Concurrent INSERT advances metadata_location while VACUUM waits at catalog
# CAS: VACUUM rebases compaction onto the new snapshot and keeps s1's deadline.
permutation s1_begin s1_lock_t s2_vacuum_t s1_insert_t s1_commit s2_verify_t_rebase

# Concurrent maintenance_due_at update leaves metadata_location unchanged while
# VACUUM waits at publish_metadata: VACUUM retries and CompleteIfDueMatches
# preserves s1's concurrent deadline instead of clearing it.
permutation s1_begin s1_touch_t s2_vacuum_t s1_commit s2_verify_t_due_preserved

# Concurrent DELETE targets a data file being compacted: VACUUM rejects the
# stale rewrite on retry, removes staged output files, and keeps row 2 deleted.
permutation s1_begin s1_lock_t s2_vacuum_t s1_delete_t s1_commit s2_verify_t_conflict

# Concurrent DELETE targets an unrewritten partition ('west') while VACUUM
# compacts 'east': file-scoped delete validation does not conflict and rebases.
permutation
  s1_setup_parted
  s1_begin s1_lock_parted s2_vacuum_parted s1_delete_west
  s1_commit s2_verify_parted

# Orphan-only VACUUM (FULL) has no metadata location change: its no-op tuple
# validation retries after a concurrent maintenance_due_at update.
permutation
  s1_setup_orphan s1_plant_orphan
  s1_begin s1_touch_orphan s2_vacuum_full_orphan
  s1_commit s2_verify_orphan

# Default snapshot retention keeps pre-compaction data files available to a
# concurrent SERIALIZABLE reader; inserting row 7 before VACUUM proves the
# reader stays on its frozen snapshot rather than reading the compacted output.
permutation
  s1_begin_serializable s1_read_t
  s2_insert_t s2_vacuum_t
  s1_read_t s1_commit s2_verify_t_retained
