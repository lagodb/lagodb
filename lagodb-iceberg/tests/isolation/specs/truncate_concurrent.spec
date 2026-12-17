# Local managed-table TRUNCATE locking, transactional publication, and catalog
# rebuild retry:
# - Uncommitted TRUNCATE keeps iceberg.iceberg_metadata unchanged while holding
#   AccessExclusiveLock against concurrent INSERT and SELECT.
# - On COMMIT, blocked writers/readers observe the new empty generation; on
#   ROLLBACK, blocked readers still observe the original rows and location.
# - Multi-table TRUNCATE locks every target relation atomically before commit.
# - Partitioned Iceberg tables retain AccessExclusiveLock commit semantics
#   and accept post-truncate writes into the new generation (partition spec
#   metadata assertions live in pg_regress/sql/truncate.sql).
# - Concurrent catalog metadata updates (e.g. maintenance_due_at deferral) on
#   the truncated table's row trigger publish_rebuilt_table's tuple-version
#   conflict retry loop and still succeed cleanly.

setup
{
  CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;
  CREATE SCHEMA IF NOT EXISTS truncate_iso;

  CREATE TABLE truncate_iso.t (id integer) USING iceberg
    WITH (autovacuum_enabled = off);
  INSERT INTO truncate_iso.t VALUES (1);

  CREATE TABLE truncate_iso.multi_1 (id integer) USING iceberg
    WITH (autovacuum_enabled = off);
  INSERT INTO truncate_iso.multi_1 VALUES (4);

  CREATE TABLE truncate_iso.multi_2 (id integer) USING iceberg
    WITH (autovacuum_enabled = off);
  INSERT INTO truncate_iso.multi_2 VALUES (5);

  CREATE TABLE truncate_iso.parted (id integer, region text)
    PARTITION BY LIST (region) USING iceberg
    WITH (autovacuum_enabled = off);
  INSERT INTO truncate_iso.parted VALUES (6, 'east'), (7, 'west');
}

# Capture baseline metadata locations in a separate transaction after setup's
# Iceberg pre-commit publication.
setup
{
  CREATE TABLE truncate_iso.locations AS
  SELECT relid, metadata_location
  FROM iceberg.iceberg_metadata
  WHERE relid IN (
    'truncate_iso.t'::regclass,
    'truncate_iso.multi_1'::regclass,
    'truncate_iso.multi_2'::regclass,
    'truncate_iso.parted'::regclass
  );
}

teardown
{
  DROP SCHEMA IF EXISTS truncate_iso CASCADE;
}

session s1
step s1_begin             { BEGIN; }
step s1_truncate_t        { TRUNCATE truncate_iso.t; }
step s1_truncate_multi    { TRUNCATE truncate_iso.multi_1, truncate_iso.multi_2; }
step s1_truncate_parted   { TRUNCATE truncate_iso.parted; }
step s1_touch_meta
{
  UPDATE iceberg.iceberg_metadata
  SET maintenance_due_at = 'infinity'
  WHERE relid = 'truncate_iso.t'::regclass;
}
step s1_commit            { COMMIT; }
step s1_abort             { ROLLBACK; }

session s2
step s2_t_unchanged
{
  SELECT current.metadata_location = original.metadata_location AS unchanged
  FROM iceberg.iceberg_metadata AS current
  JOIN truncate_iso.locations AS original USING (relid)
  WHERE current.relid = 'truncate_iso.t'::regclass;
}
step s2_insert_t          { INSERT INTO truncate_iso.t VALUES (2); }
step s2_t_rows            { SELECT array_agg(id ORDER BY id) AS rows FROM truncate_iso.t; }
step s2_truncate_t        { TRUNCATE truncate_iso.t; }
step s2_verify_rebuilt
{
  SELECT count(*) AS rows FROM truncate_iso.t;
  SELECT current.metadata_location <> original.metadata_location AS changed,
         current.maintenance_due_at
  FROM iceberg.iceberg_metadata AS current
  JOIN truncate_iso.locations AS original USING (relid)
  WHERE current.relid = 'truncate_iso.t'::regclass;
}
step s2_multi_1_rows      { SELECT count(*) AS rows FROM truncate_iso.multi_1; }
step s2_multi_2_rows      { SELECT count(*) AS rows FROM truncate_iso.multi_2; }
step s2_multi_verify
{
  SELECT (SELECT count(*) FROM truncate_iso.multi_1) AS first_rows,
         (SELECT count(*) FROM truncate_iso.multi_2) AS second_rows;
  SELECT bool_and(current.metadata_location <> original.metadata_location) AS changed
  FROM iceberg.iceberg_metadata AS current
  JOIN truncate_iso.locations AS original USING (relid)
  WHERE current.relid IN (
    'truncate_iso.multi_1'::regclass,
    'truncate_iso.multi_2'::regclass
  );
}
step s2_parted_unchanged
{
  SELECT current.metadata_location = original.metadata_location AS unchanged
  FROM iceberg.iceberg_metadata AS current
  JOIN truncate_iso.locations AS original USING (relid)
  WHERE current.relid = 'truncate_iso.parted'::regclass;
}
step s2_insert_parted     { INSERT INTO truncate_iso.parted VALUES (8, 'north'); }
step s2_parted_rows       { SELECT array_agg(id ORDER BY id) AS rows FROM truncate_iso.parted; }

# Uncommitted TRUNCATE leaves catalog metadata unchanged and blocks concurrent
# INSERT until COMMIT, after which the new row lands in the empty generation.
permutation s1_begin s1_truncate_t s2_t_unchanged s2_insert_t s1_commit s2_t_rows

# Rolled-back TRUNCATE blocks concurrent SELECT until ROLLBACK, then leaves
# both catalog metadata and original rows intact.
permutation s1_begin s1_truncate_t s2_t_unchanged s2_t_rows s1_abort s2_t_unchanged

# Multi-table TRUNCATE locks the first target relation until COMMIT.
permutation s1_begin s1_truncate_multi s2_multi_1_rows s1_commit s2_multi_verify

# Multi-table TRUNCATE locks the second target relation until COMMIT.
permutation s1_begin s1_truncate_multi s2_multi_2_rows s1_commit s2_multi_verify

# Partitioned Iceberg TRUNCATE blocks concurrent INSERT until COMMIT and
# accepts post-truncate writes in the new empty generation.
permutation
  s1_begin s1_truncate_parted s2_parted_unchanged s2_insert_parted
  s1_commit s2_parted_rows

# Concurrent catalog tuple update on iceberg.iceberg_metadata blocks
# publish_rebuilt_table on the tuple lock; after s1 commits, TRUNCATE retries
# on CatalogUpdateResult::Conflict, publishes the new generation, and clears due.
permutation s1_begin s1_touch_meta s2_truncate_t s1_commit s2_verify_rebuilt
