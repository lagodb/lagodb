# Managed Iceberg transaction commit CAS retry, physical resource cleanup,
# multi-table atomicity, and subtransaction (SAVEPOINT) concurrency:
# - SHARE lock and metadata tuple lock force catalog CAS rebasing (including
#   initial empty-table None -> Some(snapshot_id) publication) and verify failed
#   attempt metadata artifacts are discarded from disk.
# - Exhausting max_commit_retries aborts cleanly and cleans up both staged data
#   and failed metadata artifacts.
# - Forced CAS retry with RowDelta UPDATE re-runs conflict validation against
#   the original starting_snapshot_id (rejecting same-file conflicts and
#   committing disjoint-file updates).
# - ROLLBACK TO SAVEPOINT discards staged DML + RowDeltaValidation; RELEASE
#   SAVEPOINT preserves promoted validation past sibling rollbacks; nested
#   savepoint rollback + post-rollback writes survive forced CAS rebase.
# - Multi-table commit_all() failure on the second table rolls back the first
#   table's catalog pointer and cleans up its already-promoted physical files.

setup
{
  CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;
  CREATE SCHEMA IF NOT EXISTS transaction_iso;

  CREATE TABLE transaction_iso.t (
    id integer,
    label text
  ) USING iceberg WITH (autovacuum_enabled = off);
  INSERT INTO transaction_iso.t VALUES (1, 'file_a');
  INSERT INTO transaction_iso.t VALUES (100, 'file_b');
}

teardown
{
  DROP SCHEMA IF EXISTS transaction_iso CASCADE;
}

session s1
step s1_setup_empty
{
  CREATE TABLE transaction_iso.empty_t (
    id integer,
    label text
  ) USING iceberg WITH (autovacuum_enabled = off);
}
step s1_setup_multi
{
  CREATE TABLE transaction_iso.t2 (
    id integer,
    label text
  ) USING iceberg WITH (autovacuum_enabled = off);
  INSERT INTO transaction_iso.t2 VALUES (1, 'b_base');
  CREATE TABLE transaction_iso.t_loc AS
  SELECT relid, metadata_location
  FROM iceberg.iceberg_metadata
  WHERE relid = 'transaction_iso.t'::regclass;
}
step s1_begin            { BEGIN; }
step s1_insert           { INSERT INTO transaction_iso.t VALUES (10, 's1'); }
step s1_insert_empty     { INSERT INTO transaction_iso.empty_t VALUES (10, 's1'); }
step s1_lock_share       { LOCK TABLE iceberg.iceberg_metadata IN SHARE MODE; }
step s1_touch_tuple
{
  UPDATE iceberg.iceberg_metadata
  SET previous_metadata_location = previous_metadata_location
  WHERE relid = 'transaction_iso.t'::regclass;
}
step s1_update_1         { UPDATE transaction_iso.t SET label = 's1_upd' WHERE id = 1; }
step s1_update_t2        { UPDATE transaction_iso.t2 SET label = 's1_b' WHERE id = 1; }
step s1_sp1              { SAVEPOINT sp1; }
step s1_insert_sp1       { INSERT INTO transaction_iso.t VALUES (20, 'sp1_keep'); }
step s1_rollback_sp1     { ROLLBACK TO SAVEPOINT sp1; }
step s1_release_sp1      { RELEASE SAVEPOINT sp1; }
step s1_sp2              { SAVEPOINT sp2; }
step s1_insert_sp2       { INSERT INTO transaction_iso.t VALUES (30, 'sp2_rolled'); }
step s1_rollback_sp2     { ROLLBACK TO SAVEPOINT sp2; }
step s1_insert_sp1_after { INSERT INTO transaction_iso.t VALUES (25, 'sp1_after'); }
step s1_commit           { COMMIT; }

session s2
step s2_begin            { BEGIN; }
step s2_no_retry         { SET LOCAL lagodb_iceberg.max_commit_retries = 0; }
step s2_insert           { INSERT INTO transaction_iso.t VALUES (2, 's2'); }
step s2_insert_empty     { INSERT INTO transaction_iso.empty_t VALUES (2, 's2'); }
step s2_lock_share       { LOCK TABLE iceberg.iceberg_metadata IN SHARE MODE; }
step s2_update_1         { UPDATE transaction_iso.t SET label = 's2_upd' WHERE id = 1; }
step s2_update_100       { UPDATE transaction_iso.t SET label = 's2_upd' WHERE id = 100; }
step s2_update_t2        { UPDATE transaction_iso.t2 SET label = 's2_b' WHERE id = 1; }
step s2_commit           { COMMIT; }

session obs
step obs_t               { SELECT string_agg(id || ':' || label, ',' ORDER BY id, label) AS rows FROM transaction_iso.t; }
step obs_t_with_files
{
  SELECT string_agg(id || ':' || label, ',' ORDER BY id, label) AS rows
  FROM transaction_iso.t;
  SELECT (
    SELECT count(*)
    FROM pg_ls_dir(
      pg_relation_filepath('transaction_iso.t'::regclass) || '_iceberg/data',
      true,
      false
    )
  ) AS data_files,
  (
    SELECT count(*)
    FROM pg_ls_dir(
      pg_relation_filepath('transaction_iso.t'::regclass) || '_iceberg/metadata',
      true,
      false
    )
  ) AS metadata_files;
}
step obs_empty_with_files
{
  SELECT string_agg(id || ':' || label, ',' ORDER BY id, label) AS rows
  FROM transaction_iso.empty_t;
  SELECT (
    SELECT count(*)
    FROM pg_ls_dir(
      pg_relation_filepath('transaction_iso.empty_t'::regclass) || '_iceberg/data',
      true,
      false
    )
  ) AS data_files,
  (
    SELECT count(*)
    FROM pg_ls_dir(
      pg_relation_filepath('transaction_iso.empty_t'::regclass) || '_iceberg/metadata',
      true,
      false
    )
  ) AS metadata_files;
}
step obs_multi
{
  SELECT 'transaction_iso.t'::regclass::oid < 'transaction_iso.t2'::regclass::oid
           AS t_has_lower_oid,
         current.metadata_location = original.metadata_location
           AS t_location_unchanged
  FROM iceberg.iceberg_metadata AS current
  JOIN transaction_iso.t_loc AS original USING (relid)
  WHERE current.relid = 'transaction_iso.t'::regclass;
  SELECT (
    SELECT string_agg(id || ':' || label, ',' ORDER BY id, label)
    FROM transaction_iso.t
  ) AS t_rows,
  (
    SELECT string_agg(id || ':' || label, ',' ORDER BY id, label)
    FROM transaction_iso.t2
  ) AS t2_rows;
  SELECT (
    SELECT count(*)
    FROM pg_ls_dir(
      pg_relation_filepath('transaction_iso.t'::regclass) || '_iceberg/data',
      true,
      false
    )
  ) AS data_files,
  (
    SELECT count(*)
    FROM pg_ls_dir(
      pg_relation_filepath('transaction_iso.t'::regclass) || '_iceberg/metadata',
      true,
      false
    )
  ) AS metadata_files;
}

# SHARE lock blocks s2's cas_update after materialization on V0; once s1
# commits V1, s2 discards attempt-0 metadata artifacts, rebases, and commits.
permutation s1_begin s1_insert s2_begin s2_insert s1_lock_share s2_commit s1_commit obs_t_with_files

# Initial empty-table concurrent append (None -> Some(snapshot_id)): s2 builds
# attempt-0 against an empty table, blocks at cas_update, discards attempt-0
# artifacts after s1 publishes the first snapshot, rebases onto it, and commits.
permutation
  s1_setup_empty
  s1_begin s1_insert_empty s2_begin s2_insert_empty
  s1_lock_share s2_commit s1_commit obs_empty_with_files

# Uncommitted metadata tuple update blocks s2 inside simple_heap_update; once
# s1 commits, s2 discards attempt-0 metadata, rebases, and commits cleanly.
permutation s1_begin s1_touch_tuple s2_begin s2_insert s2_commit s1_commit obs_t_with_files

# With max_commit_retries = 0, a forced catalog CAS conflict aborts s2 cleanly
# and cleans up both its staged data file and failed metadata artifacts.
permutation
  s1_begin s1_insert s2_begin s2_no_retry s2_insert
  s1_lock_share s2_commit s1_commit obs_t_with_files

# Forced CAS retry on conflicting same-file UPDATE: attempt-0 passes on V0,
# blocks at cas_update, then retry re-runs RowDeltaValidation on V1 and rejects,
# cleaning up both attempt-0 metadata and s2's staged data/delete files.
permutation
  s1_begin s1_update_1 s2_begin s2_update_1
  s1_lock_share s2_commit s1_commit obs_t_with_files

# Forced CAS retry on disjoint-file UPDATE: retry discards attempt-0 metadata,
# re-runs RowDeltaValidation on V1 against non-overlapping files, and commits.
permutation
  s1_begin s1_update_1 s2_begin s2_update_100
  s1_lock_share s2_commit s1_commit obs_t_with_files

# ROLLBACK TO SAVEPOINT discards the conflicting UPDATE and its row-delta
# validation so the outer INSERT commits alongside s2's committed update.
permutation
  s1_begin s1_insert s1_sp1 s1_update_1
  s2_begin s2_update_1 s2_commit
  s1_rollback_sp1 s1_commit obs_t

# RELEASE SAVEPOINT promotes the conflicting UPDATE's validation past a later
# sibling rollback, so s1's commit still rejects against s2's concurrent update.
permutation
  s1_begin s1_sp1 s1_update_1 s1_release_sp1
  s1_sp2 s1_insert_sp2 s1_rollback_sp2
  s2_begin s2_update_1 s2_commit
  s1_commit obs_t

# Nested SAVEPOINT rollback (sp1 -> sp2 -> ROLLBACK TO sp2 -> post-rollback
# write) followed by forced CAS rebase replays only surviving writes.
permutation
  s1_begin s1_insert s1_sp1 s1_insert_sp1
  s1_sp2 s1_insert_sp2 s1_rollback_sp2 s1_insert_sp1_after
  s2_begin s2_insert s2_lock_share
  s1_commit s2_commit obs_t

# Multi-table partial commit atomicity: commit_all() promotes t first (lower
# OID), then t2 fails RowDeltaValidation; PG abort restores t's catalog pointer
# and cleans up t's staged data and promoted metadata files.
permutation
  s1_setup_multi
  s1_begin s1_insert s1_update_t2 s2_begin s2_update_t2
  s2_commit s1_commit obs_multi
