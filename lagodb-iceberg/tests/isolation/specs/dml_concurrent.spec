# Concurrent DML conflict protocol across commands, formats, and isolation levels:
# - UPDATE vs UPDATE and DELETE vs UPDATE on the same data file fail on
#   conflicting position delete files; disjoint data files do not conflict.
# - Default Serializable UPDATE rejects concurrent overlapping INSERT on
#   data-file conflict (including when the conflict occurred in an earlier
#   snapshot followed by disjoint commits); write.update.isolation-level = 'snapshot'
#   allows the overlapping INSERT while still rejecting concurrent DELETE on its
#   referenced data file; write.delete.isolation-level = 'snapshot' allows
#   overlapping INSERT.
# - Format v2 allows concurrent DELETEs targeting the same data file, whereas
#   format v3 rejects concurrent deletion vectors targeting the same data file.
# - Concurrent VACUUM compaction removes a data file referenced by an in-flight
#   UPDATE, rejecting the UPDATE on missing referenced data files.
# - Insert-only MERGE validates under default Serializable; Snapshot table
#   policy allows concurrent appends under READ COMMITTED, while PG SERIALIZABLE
#   raises Snapshot policy back to Iceberg Serializable.

setup
{
  CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;
  CREATE SCHEMA IF NOT EXISTS dml_concurrent_iso;

  CREATE TABLE dml_concurrent_iso.t (
    id integer,
    label text
  ) USING iceberg WITH (autovacuum_enabled = off);
  INSERT INTO dml_concurrent_iso.t VALUES (1, 'file_a');
  INSERT INTO dml_concurrent_iso.t VALUES (100, 'file_b');
}

teardown
{
  DROP SCHEMA IF EXISTS dml_concurrent_iso CASCADE;
}

session s1
step s1_setup_shared
{
  CREATE TABLE dml_concurrent_iso.t_shared (
    id integer,
    label text
  ) USING iceberg WITH (autovacuum_enabled = off);
  INSERT INTO dml_concurrent_iso.t_shared
  VALUES (1, 'a'), (2, 'b'), (3, 'c');
}
step s1_setup_v3
{
  CREATE TABLE dml_concurrent_iso.t_v3 (
    id integer,
    label text
  ) USING iceberg WITH (
    autovacuum_enabled = off,
    "format-version" = 3
  );
  INSERT INTO dml_concurrent_iso.t_v3
  VALUES (1, 'a'), (2, 'b'), (3, 'c');
}
step s1_setup_compact
{
  CREATE TABLE dml_concurrent_iso.t_compact (
    id integer,
    label text
  ) USING iceberg WITH (autovacuum_enabled = off);
  INSERT INTO dml_concurrent_iso.t_compact VALUES (1, 'r1');
  INSERT INTO dml_concurrent_iso.t_compact VALUES (2, 'r2');
  INSERT INTO dml_concurrent_iso.t_compact VALUES (3, 'r3');
  INSERT INTO dml_concurrent_iso.t_compact VALUES (4, 'r4');
  INSERT INTO dml_concurrent_iso.t_compact VALUES (5, 'r5');
}
step s1_setup_upd_snap
{
  CREATE TABLE dml_concurrent_iso.t_update_snapshot (
    id integer,
    label text
  ) USING iceberg WITH (
    autovacuum_enabled = off,
    "write.update.isolation-level" = 'snapshot'
  );
  INSERT INTO dml_concurrent_iso.t_update_snapshot VALUES (1, 'base');
  INSERT INTO dml_concurrent_iso.t_update_snapshot VALUES (100, 'keep');
}
step s1_setup_del_snap
{
  CREATE TABLE dml_concurrent_iso.t_delete_snapshot (
    id integer,
    label text
  ) USING iceberg WITH (
    autovacuum_enabled = off,
    "write.delete.isolation-level" = 'snapshot'
  );
  INSERT INTO dml_concurrent_iso.t_delete_snapshot VALUES (1, 'base');
}
step s1_setup_merge
{
  CREATE TABLE dml_concurrent_iso.merge_t (
    id integer,
    label text
  ) USING iceberg WITH (autovacuum_enabled = off);
}
step s1_setup_merge_snap
{
  CREATE TABLE dml_concurrent_iso.merge_snapshot_t (
    id integer,
    label text
  ) USING iceberg WITH (
    autovacuum_enabled = off,
    "write.merge.isolation-level" = 'snapshot'
  );
}
step s1_begin              { BEGIN; }
step s1_begin_serializable { BEGIN ISOLATION LEVEL SERIALIZABLE; }
step s1_update             { UPDATE dml_concurrent_iso.t SET label = 's1' WHERE id = 1; }
step s1_delete             { DELETE FROM dml_concurrent_iso.t WHERE id = 1; }
step s1_insert_overlap     { INSERT INTO dml_concurrent_iso.t VALUES (1, 'inserted'); }
step s1_insert_200         { INSERT INTO dml_concurrent_iso.t VALUES (200, 'late_1'); }
step s1_insert_300         { INSERT INTO dml_concurrent_iso.t VALUES (300, 'late_2'); }
step s1_delete_shared      { DELETE FROM dml_concurrent_iso.t_shared WHERE id = 1; }
step s1_delete_v3          { DELETE FROM dml_concurrent_iso.t_v3 WHERE id = 1; }
step s1_update_compact     { UPDATE dml_concurrent_iso.t_compact SET label = 's1' WHERE id = 1; }
step s1_insert_upd_snap    { INSERT INTO dml_concurrent_iso.t_update_snapshot VALUES (1, 'inserted'); }
step s1_delete_upd_snap    { DELETE FROM dml_concurrent_iso.t_update_snapshot WHERE id = 1; }
step s1_insert_del_snap    { INSERT INTO dml_concurrent_iso.t_delete_snapshot VALUES (1, 'inserted'); }
step s1_merge
{
  MERGE INTO dml_concurrent_iso.merge_t AS target
  USING (VALUES (200, 's1')) AS source(id, label)
  ON target.id = source.id
  WHEN NOT MATCHED THEN
    INSERT (id, label) VALUES (source.id, source.label);
}
step s1_merge_snapshot
{
  MERGE INTO dml_concurrent_iso.merge_snapshot_t AS target
  USING (VALUES (300, 's1')) AS source(id, label)
  ON target.id = source.id
  WHEN NOT MATCHED THEN
    INSERT (id, label) VALUES (source.id, source.label);
}
step s1_commit             { COMMIT; }

session s2
step s2_begin              { BEGIN; }
step s2_begin_serializable { BEGIN ISOLATION LEVEL SERIALIZABLE; }
step s2_update             { UPDATE dml_concurrent_iso.t SET label = 's2' WHERE id = 1; }
step s2_update_other       { UPDATE dml_concurrent_iso.t SET label = 's2' WHERE id = 100; }
step s2_delete_shared      { DELETE FROM dml_concurrent_iso.t_shared WHERE id = 2; }
step s2_delete_v3          { DELETE FROM dml_concurrent_iso.t_v3 WHERE id = 2; }
step s2_vacuum_compact     { VACUUM dml_concurrent_iso.t_compact; }
step s2_update_upd_snap    { UPDATE dml_concurrent_iso.t_update_snapshot SET label = 's2' WHERE id = 1; }
step s2_delete_del_snap    { DELETE FROM dml_concurrent_iso.t_delete_snapshot WHERE id = 1; }
step s2_merge
{
  MERGE INTO dml_concurrent_iso.merge_t AS target
  USING (VALUES (200, 's2')) AS source(id, label)
  ON target.id = source.id
  WHEN NOT MATCHED THEN
    INSERT (id, label) VALUES (source.id, source.label);
}
step s2_merge_snapshot
{
  MERGE INTO dml_concurrent_iso.merge_snapshot_t AS target
  USING (VALUES (300, 's2')) AS source(id, label)
  ON target.id = source.id
  WHEN NOT MATCHED THEN
    INSERT (id, label) VALUES (source.id, source.label);
}
step s2_commit             { COMMIT; }

session obs
step obs_t                 { SELECT string_agg(id || ':' || label, ',' ORDER BY id, label) AS rows FROM dml_concurrent_iso.t; }
step obs_shared            { SELECT string_agg(id || ':' || label, ',' ORDER BY id, label) AS rows FROM dml_concurrent_iso.t_shared; }
step obs_v3                { SELECT string_agg(id || ':' || label, ',' ORDER BY id, label) AS rows FROM dml_concurrent_iso.t_v3; }
step obs_compact           { SELECT string_agg(id || ':' || label, ',' ORDER BY id, label) AS rows FROM dml_concurrent_iso.t_compact; }
step obs_upd_snap          { SELECT string_agg(id || ':' || label, ',' ORDER BY id, label) AS rows FROM dml_concurrent_iso.t_update_snapshot; }
step obs_del_snap          { SELECT string_agg(id || ':' || label, ',' ORDER BY id, label) AS rows FROM dml_concurrent_iso.t_delete_snapshot; }
step obs_merge             { SELECT string_agg(id || ':' || label, ',' ORDER BY id, label) AS rows FROM dml_concurrent_iso.merge_t; }
step obs_merge_snapshot    { SELECT string_agg(id || ':' || label, ',' ORDER BY id, label) AS rows FROM dml_concurrent_iso.merge_snapshot_t; }

# Same row updated concurrently from one scan snapshot: second UPDATE fails on
# conflicting position delete files and preserves the first committer's row.
permutation s1_begin s1_update s2_begin s2_update s1_commit s2_commit obs_t

# Concurrent DELETE followed by UPDATE on the same row: UPDATE fails on
# conflicting delete files so the deleted row cannot be resurrected.
permutation s1_begin s1_delete s2_begin s2_update s1_commit s2_commit obs_t

# Concurrent DELETE and UPDATE on separate data files: file-scoped position
# delete validation does not conflict and both commits succeed.
permutation s1_begin s1_delete s2_begin s2_update_other s1_commit s2_commit obs_t

# Default Serializable UPDATE vs concurrent overlapping INSERT: rejects on
# conflicting data files (control for Snapshot UPDATE below).
permutation s1_begin s1_insert_overlap s2_begin s2_update s1_commit s2_commit obs_t

# Multi-snapshot validation history: s2 scans S0, then s1 commits S1 (matching
# id=1) followed by two disjoint snapshots S2 (id=200) and S3 (id=300). s2 must
# still detect the early S1 conflict cleanly without missing prior snapshots.
permutation s2_begin s2_update s1_insert_overlap s1_insert_200 s1_insert_300 s2_commit obs_t

# Format v2 concurrent DELETEs targeting different rows in one data file:
# DELETE does not check v2 delete files, so both position deletes commit.
permutation
  s1_setup_shared
  s1_begin s1_delete_shared s2_begin s2_delete_shared
  s1_commit s2_commit obs_shared

# Format v3 concurrent DELETEs targeting different rows in one data file:
# v3 enforces one live deletion vector per data file, so the second fails.
permutation s1_setup_v3 s1_begin s1_delete_v3 s2_begin s2_delete_v3 s1_commit s2_commit obs_v3

# Concurrent VACUUM compacts the data file referenced by an open UPDATE:
# UPDATE fails on missing referenced data files when it attempts to commit.
permutation s1_setup_compact s1_begin s1_update_compact s2_vacuum_compact s1_commit obs_compact

# write.update.isolation-level = 'snapshot' under READ COMMITTED skips
# conflicting-data-file checks, allowing concurrent overlapping INSERT.
permutation
  s1_setup_upd_snap
  s1_begin s1_insert_upd_snap s2_begin s2_update_upd_snap
  s1_commit s2_commit obs_upd_snap

# write.update.isolation-level = 'snapshot' still enforces delete-file checks:
# concurrent DELETE on the referenced file rejects UPDATE to avoid resurrection.
permutation
  s1_setup_upd_snap
  s1_begin s1_delete_upd_snap s2_begin s2_update_upd_snap
  s1_commit s2_commit obs_upd_snap

# write.delete.isolation-level = 'snapshot' under READ COMMITTED skips
# conflicting-data-file checks, allowing concurrent overlapping INSERT.
permutation
  s1_setup_del_snap
  s1_begin s1_insert_del_snap s2_begin s2_delete_del_snap
  s1_commit s2_commit obs_del_snap

# Insert-only MERGE scans an empty target with no delete references, yet still
# fails under default Serializable when a concurrent MERGE adds rows.
permutation s1_setup_merge s1_begin s1_merge s2_begin s2_merge s1_commit s2_commit obs_merge

# READ COMMITTED preserves an explicit write.merge.isolation-level = 'snapshot'
# table policy, allowing both concurrent MERGE inserts to commit.
permutation
  s1_setup_merge_snap
  s1_begin s1_merge_snapshot s2_begin s2_merge_snapshot
  s1_commit s2_commit obs_merge_snapshot

# PostgreSQL SERIALIZABLE raises the table's Snapshot merge policy back to
# Iceberg Serializable, rejecting the second concurrent MERGE.
permutation
  s1_setup_merge_snap
  s1_begin_serializable s1_merge_snapshot
  s2_begin_serializable s2_merge_snapshot
  s1_commit s2_commit obs_merge_snapshot
