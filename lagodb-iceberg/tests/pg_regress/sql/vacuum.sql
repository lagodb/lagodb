--
-- VACUUM
--
-- Foreground VACUUM and VACUUM (FULL) for managed Iceberg tables: compaction,
-- delete-file thresholds, manifest consolidation, snapshot expiration, local
-- and object-storage cleanup, partitioned routing, and ownership permissions.
-- PostgreSQL 15 words the VACUUM permission warning differently; _1.out is
-- the PostgreSQL 15 output.
--
-- Scope vs. auto_maintenance.sql:
--   * vacuum.sql tests synchronous foreground VACUUM / VACUUM (FULL) commands.
--   * auto_maintenance.sql tests background iceberg_maintenance worker
--     scheduling via iceberg.iceberg_metadata.maintenance_due_at.
--
-- Mapping to the five standard Iceberg table maintenance operations:
--   1. Rewrite Data Files   -- VACUUM: small-file (>=5), oversized, or
--                              delete-heavy (>=30% rows or >=5 file-scoped
--                              deletes) within soft input budgets;
--                              VACUUM (FULL): ignores soft budgets and rewrites
--                              any file-reducing group or file with any delete
--   2. Rewrite Delete Files -- not standalone; deletes are materialized by (1)
--                              (v3 merges per-file deletion vectors on write)
--   3. Rewrite Manifests    -- VACUUM: honors commit.manifest-merge.enabled and
--                              commit.manifest.min-count-to-merge;
--                              VACUUM (FULL): always merges when count qualifies
--   4. Expire Snapshots     -- both modes expire per history.expire.* and
--                              reclaim unreachable local/object files
--   5. Remove Orphan Files  -- VACUUM (FULL) only, gated by
--                              lagodb_iceberg.vacuum_orphan_retention_s
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA vacuum_test;
SET search_path = vacuum_test, public;

--
-- Local VACUUM and VACUUM (FULL) across Iceberg format versions
--
CREATE TABLE t_v1 (id integer, payload text)
USING iceberg WITH (
    "format-version" = 1,
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
);
CREATE TABLE t_v2 (id integer, payload text)
USING iceberg WITH (
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
);
CREATE TABLE t_v3 (id integer, payload text)
USING iceberg WITH (
    "format-version" = 3,
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
);
CREATE TABLE t_v1_full (id integer, payload text)
USING iceberg WITH (
    "format-version" = 1,
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
);
CREATE TABLE t_v2_full (id integer, payload text)
USING iceberg WITH (
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
);
CREATE TABLE t_v3_full (id integer, payload text)
USING iceberg WITH (
    "format-version" = 3,
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
);

INSERT INTO t_v1 VALUES (1, 'one');
INSERT INTO t_v1 VALUES (2, 'two');
INSERT INTO t_v1 VALUES (3, 'three');
INSERT INTO t_v1 VALUES (4, 'four');
INSERT INTO t_v1 VALUES (5, 'five');
INSERT INTO t_v1 VALUES (6, 'six');
INSERT INTO t_v2 VALUES (1, 'one');
INSERT INTO t_v2 VALUES (2, 'two');
INSERT INTO t_v2 VALUES (3, 'three');
INSERT INTO t_v2 VALUES (4, 'four');
INSERT INTO t_v2 VALUES (5, 'five');
INSERT INTO t_v2 VALUES (6, 'six');
INSERT INTO t_v3 VALUES (1, 'one');
INSERT INTO t_v3 VALUES (2, 'two');
INSERT INTO t_v3 VALUES (3, 'three');
INSERT INTO t_v3 VALUES (4, 'four');
INSERT INTO t_v3 VALUES (5, 'five');
INSERT INTO t_v3 VALUES (6, 'six');
INSERT INTO t_v1_full VALUES (1, 'one');
INSERT INTO t_v1_full VALUES (2, 'two');
INSERT INTO t_v1_full VALUES (3, 'three');
INSERT INTO t_v1_full VALUES (4, 'four');
INSERT INTO t_v1_full VALUES (5, 'five');
INSERT INTO t_v1_full VALUES (6, 'six');
INSERT INTO t_v2_full VALUES (1, 'one');
INSERT INTO t_v2_full VALUES (2, 'two');
INSERT INTO t_v2_full VALUES (3, 'three');
INSERT INTO t_v2_full VALUES (4, 'four');
INSERT INTO t_v2_full VALUES (5, 'five');
INSERT INTO t_v2_full VALUES (6, 'six');
INSERT INTO t_v3_full VALUES (1, 'one');
INSERT INTO t_v3_full VALUES (2, 'two');
INSERT INTO t_v3_full VALUES (3, 'three');
INSERT INTO t_v3_full VALUES (4, 'four');
INSERT INTO t_v3_full VALUES (5, 'five');
INSERT INTO t_v3_full VALUES (6, 'six');

-- Exercise v2 position-delete and v3 deletion-vector rewrite inputs.
UPDATE t_v2 SET payload = 'two-updated' WHERE id = 2;
DELETE FROM t_v2 WHERE id = 3;
UPDATE t_v3 SET payload = 'two-updated' WHERE id = 2;
DELETE FROM t_v3 WHERE id = 3;
UPDATE t_v2_full SET payload = 'two-updated' WHERE id = 2;
DELETE FROM t_v2_full WHERE id = 3;
UPDATE t_v3_full SET payload = 'two-updated' WHERE id = 2;
DELETE FROM t_v3_full WHERE id = 3;

SELECT pg_relation_filepath('t_v2'::regclass) || '_iceberg' AS v2_root \gset
SELECT pg_relation_filepath('t_v2_full'::regclass) || '_iceberg' AS v2_full_root \gset

-- Shared runtime GUC consumed by the AM: a group cap of 1 compacts only
-- single-file delete-heavy inputs and leaves the 5 live files uncompacted.
SET lagodb.vacuum_max_group_objects = 1;
VACUUM t_v2;
SELECT provider, format, current_data_objects
FROM lagodb.table_maintenance_stats('t_v2');
RESET lagodb.vacuum_max_group_objects;

-- Routine VACUUM compacts t_v1/t_v2/t_v3 independently of VACUUM (FULL).
VACUUM t_v1;
VACUUM t_v2;
VACUUM t_v3;

-- Multi-table VACUUM (FULL) mixes a heap table with Iceberg tables.
CREATE TABLE heap_t (id integer);
INSERT INTO heap_t VALUES (10), (20);
VACUUM (FULL) heap_t, t_v1_full, t_v2_full, t_v3_full;
SELECT array_agg(id ORDER BY id) AS heap_ids FROM heap_t;

SELECT relname,
       count(*) AS rows,
       string_agg(id || ':' || payload, ',' ORDER BY id) AS contents
FROM (
    SELECT 't_v1' AS relname, * FROM t_v1
    UNION ALL SELECT 't_v2', * FROM t_v2
    UNION ALL SELECT 't_v3', * FROM t_v3
    UNION ALL SELECT 't_v1_full', * FROM t_v1_full
    UNION ALL SELECT 't_v2_full', * FROM t_v2_full
    UNION ALL SELECT 't_v3_full', * FROM t_v3_full
) AS all_rows
GROUP BY relname
ORDER BY relname;

SELECT relations.relid::regclass AS relname,
       stats.provider,
       stats.format,
       stats.current_data_objects
FROM (VALUES
    ('t_v1'::regclass),
    ('t_v2'::regclass),
    ('t_v3'::regclass),
    ('t_v1_full'::regclass),
    ('t_v2_full'::regclass),
    ('t_v3_full'::regclass)
) AS relations(relid)
CROSS JOIN LATERAL lagodb.table_maintenance_stats(relations.relid) AS stats
ORDER BY relations.relid::text;

-- Expired local data and position-delete parquet files are reclaimed to 1 file.
SELECT count(*) AS v2_parquet_files
FROM pg_ls_dir(:'v2_root' || '/data', true, false)
WHERE pg_ls_dir LIKE '%.parquet';
SELECT count(*) AS v2_full_parquet_files
FROM pg_ls_dir(:'v2_full_root' || '/data', true, false)
WHERE pg_ls_dir LIKE '%.parquet';

--
-- Delete-file cleanup thresholds
--
-- Routine VACUUM rewrites a single data file once file-scoped delete files
-- reach the fan-in threshold (5), while VACUUM (FULL) materializes any
-- attached deletes regardless of deleted-row ratio.
CREATE TABLE delete_cleanup_t (id integer)
USING iceberg WITH (
    "format-version" = 2,
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
);
INSERT INTO delete_cleanup_t SELECT generate_series(1, 100);
SELECT pg_relation_filepath('delete_cleanup_t'::regclass) || '_iceberg'
    AS delete_cleanup_root \gset

-- One low-ratio delete (1% < 30%, 1 delete file < 5) is skipped by routine VACUUM.
DELETE FROM delete_cleanup_t WHERE id = 1;
VACUUM delete_cleanup_t;
SELECT current_data_objects, current_content_objects
FROM lagodb.table_maintenance_stats('delete_cleanup_t');

-- VACUUM (FULL) materializes even a single low-ratio delete and reclaims it.
SELECT pg_sleep(0.01);
VACUUM (FULL) delete_cleanup_t;
SELECT current_data_objects, current_content_objects
FROM lagodb.table_maintenance_stats('delete_cleanup_t');
SELECT count(*) AS parquet_files
FROM pg_ls_dir(:'delete_cleanup_root' || '/data', true, false)
WHERE pg_ls_dir LIKE '%.parquet';
SELECT count(*) AS remaining_rows FROM delete_cleanup_t;

-- Five small deletes on one data file (5% < 30%, 5 delete files >= 5) trigger
-- routine VACUUM compaction and remove all position-delete files.
DELETE FROM delete_cleanup_t WHERE id = 2;
DELETE FROM delete_cleanup_t WHERE id = 3;
DELETE FROM delete_cleanup_t WHERE id = 4;
DELETE FROM delete_cleanup_t WHERE id = 5;
DELETE FROM delete_cleanup_t WHERE id = 6;
SELECT current_data_objects, current_content_objects
FROM lagodb.table_maintenance_stats('delete_cleanup_t');
SELECT pg_sleep(0.01);
VACUUM delete_cleanup_t;
SELECT current_data_objects, current_content_objects
FROM lagodb.table_maintenance_stats('delete_cleanup_t');
SELECT count(*) AS parquet_files
FROM pg_ls_dir(:'delete_cleanup_root' || '/data', true, false)
WHERE pg_ls_dir LIKE '%.parquet';
SELECT count(*) AS remaining_rows FROM delete_cleanup_t;

--
-- Routine manifest consolidation
--
-- Routine VACUUM honors commit.manifest-merge.enabled and merges live manifests
-- once their count reaches commit.manifest.min-count-to-merge, even when data
-- files stay below the compaction fan-in threshold.
CREATE TABLE manifest_merge_t (id integer)
USING iceberg WITH (
    "commit.manifest-merge.enabled" = false,
    "commit.manifest.min-count-to-merge" = '2',
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
);
INSERT INTO manifest_merge_t VALUES (1);
INSERT INTO manifest_merge_t VALUES (2);
INSERT INTO manifest_merge_t VALUES (3);
SELECT pg_relation_filepath('manifest_merge_t'::regclass) || '_iceberg'
    AS manifest_merge_root \gset

-- With commit.manifest-merge.enabled = false, routine VACUUM keeps all 3 live manifests.
SELECT pg_sleep(0.01);
VACUUM manifest_merge_t;
SELECT count(*) AS manifest_files
FROM pg_ls_dir(:'manifest_merge_root' || '/metadata', true, false)
WHERE pg_ls_dir LIKE '%-m%.avro' AND pg_ls_dir NOT LIKE 'snap-%';

-- Enabling commit.manifest-merge.enabled consolidates all 3 manifests into 1
-- without rewriting the 3 data files.
ALTER TABLE manifest_merge_t SET ("commit.manifest-merge.enabled" = true);
SELECT pg_sleep(0.01);
VACUUM manifest_merge_t;
SELECT count(*) AS manifest_files
FROM pg_ls_dir(:'manifest_merge_root' || '/metadata', true, false)
WHERE pg_ls_dir LIKE '%-m%.avro' AND pg_ls_dir NOT LIKE 'snap-%';
SELECT current_data_objects
FROM lagodb.table_maintenance_stats('manifest_merge_t');
SELECT array_agg(id ORDER BY id) AS manifest_merge_ids FROM manifest_merge_t;

--
-- Orphan file cleanup
--
-- Routine VACUUM leaves orphan files untouched. VACUUM (FULL) deletes orphans
-- older than lagodb_iceberg.vacuum_orphan_retention_s and preserves fresh
-- files within the retention safety window.
CREATE TABLE orphan_cleanup_t (id integer) USING iceberg;
INSERT INTO orphan_cleanup_t VALUES (1);
SELECT pg_relation_filepath('orphan_cleanup_t'::regclass) || '_iceberg'
    AS orphan_root,
       current_setting('data_directory') || '/'
       || pg_relation_filepath('orphan_cleanup_t'::regclass) || '_iceberg/data'
    AS orphan_data_dir \gset
\setenv LAGODB_REGRESS_ORPHAN_DIR :orphan_data_dir
\! touch -t 200001010000 "$LAGODB_REGRESS_ORPHAN_DIR/old_orphan.parquet"
\! touch "$LAGODB_REGRESS_ORPHAN_DIR/fresh_orphan.parquet"

VACUUM orphan_cleanup_t;
SELECT pg_ls_dir AS remaining_orphans
FROM pg_ls_dir(:'orphan_root' || '/data', true, false)
WHERE pg_ls_dir LIKE '%_orphan.parquet'
ORDER BY pg_ls_dir;

VACUUM (FULL) orphan_cleanup_t;
SELECT pg_ls_dir AS remaining_orphans
FROM pg_ls_dir(:'orphan_root' || '/data', true, false)
WHERE pg_ls_dir LIKE '%_orphan.parquet'
ORDER BY pg_ls_dir;
SELECT id FROM orphan_cleanup_t;

--
-- Live tuple statistics preservation
--
-- VACUUM counts no rows, so n_live_tup remains owned by DML and ANALYZE.
CREATE TABLE live_tuples_t (id integer) USING iceberg;
INSERT INTO live_tuples_t SELECT generate_series(1, 5);
DELETE FROM live_tuples_t WHERE id = 1;
SELECT pg_stat_force_next_flush();
SELECT pg_stat_get_live_tuples('live_tuples_t'::regclass) AS before_vacuum;
VACUUM live_tuples_t;
SELECT pg_stat_get_live_tuples('live_tuples_t'::regclass) AS after_vacuum;

--
-- Partitioned table VACUUM routing
--
-- A managed partitioned Iceberg table is one ordinary relation whose files are
-- compacted per Iceberg partition key.
CREATE TABLE partitioned_table_t (
    id integer,
    region text
) PARTITION BY LIST (region) USING iceberg WITH (
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
);

INSERT INTO partitioned_table_t VALUES (1, 'east');
INSERT INTO partitioned_table_t VALUES (2, 'west');
INSERT INTO partitioned_table_t VALUES (3, 'east');
INSERT INTO partitioned_table_t VALUES (4, 'west');
INSERT INTO partitioned_table_t VALUES (5, 'east');
INSERT INTO partitioned_table_t VALUES (6, 'west');
INSERT INTO partitioned_table_t VALUES (7, 'east');
INSERT INTO partitioned_table_t VALUES (8, 'west');
INSERT INTO partitioned_table_t VALUES (9, 'east');
INSERT INTO partitioned_table_t VALUES (10, 'west');
INSERT INTO partitioned_table_t VALUES (11, 'east');
INSERT INTO partitioned_table_t VALUES (12, 'west');

SET lagodb.vacuum_max_group_objects = 1;
VACUUM partitioned_table_t;
SELECT current_data_objects
FROM lagodb.table_maintenance_stats('partitioned_table_t');
RESET lagodb.vacuum_max_group_objects;

VACUUM partitioned_table_t;
SELECT current_data_objects
FROM lagodb.table_maintenance_stats('partitioned_table_t');

INSERT INTO partitioned_table_t
VALUES (13, 'east'), (14, 'west'), (15, 'east'), (16, 'west');

VACUUM (FULL, ANALYZE) heap_t, partitioned_table_t;
SELECT current_data_objects
FROM lagodb.table_maintenance_stats('partitioned_table_t');
SELECT reltuples
FROM pg_class
WHERE oid = 'partitioned_table_t'::regclass;
SELECT array_agg(id ORDER BY id) AS partitioned_ids FROM partitioned_table_t;
SELECT array_agg(id ORDER BY id) AS heap_ids FROM heap_t;

-- PostgreSQL 16 added BUFFER_USAGE_LIMIT, which routed VACUUM (ANALYZE) forwards.
SELECT current_setting('server_version_num')::int >= 160000
    AS has_buffer_usage_limit \gset
\if :has_buffer_usage_limit
VACUUM (ANALYZE, BUFFER_USAGE_LIMIT '128kB') partitioned_table_t;
\else
VACUUM (ANALYZE) partitioned_table_t;
\endif
SELECT reltuples
FROM pg_class
WHERE oid = 'partitioned_table_t'::regclass;

--
-- Database-wide VACUUM (FULL) and ownership permissions
--
CREATE TABLE database_wide_t (id integer) USING iceberg;
INSERT INTO database_wide_t VALUES (1);
INSERT INTO database_wide_t VALUES (2);
INSERT INTO database_wide_t VALUES (3);
INSERT INTO database_wide_t VALUES (4);
INSERT INTO database_wide_t VALUES (5);
INSERT INTO database_wide_t VALUES (6);

VACUUM (FULL, SKIP_LOCKED);
SELECT current_data_objects
FROM lagodb.table_maintenance_stats('database_wide_t');
SELECT array_agg(id ORDER BY id) AS database_wide_ids FROM database_wide_t;

CREATE TABLE security_t (id integer) USING iceberg;
INSERT INTO security_t VALUES (1);
INSERT INTO security_t VALUES (2);
INSERT INTO security_t VALUES (3);
INSERT INTO security_t VALUES (4);
INSERT INTO security_t VALUES (5);
INSERT INTO security_t VALUES (6);

CREATE ROLE vacuum_full_nonowner;
GRANT USAGE ON SCHEMA vacuum_test TO vacuum_full_nonowner;
GRANT SELECT ON security_t TO vacuum_full_nonowner;

-- A nonowner is warned and skipped, preserving all six data files.
SET ROLE vacuum_full_nonowner;
VACUUM (FULL) security_t;
RESET ROLE;
SELECT current_data_objects
FROM lagodb.table_maintenance_stats('security_t');

-- After RESET ROLE restores ownership, VACUUM (FULL) compacts the table.
VACUUM (FULL) security_t;
SELECT current_data_objects
FROM lagodb.table_maintenance_stats('security_t');

REVOKE SELECT ON security_t FROM vacuum_full_nonowner;
REVOKE USAGE ON SCHEMA vacuum_test FROM vacuum_full_nonowner;
DROP ROLE vacuum_full_nonowner;

--
-- Object storage VACUUM and asynchronous cleanup
--
-- Covers both object-backend maintenance branches: routine VACUUM with v2
-- position-delete cleanup (enqueue_batch) and VACUUM (FULL) with v3
-- deletion-vector cleanup (list_older_than + enqueue_batch).
\setenv PGDATABASE :DBNAME
\set object_tablespace regress_vacuum_object
\i include/object_tablespace.sql

CREATE TABLE object_v2 (id integer, payload text)
USING iceberg WITH (
    "format-version" = 2,
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
) TABLESPACE :"object_tablespace";
CREATE TABLE object_v3 (id integer, payload text)
USING iceberg WITH (
    "format-version" = 3,
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
) TABLESPACE :"object_tablespace";

INSERT INTO object_v2 VALUES (1, 'one');
INSERT INTO object_v2 VALUES (2, 'two');
INSERT INTO object_v2 VALUES (3, 'three');
INSERT INTO object_v2 VALUES (4, 'four');
INSERT INTO object_v2 VALUES (5, 'five');
INSERT INTO object_v2 VALUES (6, 'six');
UPDATE object_v2 SET payload = 'two-updated' WHERE id = 2;
DELETE FROM object_v2 WHERE id = 3;

INSERT INTO object_v3 VALUES (1, 'one');
INSERT INTO object_v3 VALUES (2, 'two');
INSERT INTO object_v3 VALUES (3, 'three');
INSERT INTO object_v3 VALUES (4, 'four');
INSERT INTO object_v3 VALUES (5, 'five');
INSERT INTO object_v3 VALUES (6, 'six');
UPDATE object_v3 SET payload = 'two-updated' WHERE id = 2;
DELETE FROM object_v3 WHERE id = 3;

CREATE TEMP TABLE object_roots AS
SELECT relations.relname,
       relations.relid,
       roots.prefix,
       observed.objects AS objects_before
FROM (VALUES
    ('object_v2', 'object_v2'::regclass),
    ('object_v3', 'object_v3'::regclass)
) AS relations(relname, relid)
JOIN lagodb.table_option_values USING (relid)
CROSS JOIN LATERAL (
    SELECT regexp_replace(value, '^[^:]+://[^/]+/', '') || '/' AS prefix
) AS roots
CROSS JOIN LATERAL lagodb.observe_object_tree(
    :'object_volume_id',
    :'object_bucket',
    roots.prefix
) AS observed
WHERE name = 'location';

SELECT pg_sleep(0.01);
VACUUM object_v2;
VACUUM (FULL) object_v3;

SELECT prefix AS object_path FROM object_roots WHERE relname = 'object_v2' \gset
\setenv LAGODB_REGRESS_OBJECT_PATH :object_path
\! bin/wait_for_maintenance_item 30
SELECT prefix AS object_path FROM object_roots WHERE relname = 'object_v3' \gset
\setenv LAGODB_REGRESS_OBJECT_PATH :object_path
\! bin/wait_for_maintenance_item 30

SELECT relname,
       count(*) AS rows,
       string_agg(id || ':' || payload, ',' ORDER BY id) AS contents
FROM (
    SELECT 'object_v2' AS relname, * FROM object_v2
    UNION ALL SELECT 'object_v3', * FROM object_v3
) AS all_rows
GROUP BY relname
ORDER BY relname;

SELECT roots.relname,
       stats.format,
       stats.history_points,
       stats.current_data_objects,
       stats.current_content_objects,
       stats.retained_content_objects,
       roots.objects_before,
       observed.objects AS objects_after
FROM object_roots AS roots
CROSS JOIN LATERAL lagodb.table_maintenance_stats(roots.relid) AS stats
CROSS JOIN LATERAL lagodb.observe_object_tree(
    :'object_volume_id',
    :'object_bucket',
    roots.prefix
) AS observed
ORDER BY roots.relname;

DROP TABLE object_v2, object_v3;
SELECT prefix AS object_path FROM object_roots WHERE relname = 'object_v2' \gset
\setenv LAGODB_REGRESS_OBJECT_PATH :object_path
\! bin/wait_for_maintenance_item 30
SELECT prefix AS object_path FROM object_roots WHERE relname = 'object_v3' \gset
\setenv LAGODB_REGRESS_OBJECT_PATH :object_path
\! bin/wait_for_maintenance_item 30

--
-- Cleanup
--
RESET search_path;
DROP SCHEMA vacuum_test CASCADE;
DROP TABLESPACE :"object_tablespace";
DROP EXTENSION lagodb_iceberg CASCADE;
\! rm -rf "$LAGODB_REGRESS_TABLESPACE_PATH"/*
