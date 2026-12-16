--
-- TRUNCATE
--
-- Transactional managed Iceberg TRUNCATE semantics and action ordering on
-- local tablespaces: same-transaction CREATE + TRUNCATE and generic-plan
-- invalidation, repeated in-place generation clears, nested SPI command
-- snapshots across rebuilds, rollback/savepoint/schema-evolution ordering,
-- BEFORE/AFTER TRUNCATE triggers, partitioned and mixed native+Iceberg
-- TRUNCATE (including RESTART IDENTITY), TRUNCATE + DROP cleanup, and
-- savepoint-scoped filenode generation reuse with metadata rebuild validation.
--
-- Scope vs. sibling regression suites:
--   * truncate.sql covers local managed-table TRUNCATE transactions, triggers,
--     filenode generation lifecycle, and metadata rebuild invariants.
--   * object_cleanup.sql covers object-backed remote TRUNCATE and asynchronous
--     remote DROP cleanup.
--   * table_ddl.sql covers managed CREATE TABLE, unlogged/temporary tables,
--     and subtransaction CREATE/DROP storage lifecycles.
--   * partitioned_table.sql covers partitioned DDL, COPY, and routing.
--   * transactional_writes.sql covers DML/COPY aborts and cursor/SPI CIDs.
--   * iceberg_fdw_writes.sql covers foreign Iceberg table writes.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA truncate_table_test;
SET search_path = truncate_table_test, public;
SET lagodb.customscan_mode = 'force';

-- ============================================================================
-- Same-transaction CREATE + TRUNCATE and cached generic plan invalidation.
-- ============================================================================

CREATE TABLE t (
    id integer,
    payload text
) USING iceberg;

BEGIN;
CREATE TABLE created_and_truncated (id integer) USING iceberg;
INSERT INTO created_and_truncated VALUES (1);
TRUNCATE created_and_truncated;
COMMIT;
SELECT count(*) AS create_then_truncate_rows
FROM created_and_truncated;

-- In-place rebuilds reset schema IDs without changing the PG locator or
-- table options. Cached predicates must be replanned against the new schema.
BEGIN;
CREATE TABLE cached_in_place (id integer) USING iceberg;
ALTER TABLE cached_in_place ADD COLUMN v integer;
INSERT INTO cached_in_place VALUES (1, 1);
SET LOCAL plan_cache_mode = force_generic_plan;
PREPARE truncate_cached_in_place(integer) AS
    SELECT id FROM cached_in_place WHERE v = $1;
EXECUTE truncate_cached_in_place(1);
TRUNCATE cached_in_place;
EXECUTE truncate_cached_in_place(1);
INSERT INTO cached_in_place VALUES (2, 1);
EXECUTE truncate_cached_in_place(1);
ROLLBACK;
DEALLOCATE truncate_cached_in_place;

-- Partitioned Iceberg tables also reuse a generation created in the current
-- transaction.
BEGIN;
CREATE TABLE cached_partitioned (id integer)
PARTITION BY LIST (id) USING iceberg;
ALTER TABLE cached_partitioned ADD COLUMN v integer;
INSERT INTO cached_partitioned VALUES (1, 1);
SET LOCAL plan_cache_mode = force_generic_plan;
PREPARE truncate_cached_partitioned(integer) AS
    SELECT id FROM cached_partitioned WHERE v = $1;
EXECUTE truncate_cached_partitioned(1);
TRUNCATE cached_partitioned;
EXECUTE truncate_cached_partitioned(1);
INSERT INTO cached_partitioned VALUES (2, 1);
EXECUTE truncate_cached_partitioned(1);
ROLLBACK;
DEALLOCATE truncate_cached_partitioned;

-- ============================================================================
-- Transactional TRUNCATE, savepoints, nested SPI reads, and DDL ordering.
-- ============================================================================

INSERT INTO t VALUES (1, 'base'), (2, 'base');
TRUNCATE t;
SELECT count(*) AS basic_truncate_rows FROM t;

INSERT INTO t VALUES (10, 'rollback');

-- A second TRUNCATE in one savepoint clears the disposable generation
-- immediately. Rolling back still restores the committed generation and rows.
BEGIN;
SAVEPOINT repeated_truncate;
TRUNCATE t;
SELECT metadata_location AS repeated_truncate_old_metadata
FROM iceberg.iceberg_metadata
WHERE relid = 't'::regclass \gset
INSERT INTO t VALUES (11, 'discarded');
TRUNCATE t;
SELECT pg_stat_file(:'repeated_truncate_old_metadata', true) IS NULL AS cleared;
INSERT INTO t VALUES (12, 'discarded');
TRUNCATE t;
ROLLBACK TO SAVEPOINT repeated_truncate;
COMMIT;
SELECT array_agg(id ORDER BY id) AS restored FROM t;

-- Read-only SPI keeps the outer command snapshot while the volatile callee
-- clears this transaction-owned directory again. That snapshot's metadata
-- path is now gone even though the root has not changed. The nested INSERT
-- becomes visible only to the following command.
BEGIN;
TRUNCATE t;
CREATE FUNCTION truncate_from_nested_command()
RETURNS void LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    TRUNCATE t;
    INSERT INTO t VALUES (12, 'nested');
END;
$$;
CREATE FUNCTION read_across_rebuild()
RETURNS bigint LANGUAGE plpgsql STABLE AS $$
BEGIN
    PERFORM truncate_from_nested_command();
    RETURN (SELECT count(*) FROM t);
END;
$$;
SELECT read_across_rebuild() AS rows;
SELECT id FROM t ORDER BY id;
ROLLBACK;

BEGIN;
TRUNCATE t;
SELECT count(*) AS rows_inside_rollback FROM t;
ROLLBACK;
SELECT array_agg(id ORDER BY id) AS rows_after_rollback FROM t;

BEGIN;
INSERT INTO t VALUES (20, 'before');
TRUNCATE t;
SELECT count(*) AS insert_then_truncate_rows FROM t;
COMMIT;
SELECT count(*) AS insert_then_truncate_committed FROM t;

BEGIN;
TRUNCATE t;
INSERT INTO t VALUES (30, 'after');
COMMIT;
SELECT array_agg(id ORDER BY id) AS truncate_then_insert_rows FROM t;

BEGIN;
INSERT INTO t VALUES (40, 'first');
TRUNCATE t;
INSERT INTO t VALUES (50, 'second');
TRUNCATE t;
INSERT INTO t VALUES (60, 'last');
COMMIT;
SELECT array_agg(id ORDER BY id) AS multiple_truncate_rows FROM t;

INSERT INTO t VALUES (61, 'savepoint-base');
BEGIN;
SAVEPOINT before_truncate;
TRUNCATE t;
INSERT INTO t VALUES (70, 'discarded');
SAVEPOINT nested_truncate;
TRUNCATE t;
INSERT INTO t VALUES (71, 'released');
RELEASE SAVEPOINT nested_truncate;
ROLLBACK TO SAVEPOINT before_truncate;
SELECT id FROM t ORDER BY id;
COMMIT;
SELECT array_agg(id ORDER BY id) AS truncate_savepoint_rollback_rows FROM t;

BEGIN;
TRUNCATE t;
SAVEPOINT after_truncate;
INSERT INTO t VALUES (80, 'discarded');
ROLLBACK TO SAVEPOINT after_truncate;
INSERT INTO t VALUES (81, 'kept');
COMMIT;
SELECT array_agg(id ORDER BY id) AS post_truncate_savepoint_rows FROM t;

BEGIN;
ALTER TABLE t ADD COLUMN extra integer;
INSERT INTO t VALUES (90, 'before-alter-truncate', 90);
TRUNCATE t;
ALTER TABLE t RENAME COLUMN payload TO label;
INSERT INTO t VALUES (91, 'after-alter-truncate', 91);
COMMIT;
SELECT id, label, extra FROM t ORDER BY id;

-- Rewrite-based SET UNLOGGED is rejected without disturbing existing rows.
ALTER TABLE t SET UNLOGGED;
SELECT array_agg(id ORDER BY id) AS rows_after_rewrite_guard FROM t;

-- ============================================================================
-- BEFORE/AFTER TRUNCATE triggers and partitioned table TRUNCATE.
-- ============================================================================

CREATE TABLE trigger_log (
    phase text,
    visible_rows bigint
);
CREATE FUNCTION log_truncate()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO trigger_log
    SELECT TG_WHEN, count(*) FROM t;
    IF TG_WHEN = 'BEFORE' THEN
        INSERT INTO t VALUES (99, 'from-before', 99);
    ELSE
        INSERT INTO t VALUES (100, 'from-after', 100);
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER truncate_before
BEFORE TRUNCATE ON t
FOR EACH STATEMENT EXECUTE FUNCTION log_truncate();
CREATE TRIGGER truncate_after
AFTER TRUNCATE ON t
FOR EACH STATEMENT EXECUTE FUNCTION log_truncate();

TRUNCATE t;
SELECT phase, visible_rows FROM trigger_log ORDER BY phase;
SELECT id, label, extra FROM t ORDER BY id;

CREATE TABLE partitioned_table (
    id integer,
    region text
) PARTITION BY LIST (region) USING iceberg;
INSERT INTO partitioned_table VALUES (1, 'east'), (2, 'west');

BEGIN READ ONLY;
TRUNCATE partitioned_table;
ROLLBACK;
SELECT count(*) AS read_only_rows FROM partitioned_table;

BEGIN;
TRUNCATE partitioned_table;
SELECT count(*) AS partitioned_table_rows_inside_rollback
FROM partitioned_table;
ROLLBACK;
SELECT array_agg(id ORDER BY id) AS partitioned_table_rows_after_rollback
FROM partitioned_table;

CREATE TABLE partitioned_table_trigger_log (
    phase text,
    visible_rows bigint
);
CREATE FUNCTION log_partitioned_table_truncate()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO partitioned_table_trigger_log
    SELECT TG_WHEN, count(*) FROM partitioned_table;
    IF TG_WHEN = 'BEFORE' THEN
        INSERT INTO partitioned_table VALUES (3, 'before');
    ELSE
        INSERT INTO partitioned_table VALUES (4, 'after');
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER partitioned_table_truncate_before
BEFORE TRUNCATE ON partitioned_table
FOR EACH STATEMENT EXECUTE FUNCTION log_partitioned_table_truncate();
CREATE TRIGGER partitioned_table_truncate_after
AFTER TRUNCATE ON partitioned_table
FOR EACH STATEMENT EXECUTE FUNCTION log_partitioned_table_truncate();

TRUNCATE partitioned_table;
SELECT phase, visible_rows
FROM partitioned_table_trigger_log
ORDER BY phase;
SELECT id, region FROM partitioned_table ORDER BY id;

-- ============================================================================
-- Native-only and mixed TRUNCATE, including RESTART IDENTITY sequences.
-- ============================================================================

-- Native-only and mixed TRUNCATE retain PostgreSQL's validation, locking,
-- trigger, storage, sequence, and WAL lifecycle.
CREATE TABLE native_t (id integer);
INSERT INTO native_t VALUES (1);
TRUNCATE native_t;
SELECT count(*) AS native_rows FROM native_t;

INSERT INTO native_t VALUES (2);
INSERT INTO partitioned_table VALUES (5, 'mixed');
BEGIN;
TRUNCATE partitioned_table, native_t;
SELECT (SELECT count(*) FROM partitioned_table) AS partitioned_rows,
       (SELECT count(*) FROM native_t) AS native_rows,
       (SELECT count(*) FROM partitioned_table_trigger_log) AS trigger_log_rows;
ROLLBACK;

SELECT (SELECT count(*) FROM partitioned_table) AS partitioned_rows,
       (SELECT count(*) FROM native_t) AS native_rows,
       (SELECT count(*) FROM partitioned_table_trigger_log) AS trigger_log_rows;

TRUNCATE partitioned_table, native_t;
SELECT (SELECT count(*) FROM partitioned_table) AS partitioned_rows,
       (SELECT count(*) FROM native_t) AS native_rows,
       (SELECT count(*) FROM partitioned_table_trigger_log) AS trigger_log_rows;

-- Mixed TRUNCATE ... RESTART IDENTITY resets owned sequences on both Iceberg
-- and native relations.
CREATE TABLE identity_iceberg (
    id integer GENERATED ALWAYS AS IDENTITY,
    label text
) USING iceberg;
CREATE TABLE identity_native (
    id integer GENERATED ALWAYS AS IDENTITY,
    label text
);
INSERT INTO identity_iceberg (label) VALUES ('a'), ('b');
INSERT INTO identity_native (label) VALUES ('a'), ('b');
TRUNCATE identity_iceberg, identity_native RESTART IDENTITY;
INSERT INTO identity_iceberg (label) VALUES ('restarted');
INSERT INTO identity_native (label) VALUES ('restarted');
SELECT 'iceberg' AS kind, id, label FROM identity_iceberg
UNION ALL
SELECT 'native' AS kind, id, label FROM identity_native
ORDER BY kind, id;

-- ============================================================================
-- TRUNCATE + DROP, savepoint filenode generations, and metadata rebuild.
-- ============================================================================

CREATE TABLE drop_after_truncate (id integer) USING iceberg;
INSERT INTO drop_after_truncate VALUES (1);
SELECT pg_relation_filepath('drop_after_truncate'::regclass) || '_iceberg' AS drop_location \gset
SELECT relfilenode::text AS old_relfilenode
FROM pg_class
WHERE oid = 'drop_after_truncate'::regclass \gset

BEGIN;
TRUNCATE drop_after_truncate;
SELECT (pg_relation_filepath('drop_after_truncate'::regclass) || '_iceberg') <> :'drop_location'
           AS location_changed,
       (SELECT relfilenode
        FROM pg_class
        WHERE oid = 'drop_after_truncate'::regclass)
           <> :'old_relfilenode'::oid AS relfilenode_changed,
       (pg_stat_file(pg_relation_filepath('drop_after_truncate'::regclass) || '_iceberg')).isdir AS storage_exists;
SELECT pg_relation_filepath('drop_after_truncate'::regclass) || '_iceberg' AS new_drop_location \gset
DROP TABLE drop_after_truncate;
COMMIT;

SELECT to_regclass('drop_after_truncate') AS relation_after_drop,
       pg_stat_file(:'drop_location', true) IS NULL AS old_storage_removed,
       pg_stat_file(:'new_drop_location', true) IS NULL AS new_storage_removed;

-- Local rebuild preserves the definition and discards Iceberg history.
CREATE TABLE rebuild_definition (
    id integer NOT NULL,
    removed integer,
    region text
) PARTITION BY LIST (region) USING iceberg WITH ("format-version" = 3);
INSERT INTO rebuild_definition VALUES (1, 10, 'east');
ALTER TABLE rebuild_definition DROP COLUMN removed;

BEGIN;
SELECT pg_read_file(metadata_location)::jsonb AS rebuild_original_metadata
FROM iceberg.iceberg_metadata
WHERE relid = 'rebuild_definition'::regclass
\gset

-- Savepoints scope TRUNCATE generations: a child never reuses its parent's,
-- ROLLBACK TO restores the parent's, and RELEASE hands the child's to the parent.
SELECT pg_relation_filenode('rebuild_definition'::regclass)
    AS original_number \gset
SAVEPOINT rebuild;
TRUNCATE rebuild_definition;
SELECT pg_relation_filenode(relid) AS parent_number,
       metadata_location AS parent_metadata
FROM iceberg.iceberg_metadata
WHERE relid = 'rebuild_definition'::regclass \gset
SELECT :'parent_number' <> :'original_number' AS new_file_number;

-- A repeated TRUNCATE clears the current generation in place.
INSERT INTO rebuild_definition VALUES (9, 'west');
TRUNCATE rebuild_definition;
SELECT pg_relation_filenode('rebuild_definition'::regclass)
           = :'parent_number' AS same_file_number,
       pg_stat_file(:'parent_metadata', true) IS NULL AS metadata_removed,
       (SELECT count(*) FROM rebuild_definition) AS rows;

INSERT INTO rebuild_definition VALUES (11, 'west');
SAVEPOINT child;
ALTER TABLE rebuild_definition ADD COLUMN scratch integer;
TRUNCATE rebuild_definition;
SELECT pg_relation_filenode('rebuild_definition'::regclass)
    AS child_number \gset
SELECT :'child_number' <> :'parent_number' AS new_file_number;

INSERT INTO rebuild_definition VALUES (12, 'west', 7);
TRUNCATE rebuild_definition;
SELECT pg_relation_filenode('rebuild_definition'::regclass)
           = :'child_number' AS same_file_number;

-- Rollback restores the parent's generation, rows, and schema.
ROLLBACK TO SAVEPOINT child;
SELECT pg_relation_filenode('rebuild_definition'::regclass)
           = :'parent_number' AS same_file_number;
SELECT * FROM rebuild_definition;

-- ROLLBACK TO leaves a new child open, and releasing it keeps its rows.
TRUNCATE rebuild_definition;
SELECT pg_relation_filenode('rebuild_definition'::regclass)
    AS released_number \gset
SELECT :'released_number' <> :'parent_number' AS new_file_number;

INSERT INTO rebuild_definition VALUES (13, 'west');
RELEASE SAVEPOINT child;
SELECT * FROM rebuild_definition;

-- The parent reuses the released generation.
TRUNCATE rebuild_definition;
SELECT pg_relation_filenode('rebuild_definition'::regclass)
           = :'released_number' AS same_file_number,
       (SELECT count(*) FROM rebuild_definition) AS rows;

-- A sibling after rollback must not reuse the committed generation.
ROLLBACK TO SAVEPOINT rebuild;
TRUNCATE rebuild_definition;
SELECT pg_relation_filenode('rebuild_definition'::regclass)
           <> :'original_number' AS new_file_number;

ROLLBACK TO SAVEPOINT rebuild;
SELECT pg_relation_filenode('rebuild_definition'::regclass)
           = :'original_number' AS same_file_number,
       (SELECT count(*) FROM rebuild_definition) AS rows;

RELEASE SAVEPOINT rebuild;
TRUNCATE rebuild_definition;
WITH rebuilt AS MATERIALIZED (
    SELECT pg_read_file(metadata_location)::jsonb AS metadata
    FROM iceberg.iceberg_metadata
    WHERE relid = 'rebuild_definition'::regclass
)
SELECT metadata->>'location' <> (:'rebuild_original_metadata'::jsonb)->>'location' AS root_changed,
       metadata->>'table-uuid' <> (:'rebuild_original_metadata'::jsonb)->>'table-uuid' AS uuid_changed,
       metadata->>'format-version' AS format_version,
       jsonb_array_length(coalesce(metadata->'snapshots', '[]'::jsonb)) AS snapshot_count,
       metadata->'properties' = (:'rebuild_original_metadata'::jsonb)->'properties' AS properties_preserved,
       (SELECT string_agg(field->>'name', ',' ORDER BY ordinality)
        FROM jsonb_array_elements(metadata->'schemas'->0->'fields')
             WITH ORDINALITY AS fields(field, ordinality)) AS columns,
       metadata->'schemas'->0->'fields'->0->>'required' AS id_required,
       metadata->'partition-specs'->0->'fields'->0->>'transform' AS partition_transform
FROM rebuilt;

SELECT previous_metadata_location,
       maintenance_due_at,
       (SELECT count(*)
        FROM lagodb.table_option_values
        WHERE relid = 'rebuild_definition'::regclass
          AND name = 'location') AS location_option_count
FROM iceberg.iceberg_metadata
WHERE relid = 'rebuild_definition'::regclass;

INSERT INTO rebuild_definition VALUES (2, 'west');
COMMIT;
SELECT id, region FROM rebuild_definition;

SELECT regexp_replace(pg_read_file(metadata_location)::jsonb->>'location', '_iceberg$', '') AS rebuilt_main_fork
FROM iceberg.iceberg_metadata
WHERE relid = 'rebuild_definition'::regclass \gset
DROP TABLE rebuild_definition;
SELECT pg_stat_file(:'rebuilt_main_fork' || '_iceberg', true) IS NULL
       AS logical_directory_removed;

-- PostgreSQL unlinks the native main fork at the next checkpoint.
CHECKPOINT;
SELECT pg_stat_file(:'rebuilt_main_fork', true) IS NULL AS main_fork_removed,
       pg_stat_file(:'rebuilt_main_fork' || '_iceberg', true) IS NULL AS iceberg_dir_removed;

-- CREATE owns its local generation immediately: TRUNCATE in that same
-- transaction reuses it, and subsequent INSERT commits normally.
BEGIN;
CREATE TABLE created_partitioned (id integer, region text)
PARTITION BY LIST (region) USING iceberg;
SELECT pg_relation_filenode('created_partitioned'::regclass) AS created_original_number
\gset
SELECT metadata_location AS created_previous_metadata_path
FROM iceberg.iceberg_metadata
WHERE relid = 'created_partitioned'::regclass
\gset
INSERT INTO created_partitioned VALUES (1, 'east');
TRUNCATE created_partitioned;
SELECT pg_relation_filenode('created_partitioned'::regclass) = :'created_original_number' AS created_generation_reused,
       pg_stat_file(:'created_previous_metadata_path', true) IS NULL AS created_metadata_removed,
       (SELECT count(*) FROM created_partitioned) AS rows;
INSERT INTO created_partitioned VALUES (2, 'west');
COMMIT;
SELECT array_agg(id ORDER BY id) AS rows_after_in_place_truncate
FROM created_partitioned;

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET lagodb.customscan_mode;
RESET search_path;
DROP SCHEMA truncate_table_test CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
