--
-- TABLE_DDL
--
-- Managed Iceberg table creation, unlogged and temporary table lifecycles,
-- physical storage subtransaction/RENAME behavior, table options (CREATE /
-- ALTER SET / RESET), column type normalization across LIKE and inheritance,
-- and unsupported column-type / DDL lifecycle guards.
--
-- Scope vs. sibling regression suites:
--   * table_ddl.sql covers managed CREATE TABLE, unlogged/temporary tables,
--     table options, LIKE/inheritance normalization, and local storage
--     lifecycle.
--   * schema_ddl.sql covers managed schema evolution (ADD/DROP/RENAME COLUMN,
--     DROP NOT NULL), DDL hook non-interference, and dependency guards.
--   * partitioned_table.sql covers managed partitioned table DDL and routing.
--   * truncate.sql covers transactional TRUNCATE semantics and action ordering.
--   * object_cleanup.sql covers remote object-backed DROP/TRUNCATE cleanup.
--   * storage_volume.sql covers tablespace volume binding and placement rules.
--   * iceberg_fdw_schema.sql covers foreign Iceberg table DDL and schemas.
--

--
-- Extension bootstrap and missing access method
--
DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
-- Hooks outlive the extension, so PostgreSQL reports the missing access method.
CREATE TABLE missing_am_t (id integer) USING iceberg;

CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA table_ddl_test;
SET search_path = table_ddl_test, public;

--
-- Unlogged tables
--
CREATE UNLOGGED TABLE unlogged_iceberg (id integer) USING iceberg;
SET default_table_access_method = 'iceberg';
CREATE UNLOGGED TABLE unlogged_default_iceberg (id integer);
RESET default_table_access_method;

INSERT INTO unlogged_iceberg VALUES (10), (20);
INSERT INTO unlogged_default_iceberg VALUES (9);

SELECT c.relname,
       c.relpersistence,
       m.metadata_location IS NOT NULL AS has_metadata
FROM pg_class AS c
JOIN iceberg.iceberg_metadata AS m ON m.relid = c.oid
WHERE c.oid IN ('unlogged_iceberg'::regclass,
                'unlogged_default_iceberg'::regclass)
ORDER BY c.relname;

SELECT (SELECT array_agg(id ORDER BY id) FROM unlogged_iceberg) AS table_rows,
       (SELECT array_agg(id ORDER BY id) FROM unlogged_default_iceberg) AS default_am_rows;

-- Savepoint rollback restores unlogged DML, TRUNCATE, and DROP.
BEGIN;
SAVEPOINT unlogged_change;
INSERT INTO unlogged_iceberg VALUES (30);
TRUNCATE unlogged_iceberg;
INSERT INTO unlogged_iceberg VALUES (99);
DROP TABLE unlogged_default_iceberg;
ROLLBACK TO SAVEPOINT unlogged_change;
COMMIT;

SELECT (SELECT array_agg(id ORDER BY id) FROM unlogged_iceberg) AS table_rows,
       (SELECT array_agg(id ORDER BY id) FROM unlogged_default_iceberg) AS default_am_rows;

-- Changing persistence of an existing Iceberg table is rejected.
ALTER TABLE unlogged_iceberg SET LOGGED;

TRUNCATE unlogged_iceberg, unlogged_default_iceberg;
SELECT (SELECT count(*) FROM unlogged_iceberg) AS table_rows,
       (SELECT count(*) FROM unlogged_default_iceberg) AS default_am_rows;

SELECT pg_read_file(metadata_location)::jsonb->>'location' AS unlogged_table_root
FROM iceberg.iceberg_metadata WHERE relid = 'unlogged_iceberg'::regclass \gset
SELECT pg_read_file(metadata_location)::jsonb->>'location' AS unlogged_default_root
FROM iceberg.iceberg_metadata WHERE relid = 'unlogged_default_iceberg'::regclass \gset
DROP TABLE unlogged_iceberg, unlogged_default_iceberg;
SELECT pg_stat_file(:'unlogged_table_root', true) IS NULL AS table_storage_removed,
       pg_stat_file(:'unlogged_default_root', true) IS NULL AS default_storage_removed;

--
-- Temporary tables
--
CREATE TEMP TABLE temp_preserve_t (id integer) USING iceberg;
INSERT INTO temp_preserve_t VALUES (1), (2);
SELECT relname, relpersistence
FROM pg_class
WHERE oid = 'temp_preserve_t'::regclass;
SELECT id FROM temp_preserve_t ORDER BY id;
SELECT pg_relation_filepath('temp_preserve_t'::regclass) || '_iceberg' AS temp_preserve_root \gset
DROP TABLE temp_preserve_t;
SELECT pg_stat_file(:'temp_preserve_root', true) IS NULL AS temp_storage_removed;

-- ON COMMIT DROP removes the physical directory when the transaction commits.
BEGIN;
CREATE TEMP TABLE temp_drop_t (id integer) USING iceberg ON COMMIT DROP;
INSERT INTO temp_drop_t VALUES (7);
SELECT id FROM temp_drop_t;
SELECT pg_relation_filepath('temp_drop_t'::regclass) || '_iceberg' AS temp_drop_root \gset
COMMIT;
SELECT pg_stat_file(:'temp_drop_root', true) IS NULL AS on_commit_drop_removed;

-- ON COMMIT DELETE ROWS is rejected.
CREATE TEMP TABLE temp_delete_rows_t (id integer) USING iceberg ON COMMIT DELETE ROWS;

--
-- Physical storage lifecycle: subtransactions and RENAME
--

-- Subtransaction CREATE rollback removes the physical directory.
BEGIN;
SAVEPOINT s1;
CREATE TABLE sub_create_t (id integer) USING iceberg;
SELECT pg_relation_filepath('sub_create_t'::regclass) || '_iceberg' AS path_sub_1 \gset
SELECT (pg_stat_file(:'path_sub_1')).isdir AS dir_in_sub;
ROLLBACK TO SAVEPOINT s1;
COMMIT;
SELECT pg_stat_file(:'path_sub_1', true) IS NULL AS dir_removed_after_rollback;

-- Subtransaction DROP rollback preserves storage and data.
CREATE TABLE sub_drop_t (id integer) USING iceberg;
INSERT INTO sub_drop_t VALUES (10), (20);
SELECT pg_relation_filepath('sub_drop_t'::regclass) || '_iceberg' AS path_sub_2 \gset
BEGIN;
SAVEPOINT s2;
DROP TABLE sub_drop_t;
ROLLBACK TO SAVEPOINT s2;
COMMIT;
SELECT (pg_stat_file(:'path_sub_2')).isdir AS dir_kept_after_rollback;
SELECT array_agg(id ORDER BY id) AS rows_after_drop_rollback FROM sub_drop_t;
DROP TABLE sub_drop_t;

-- Subtransaction DROP commit removes the physical directory.
CREATE TABLE sub_drop_commit_t (id integer) USING iceberg;
SELECT pg_relation_filepath('sub_drop_commit_t'::regclass) || '_iceberg' AS path_sub_3 \gset
BEGIN;
SAVEPOINT s3;
DROP TABLE sub_drop_commit_t;
RELEASE SAVEPOINT s3;
COMMIT;
SELECT pg_stat_file(:'path_sub_3', true) IS NULL AS dir_removed_after_commit;

-- RENAME preserves the physical root; reusing the old name allocates a new root.
CREATE TABLE identity_t (id integer) USING iceberg;
SELECT pg_relation_filepath('identity_t'::regclass) || '_iceberg' AS original_location \gset

ALTER TABLE identity_t RENAME TO identity_archive_t;
CREATE TABLE identity_t (id integer) USING iceberg;
SELECT pg_relation_filepath('identity_t'::regclass) || '_iceberg' AS recreated_location \gset

SELECT (pg_relation_filepath('identity_archive_t'::regclass) || '_iceberg') = :'original_location'
           AS archived_location_unchanged,
       :'recreated_location' <> :'original_location'
           AS recreated_table_has_distinct_root;

DROP TABLE identity_archive_t;
SELECT pg_stat_file(:'original_location', true) IS NULL AS renamed_storage_removed,
       (pg_stat_file(:'recreated_location')).isdir AS recreated_storage_preserved;
DROP TABLE identity_t;

--
-- Table options and ALTER TABLE SET/RESET
--

-- Local tables derive storage from PG and store no default overrides.
CREATE TABLE default_opts_t (id integer, name text) USING iceberg;
SELECT name, value
FROM lagodb.table_option_values
WHERE relid = 'default_opts_t'::regclass
ORDER BY name;
DROP TABLE default_opts_t;

-- format-version is create-only and rejected by ALTER TABLE SET/RESET.
CREATE TABLE format_opts_t (id integer, value double precision)
USING iceberg WITH ("format-version" = 1);
SELECT value AS format_version
FROM lagodb.table_option_values
WHERE relid = 'format_opts_t'::regclass
  AND name = 'format-version';
ALTER TABLE format_opts_t SET ("format-version" = 3);
ALTER TABLE format_opts_t RESET ("format-version");
DROP TABLE format_opts_t;

-- Persist multiple user options on a schema-qualified table and update a mutable option.
CREATE TABLE table_ddl_test.multi_opts_t (
    id integer,
    data jsonb
) USING iceberg WITH (
    "format-version" = 2,
    "write.parquet.compression-codec" = 'zstd',
    "write.format.default" = 'parquet',
    "write.delete.isolation-level" = 'snapshot',
    "write.update.isolation-level" = 'serializable',
    "write.merge.isolation-level" = 'snapshot'
);
SELECT name, value
FROM lagodb.table_option_values
WHERE relid = 'table_ddl_test.multi_opts_t'::regclass
ORDER BY name;

ALTER TABLE table_ddl_test.multi_opts_t SET ("write.parquet.compression-codec" = 'snappy');
SELECT value AS compression
FROM lagodb.table_option_values
WHERE relid = 'table_ddl_test.multi_opts_t'::regclass
  AND name = 'write.parquet.compression-codec';
DROP TABLE table_ddl_test.multi_opts_t;

-- Reject user-supplied AM-managed options.
CREATE TABLE user_location_t (id integer)
USING iceberg WITH (location = 'user-owned-location');

-- read.split.* CREATE, ALTER SET, ALTER RESET, validation, and heap passthrough.
CREATE TABLE split_opts_t (id integer)
USING iceberg WITH (
    "read.split.target-size" = 28311552,
    "read.split.planning-lookback" = 16,
    "read.split.open-file-cost" = 0
);
SELECT props->>'read.split.target-size' AS target_size,
       props->>'read.split.planning-lookback' AS planning_lookback,
       props->>'read.split.open-file-cost' AS open_file_cost
FROM (
    SELECT pg_read_file(metadata_location)::jsonb->'properties' AS props
    FROM iceberg.iceberg_metadata
    WHERE relid = 'split_opts_t'::regclass
) AS metadata;

ALTER TABLE split_opts_t SET (
    "read.split.target-size" = '33554432',
    "read.split.planning-lookback" = 8
);
SELECT props->>'read.split.target-size' AS target_size,
       props->>'read.split.planning-lookback' AS planning_lookback,
       props->>'read.split.open-file-cost' AS open_file_cost
FROM (
    SELECT pg_read_file(metadata_location)::jsonb->'properties' AS props
    FROM iceberg.iceberg_metadata
    WHERE relid = 'split_opts_t'::regclass
) AS metadata;

ALTER TABLE split_opts_t RESET (
    "read.split.target-size",
    "read.split.planning-lookback",
    "read.split.open-file-cost"
);
SELECT (SELECT count(*) FROM lagodb.table_option_values
        WHERE relid = 'split_opts_t'::regclass) AS override_count,
       props->>'read.split.target-size' AS target_size,
       props->>'read.split.planning-lookback' AS planning_lookback,
       props->>'read.split.open-file-cost' AS open_file_cost
FROM (
    SELECT pg_read_file(metadata_location)::jsonb->'properties' AS props
    FROM iceberg.iceberg_metadata
    WHERE relid = 'split_opts_t'::regclass
) AS metadata;

ALTER TABLE split_opts_t SET ("read.split.target-size" = 0);
ALTER TABLE split_opts_t SET ("read.split.target-size");
ALTER TABLE split_opts_t SET (other."read.split.target-size" = 1024);

-- Non-Iceberg relations pass RESET through to PostgreSQL untouched.
CREATE TABLE heap_split_opts_t (id integer);
ALTER TABLE heap_split_opts_t RESET ("read.split.target-size");
DROP TABLE heap_split_opts_t, split_opts_t;

--
-- Column type normalization, LIKE, and inheritance
--
SET client_min_messages = notice;

-- Basic LIKE preserves column order and metadata while normalizing unbounded numeric.
CREATE DOMAIN ddl_positive_numeric AS double precision CHECK (VALUE > 0);
CREATE TYPE ddl_numeric_member AS (amount ddl_positive_numeric, exact numeric(12,2));
CREATE TABLE ddl_source (
    gone integer, amount numeric NOT NULL DEFAULT 7, exact numeric(12,2),
    amounts numeric[], member ddl_numeric_member, label text COLLATE "C"
);
ALTER TABLE ddl_source DROP COLUMN gone;
CREATE TABLE ddl_suffix_source (suffix numeric);
CREATE TABLE ddl_copied (
    head integer, LIKE ddl_source, LIKE ddl_suffix_source, tail boolean
) USING iceberg;

INSERT INTO ddl_copied VALUES (1, 2.5, 3.25, ARRAY[4.5,NULL], '(5.5,6.25)', 'text', 7.5, true);
SELECT * FROM ddl_copied;

SELECT attname,
       format_type(atttypid, atttypmod) AS type,
       attnotnull,
       atthasdef,
       attcollation = '"C"'::regcollation AS c_collation
FROM pg_attribute
WHERE attrelid = 'ddl_copied'::regclass AND attnum > 0 AND NOT attisdropped
ORDER BY attnum;

-- Compatible composite members retain their declared domain identity, and source types stay untouched.
SELECT pg_typeof((member).amount) AS member_type FROM ddl_copied;
SELECT attname, format_type(atttypid, atttypmod) AS type
FROM pg_attribute
WHERE attrelid = 'ddl_source'::regclass AND attname IN ('amount', 'member')
ORDER BY attnum;

-- A standalone composite is also a valid LIKE source.
CREATE TABLE ddl_copied_type (LIKE ddl_numeric_member) USING iceberg;
INSERT INTO ddl_copied_type VALUES (8.5, 9.25);
SELECT * FROM ddl_copied_type;

-- Unchanged INCLUDING clauses retain PG's deferred defaults, generated columns, constraints, and comments.
CREATE TABLE ddl_stable_source (
    base integer NOT NULL DEFAULT 4 CHECK (base > 0),
    doubled integer GENERATED ALWAYS AS (base * 2) STORED
);
COMMENT ON COLUMN ddl_stable_source.base IS 'copied comment';
CREATE TABLE ddl_stable_copy (
    LIKE ddl_stable_source INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING CONSTRAINTS INCLUDING COMMENTS
) USING iceberg;
INSERT INTO ddl_stable_copy DEFAULT VALUES;
SELECT base, doubled, col_description('ddl_stable_copy'::regclass, 1) AS comment
FROM ddl_stable_copy;
INSERT INTO ddl_stable_copy (base) VALUES (-1);

-- LIKE with INCLUDING is rejected when numeric normalization would rewrite column types.
CREATE TABLE ddl_rejected_copy (LIKE ddl_source INCLUDING DEFAULTS) USING iceberg;

-- IF NOT EXISTS skips source lookups; missing LIKE sources keep PG's native error and SQLSTATE.
CREATE TABLE IF NOT EXISTS ddl_copied (LIKE missing_like_source)
INHERITS (missing_parent) USING iceberg;
CREATE TABLE ddl_missing_like (LIKE missing_like_source) USING iceberg;
\echo :LAST_ERROR_SQLSTATE

-- Unsupported LIKE source relation kinds are rejected before reading source types.
CREATE SEQUENCE ddl_seq;
CREATE TABLE ddl_bad_like (LIKE ddl_seq) USING iceberg;
DROP SEQUENCE ddl_seq;

-- A skipped non-Iceberg CREATE leaves no OID or lock for the Iceberg post-hook.
CREATE TABLE ddl_existing_heap (id integer);
CREATE TABLE IF NOT EXISTS ddl_existing_heap (id bigint) USING heap;
DROP TABLE ddl_existing_heap;

-- Inheritance allows local numeric normalization but rejects inherited numeric rewrites and parent schema drift.
CREATE TABLE ddl_parent_ok (amount double precision) USING iceberg;
CREATE TABLE ddl_child_ok (local_amount numeric) INHERITS (ddl_parent_ok) USING iceberg;
INSERT INTO ddl_child_ok VALUES (10.5, 11.5);
SELECT * FROM ONLY ddl_child_ok;

CREATE TABLE ddl_parent_numeric (amount numeric);
CREATE TABLE ddl_rejected_child () INHERITS (ddl_parent_numeric) USING iceberg;

ALTER TABLE ddl_parent_ok ADD COLUMN child_drift integer;
ALTER TABLE ddl_parent_ok RENAME COLUMN amount TO renamed_amount;

-- ONLY DROP COLUMN leaves the child its own column, so neither schema drifts.
CREATE TABLE ddl_only_parent (kept integer, dropped integer) USING iceberg;
CREATE TABLE ddl_only_child () INHERITS (ddl_only_parent) USING iceberg;
ALTER TABLE ONLY ddl_only_parent DROP COLUMN dropped;
INSERT INTO ddl_only_child VALUES (1, 2);
SELECT * FROM ONLY ddl_only_child;
SELECT * FROM ONLY ddl_only_parent;
DROP TABLE ddl_only_child, ddl_only_parent;

RESET client_min_messages;

--
-- Unsupported column types and DDL lifecycle guards
--

-- Vector types expose element metadata but are not ordinary array codecs.
CREATE TABLE ddl_int2vector (value int2vector) USING iceberg;
CREATE DOMAIN ddl_vector_domain AS oidvector;
CREATE TYPE ddl_vector_record AS (entries ddl_vector_domain[]);
ALTER TABLE ddl_copied ADD COLUMN vector ddl_vector_record;

-- Domains and composites must already fit Iceberg; DDL never rewrites their members.
CREATE DOMAIN ddl_unbounded_numeric AS numeric;
CREATE TYPE ddl_incompatible_member AS (amount ddl_unbounded_numeric[]);
CREATE DOMAIN ddl_incompatible_array AS ddl_incompatible_member[];
CREATE TABLE ddl_rejected_composite (member ddl_incompatible_array) USING iceberg;
ALTER TABLE ddl_copied ADD COLUMN rejected ddl_incompatible_member;

-- Type I/O functions alone do not establish a supported storage encoding.
CREATE TABLE ddl_unsupported_type (value money) USING iceberg;

-- CTAS and CREATE MATERIALIZED VIEW are rejected without poisoning subsequent DML.
CREATE TABLE ctas_t USING iceberg AS SELECT 1::integer AS id;
CREATE MATERIALIZED VIEW matview_t USING iceberg AS SELECT 1::integer AS id;

CREATE TABLE after_ctas_t (id integer) USING iceberg;
INSERT INTO after_ctas_t VALUES (99);
SELECT * FROM after_ctas_t ORDER BY id;

-- SET ACCESS METHOD is rejected; same-tablespace SET TABLESPACE is a PG no-op.
ALTER TABLE after_ctas_t SET ACCESS METHOD heap;
ALTER TABLE after_ctas_t SET TABLESPACE pg_default;

--
-- Cleanup
--
RESET search_path;
DROP SCHEMA table_ddl_test CASCADE;

-- Verify no orphaned option entries remain after dropping all tables.
SELECT count(*) AS orphan_count FROM lagodb.table_options;

DROP EXTENSION lagodb_iceberg CASCADE;
