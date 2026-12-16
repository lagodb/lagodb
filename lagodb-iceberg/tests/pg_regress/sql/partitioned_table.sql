--
-- PARTITIONED_TABLE
--
-- Managed Iceberg partitioned tables: PARTITION BY lowering, SQL introspection
-- (iceberg.managed_tables and iceberg.partition_spec), DDL validation and role
-- access, PostgreSQL catalog policy (indexes, default AM, declarative children,
-- regular inheritance, and ddl_command_end guards), COPY routing (triggers/
-- WHERE/DEFAULT, database qualification, ACL ordering, native delegation,
-- pg_temp shadowing, RLS, connector-suffix fallback, and unclaimed URI
-- rejection), and v2/v3 single-column and composite-spec DML/MERGE/TRUNCATE.
--
-- Scope vs. sibling regression suites:
--   * partitioned_table.sql covers managed partitioned table DDL, catalog
--     policy, COPY routing, and DML/TRUNCATE semantics.
--   * partitioned_scan.sql covers managed partitioned reads, transform x type
--     fanout/pruning, composite pruning, generic plans, and join costing.
--   * schema_ddl.sql and table_ddl.sql cover schema evolution, options, and
--     storage lifecycle for managed tables.
--   * truncate.sql covers general TRUNCATE transactions and triggers.
--   * iceberg_fdw_writes.sql and iceberg_fdw_pruning.sql cover foreign Iceberg
--     tables (not covered here).
--
-- Multi-version note:
--   * PostgreSQL 15 words the COPY file-permission error differently; _1.out
--     is the PostgreSQL 15 output.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;

CREATE SCHEMA partitioned_table_test;
SET search_path = partitioned_table_test, public;

--
-- Partition-spec lowering, introspection, and DDL validation
--

-- Each key entry lowers to one Iceberg partition field. The strategy word only
-- interprets a bare column.
CREATE TABLE date_t (event_date date)
PARTITION BY RANGE (event_date) USING iceberg;
CREATE TABLE timestamp_t (event_time timestamp)
PARTITION BY RANGE ((date_trunc('month', event_time))) USING iceberg;
CREATE TABLE timestamptz_t (event_time timestamptz)
PARTITION BY RANGE ((date_trunc('day', event_time, 'UTC'))) USING iceberg;
CREATE TABLE hash_default_t (id integer)
PARTITION BY HASH (id) USING iceberg;
CREATE TABLE hash_bucket_t (id bigint)
PARTITION BY HASH (iceberg.bucket(16, id)) USING iceberg;
-- A function entry keeps its own transform under every strategy.
CREATE TABLE hash_temporal_t (event_time timestamp)
PARTITION BY HASH (date_trunc('day', event_time)) USING iceberg;
-- A key with several entries is one composite spec in clause order, whatever
-- the column order.
CREATE TABLE composite_range_t (id uuid, event_time timestamptz)
PARTITION BY RANGE (date_trunc('day', event_time, 'UTC'), iceberg.bucket(32, id)) USING iceberg;
CREATE TABLE composite_list_t (event_time timestamp, region text, site integer)
PARTITION BY LIST (region, site, date_trunc('hour', event_time)) USING iceberg;
CREATE TABLE same_source_t (id integer, payload text)
PARTITION BY HASH (iceberg.bucket(4, id), iceberg.bucket(8, id)) USING iceberg;

-- Check the lowered transform, field name, and source identity.
SELECT definition.table_id::text AS relation,
       field.ordinal,
       field.spec->>'transform' AS transform,
       field.spec->>'name' AS field_name,
       field.spec->>'source-id' AS source_id
FROM (VALUES ('date_t'::regclass),
             ('timestamp_t'::regclass),
             ('timestamptz_t'::regclass),
             ('hash_default_t'::regclass),
             ('hash_bucket_t'::regclass),
             ('hash_temporal_t'::regclass),
             ('composite_range_t'::regclass),
             ('composite_list_t'::regclass),
             ('same_source_t'::regclass)) AS definition(table_id)
JOIN iceberg.iceberg_metadata ON relid = definition.table_id
CROSS JOIN LATERAL (SELECT pg_read_file(metadata_location)::jsonb AS metadata) AS file
CROSS JOIN LATERAL jsonb_array_elements(metadata->'partition-specs'->0->'fields')
    WITH ORDINALITY AS field(spec, ordinal)
ORDER BY relation, field.ordinal;

-- The SQL introspection interface reports the same current spec without
-- exposing the metadata file, and the catalog projection classifies tables.
CREATE TABLE unpartitioned_t (id integer) USING iceberg;
SELECT tablename, is_partitioned
FROM iceberg.managed_tables
WHERE schemaname = 'partitioned_table_test'
ORDER BY tablename;

SELECT spec.*
FROM (VALUES ('composite_list_t'::regclass),
             ('same_source_t'::regclass),
             ('unpartitioned_t'::regclass)) AS definition(table_id)
CROSS JOIN LATERAL iceberg.partition_spec(definition.table_id) AS spec
ORDER BY definition.table_id::text, spec.ordinal_position;

-- Source columns follow this transaction's staged rename.
BEGIN;
ALTER TABLE composite_list_t RENAME COLUMN region TO area;
SELECT ordinal_position, partition_field_name, source_column
FROM iceberg.partition_spec('composite_list_t')
ORDER BY ordinal_position;
ROLLBACK;

-- Only managed Iceberg tables have a partition spec.
CREATE TABLE heap_t (id integer) USING heap;
SELECT * FROM iceberg.partition_spec('heap_t');
\echo :LAST_ERROR_SQLSTATE
DROP TABLE heap_t, unpartitioned_t;

-- Each entry projects the shared source column for its own transform.
INSERT INTO same_source_t VALUES (1, 'one'), (3, 'three'), (NULL, 'none');
SELECT id, payload FROM same_source_t ORDER BY id;

-- Iceberg has no multi-column hash, so each column spells its own bucket.
CREATE TABLE hash_columns_t (a integer, b integer)
PARTITION BY HASH (a, b) USING iceberg;
-- The bucket count is a divisor.
CREATE TABLE bucket_zero_t (id integer)
PARTITION BY HASH (iceberg.bucket(0, id)) USING iceberg;
CREATE TABLE bucket_bool_t (flag boolean)
PARTITION BY HASH (iceberg.bucket(8, flag)) USING iceberg;
CREATE TABLE bucket_expression_t (id integer)
PARTITION BY HASH (iceberg.bucket(8, (id + 1))) USING iceberg;

-- The marker never runs. A native key rejects it at CREATE as VOLATILE, and a
-- direct call reaches its error even with a NULL argument.
CREATE TABLE native_bucket_t (id integer)
PARTITION BY HASH (iceberg.bucket(8, id));
SELECT iceberg.bucket(
    num_buckets => 32,
    value => NULL::integer
);
\echo :LAST_ERROR_SQLSTATE

-- Only the marker's exact signature names a bucket transform. PL/pgSQL keeps
-- this overload from being inlined before lowering sees the call.
CREATE FUNCTION iceberg.bucket(integer, text) RETURNS integer
LANGUAGE plpgsql IMMUTABLE AS $$ BEGIN RETURN 0; END $$;
CREATE TABLE bucket_overload_t (id integer, region text)
PARTITION BY HASH (iceberg.bucket(8, region)) USING iceberg;
DROP FUNCTION iceberg.bucket(integer, text);

-- UUID partition literals cannot currently round-trip through upstream Avro.
CREATE TABLE unsupported_uuid_t (id uuid)
PARTITION BY LIST (id) USING iceberg;

-- A missing partition column keeps the captured report's message and SQLSTATE.
CREATE TABLE missing_column_t (id integer)
PARTITION BY RANGE (missing_column) USING iceberg;
\echo :LAST_ERROR_SQLSTATE

-- A table owner names the marker with the USAGE that PUBLIC holds on its schema.
CREATE ROLE partitioned_ddl_user;
GRANT USAGE, CREATE ON SCHEMA partitioned_table_test TO partitioned_ddl_user;
SET ROLE partitioned_ddl_user;
CREATE TABLE role_bucket_t (id integer)
PARTITION BY HASH (iceberg.bucket(8, id)) USING iceberg;
-- Any role reads the classification view without the private catalog.
SELECT is_partitioned FROM iceberg.managed_tables
WHERE relid = 'role_bucket_t'::regclass;
SELECT count(*) FROM iceberg.iceberg_metadata;
RESET ROLE;
DROP TABLE role_bucket_t;
REVOKE ALL ON SCHEMA partitioned_table_test FROM partitioned_ddl_user;
DROP ROLE partitioned_ddl_user;

DROP TABLE date_t, timestamp_t, timestamptz_t,
    hash_default_t, hash_bucket_t, hash_temporal_t,
    composite_range_t, composite_list_t, same_source_t;

--
-- Catalog policy: indexes, default AM, declarative partitions, and inheritance
--

-- Partitioned tables must not advertise PostgreSQL uniqueness without enforcement.
CREATE TABLE root_index_t (
    id integer,
    region text
) PARTITION BY LIST (region) USING iceberg;
INSERT INTO root_index_t VALUES (1, 'east'), (2, 'east');
\set VERBOSITY sqlstate
CREATE UNIQUE INDEX root_unique_idx
ON root_index_t (region);
\set VERBOSITY terse

-- Rejected indexes leave no metadata and do not poison the COPY lifecycle.
COPY root_index_t FROM stdin WITH (FORMAT csv);
3,west
\.
SELECT count(*) AS root_indexes
FROM pg_index WHERE indrelid = 'root_index_t'::regclass;
SELECT count(*) AS join_rows
FROM root_index_t a
LEFT JOIN root_index_t b ON a.region = b.region;

-- Native partitioned tables retain PostgreSQL's metadata-only index behavior.
CREATE TABLE native_index_t (
    region text
) PARTITION BY LIST (region);
CREATE UNIQUE INDEX native_root_unique_idx
ON native_index_t (region);
SELECT indisunique, indisvalid
FROM pg_index
WHERE indexrelid = 'native_root_unique_idx'::regclass;

-- Native child partitions must still route INSERT and COPY after provider registration.
CREATE TABLE native_east
PARTITION OF native_index_t FOR VALUES IN ('east') USING heap;
CREATE TABLE native_west
PARTITION OF native_index_t FOR VALUES IN ('west') USING heap;
INSERT INTO native_index_t VALUES ('east');
COPY native_index_t FROM stdin WITH (FORMAT csv);
west
\.
SELECT region FROM native_index_t ORDER BY region;

-- The default AM never applies to a partitioned root. pg_restore depends on
-- this: it keeps the previous table's default while creating a native root.
SET default_table_access_method = 'iceberg';
CREATE TABLE default_am_root (region text)
PARTITION BY HASH (region);
RESET default_table_access_method;
SELECT relkind, relam
FROM pg_class
WHERE oid = 'default_am_root'::regclass;

-- PostgreSQL sees an ordinary table here: Iceberg partitions have no child tables.
CREATE TABLE root_index_t_child
PARTITION OF root_index_t
FOR VALUES IN ('east') USING heap;

-- Ordinary Iceberg tables cannot be PostgreSQL declarative partition children.
CREATE TABLE native_topology_root (id integer)
PARTITION BY RANGE (id);
CREATE TABLE iceberg_topology_t (id integer) USING iceberg;
ALTER TABLE native_topology_root
ATTACH PARTITION iceberg_topology_t
FOR VALUES FROM (0) TO (10);
SELECT count(*) AS inherited_edges FROM pg_inherits
WHERE inhrelid = 'iceberg_topology_t'::regclass
   OR inhparent = 'iceberg_topology_t'::regclass;

-- A partitioned table is relkind 'r', but stays out of regular inheritance as
-- in PostgreSQL.
CREATE TABLE inherit_part_t (id integer, region text)
PARTITION BY LIST (region) USING iceberg;
CREATE TABLE inherit_plain_t (id integer, region text)
USING iceberg;
CREATE TABLE inherit_other_t (id integer, region text)
USING iceberg;

CREATE TABLE inherit_part_child_t ()
INHERITS (inherit_plain_t)
PARTITION BY LIST (region) USING iceberg;
ALTER TABLE inherit_part_t
INHERIT inherit_plain_t;

-- The parent's metadata is visible to its own transaction.
BEGIN;
CREATE TABLE inherit_tx_t (id integer, region text)
PARTITION BY LIST (region) USING iceberg;
CREATE TABLE inherit_tx_child_t ()
INHERITS (inherit_tx_t) USING iceberg;
ROLLBACK;

-- Unpartitioned relations keep regular inheritance at any isolation level.
BEGIN ISOLATION LEVEL REPEATABLE READ;
ALTER TABLE inherit_other_t
INHERIT inherit_plain_t;
ALTER TABLE inherit_other_t
NO INHERIT inherit_plain_t;
COMMIT;
SELECT count(*) AS inherited_edges FROM pg_inherits
WHERE inhrelid = 'inherit_other_t'::regclass;

-- ddl_command_end runs before the CREATE post-hook writes metadata, which then
-- rejects an edge the partitioned table gained in between.
CREATE FUNCTION inherit_new_table() RETURNS event_trigger
LANGUAGE plpgsql AS $$
BEGIN
    ALTER TABLE partitioned_table_test.inherit_other_t
    INHERIT partitioned_table_test.inherit_trigger_t;
END;
$$;
CREATE EVENT TRIGGER partitioned_table_inherit_new_table ON ddl_command_end
WHEN TAG IN ('CREATE TABLE')
EXECUTE FUNCTION inherit_new_table();
CREATE TABLE inherit_trigger_t (id integer, region text)
PARTITION BY LIST (region) USING iceberg;
-- An unpartitioned table can gain a child before it has metadata.
CREATE TABLE inherit_trigger_t (id integer, region text)
USING iceberg;
SELECT count(*) AS inherited_edges FROM pg_inherits
WHERE inhparent = 'inherit_trigger_t'::regclass;
DROP EVENT TRIGGER partitioned_table_inherit_new_table;

--
-- COPY routing, native delegation, RLS, suffix fallback, and unclaimed URI
--

CREATE ROLE partitioned_copy_user;
GRANT USAGE ON SCHEMA partitioned_table_test TO partitioned_copy_user;

CREATE TABLE native_t (id integer PRIMARY KEY, region text);
CREATE TABLE root_t (id integer, region text)
PARTITION BY LIST (region) USING iceberg;
INSERT INTO root_t VALUES (1, 'east'), (2, 'west');
GRANT SELECT, INSERT ON native_t TO partitioned_copy_user;
GRANT SELECT ON root_t TO partitioned_copy_user;

-- The COPY write bridge must preserve ordinary COPY execution.
CREATE TABLE execution_t (
    id integer,
    region text,
    label text DEFAULT 'base'
) PARTITION BY LIST (region) USING iceberg;
CREATE FUNCTION before_insert()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.label := NEW.label || '_before';
    RETURN NEW;
END;
$$;
CREATE TRIGGER execution_before
BEFORE INSERT ON execution_t
FOR EACH ROW EXECUTE FUNCTION before_insert();
COPY execution_t (id, region) FROM stdin
WITH (FORMAT csv) WHERE id >= 2;
1,east
2,west
3,east
\.
SELECT id, region, label FROM execution_t ORDER BY id;

-- A current-database-qualified name must still reach the table.
COPY :"DBNAME".partitioned_table_test.root_t TO '/dev/null' WITH (FORMAT csv);

ALTER TABLE root_t ENABLE ROW LEVEL SECURITY;
CREATE POLICY visible_root_rows ON root_t
FOR SELECT TO partitioned_copy_user USING (id = 1);
SET ROLE partitioned_copy_user;

-- A representative endpoint error must precede relation ACL checks.
COPY root_t FROM '/dev/null';

-- Native relation COPY continues to use the parent executor.
COPY native_t FROM stdin WITH (FORMAT csv);
10,native
\.
COPY native_t TO STDOUT WITH (FORMAT csv);

-- A temporary native table shadows the persistent root in search_path.
SET search_path = pg_temp, partitioned_table_test, public;
CREATE TEMP TABLE root_t (id integer, region text);
COPY root_t FROM stdin WITH (FORMAT csv);
99,temp
\.
COPY root_t TO STDOUT WITH (FORMAT csv);
DROP TABLE root_t;
SET search_path = partitioned_table_test, public;

-- RLS rewrites relation COPY TO as a query, while retaining root identity.
COPY root_t TO STDOUT WITH (FORMAT csv);
COPY (SELECT id, region FROM root_t) TO STDOUT WITH (FORMAT csv);
RESET ROLE;

-- Without connectors, external URIs fail closed and local connector-style
-- suffixes (.parquet, .json.gz) fall back to standard PostgreSQL text COPY.
COPY root_t FROM 's3://unclaimed/file.parquet';

SELECT '/tmp/iceberg_regress_partitioned_copy_' || pg_backend_pid()
       AS copy_file_root
\gset
\setenv LAGODB_REGRESS_COPY_FILE_ROOT :copy_file_root

CREATE TABLE file_sink (id integer, region text)
PARTITION BY LIST (region) USING iceberg;

\set copy_file :copy_file_root '.parquet'
COPY root_t TO :'copy_file';
TRUNCATE file_sink;
COPY file_sink FROM :'copy_file';
SELECT id, region FROM file_sink ORDER BY id;

TRUNCATE file_sink;
COPY file_sink FROM :'copy_file' WITH (format text);
SELECT id, region FROM file_sink ORDER BY id;

\set copy_file :copy_file_root '.json.gz'
COPY root_t TO :'copy_file';
TRUNCATE file_sink;
COPY file_sink FROM :'copy_file';
SELECT id, region FROM file_sink ORDER BY id;

TRUNCATE file_sink;
COPY file_sink FROM :'copy_file' WITH (format text);
SELECT id, region FROM file_sink ORDER BY id;

--
-- Partitioned DML, format-v3 deletion vectors, composite structs, and TRUNCATE
--

CREATE TABLE part_t (
    id integer,
    region text,
    label text
) PARTITION BY LIST (region) USING iceberg;

SELECT relkind, relhassubclass, pg_get_partkeydef(oid)
FROM pg_class
WHERE oid = 'part_t'::regclass;

-- COPY FROM writes the table directly; PostgreSQL has no child partitions to
-- route to.
COPY part_t FROM stdin WITH (FORMAT csv);
10,east,a
20,west,b
30,east,c
\.

INSERT INTO part_t VALUES (40, 'west', 'd');
UPDATE part_t
SET label = label || '_u'
WHERE id IN (10, 20) AND EXISTS (SELECT 1);

-- Moving an Iceberg identity partition value remains one logical-table
-- update; it must not ask PostgreSQL for a destination child partition.
UPDATE part_t SET region = 'west' WHERE id = 10;
DELETE FROM part_t WHERE id = 30;

SELECT id, region, label,
       tableoid = 'part_t'::regclass AS partitioned_tableoid
FROM part_t
ORDER BY id;

SELECT count(*) AS only_rows
FROM ONLY part_t;

MERGE INTO part_t AS target
USING (VALUES
    (20, 'east', 'merged'),
    (40, 'west', 'delete'),
    (50, 'east', 'new')
) AS source(id, region, label)
ON target.id = source.id
WHEN MATCHED AND source.label = 'delete' THEN DELETE
WHEN MATCHED THEN
    UPDATE SET region = source.region, label = source.label
WHEN NOT MATCHED THEN
    INSERT (id, region, label)
    VALUES (source.id, source.region, source.label);

SELECT id, region, label FROM part_t ORDER BY id;

BEGIN;
INSERT INTO part_t VALUES (60, 'west', 'tx');
UPDATE part_t SET label = 'tx-updated' WHERE id = 20;
DELETE FROM part_t WHERE id = 10;
SELECT id, region, label FROM part_t ORDER BY id;
ROLLBACK;

SELECT id, region, label FROM part_t ORDER BY id;

-- Partition-aware v3 deletion vectors use a different delete-file path from v2.
CREATE TABLE part_v3 (
    id integer,
    region text,
    label text
) PARTITION BY LIST (region) USING iceberg WITH ("format-version" = 3);
INSERT INTO part_v3
VALUES (1, 'east', 'one'), (2, 'west', 'two'), (3, 'east', 'three');
UPDATE part_v3 SET region = 'west', label = 'moved' WHERE id = 1;
DELETE FROM part_v3 WHERE id = 2;
SELECT id, region, label FROM part_v3 ORDER BY id;

-- A composite partition Struct stays intact through row movement, deletion
-- vectors, MERGE, and TRUNCATE.
CREATE TABLE composite_v3 (
    id integer,
    event_time timestamp,
    region text,
    label text
) PARTITION BY LIST (region, date_trunc('day', event_time), iceberg.bucket(4, id))
USING iceberg WITH ("format-version" = 3);
INSERT INTO composite_v3 VALUES
    (1, '2026-01-01 10:00:00', 'east', 'one'),
    (2, '2026-01-01 11:00:00', 'east', 'two'),
    (3, '2026-01-02 10:00:00', 'west', 'three'),
    (4, NULL, 'west', 'four');
UPDATE composite_v3
SET event_time = '2026-01-03 00:00:00', region = 'west' WHERE id = 1;
DELETE FROM composite_v3 WHERE id = 2;
MERGE INTO composite_v3 AS target
USING (VALUES (3, 'merged'), (4, 'delete'), (5, 'new')) AS source(id, label)
ON target.id = source.id
WHEN MATCHED AND source.label = 'delete' THEN DELETE
WHEN MATCHED THEN UPDATE SET label = source.label
WHEN NOT MATCHED THEN
    INSERT (id, event_time, region, label)
    VALUES (source.id, '2026-01-04 00:00:00', 'east', source.label);
SELECT id, to_char(event_time, 'YYYY-MM-DD') AS event_day, region, label
FROM composite_v3 ORDER BY id;

TRUNCATE composite_v3;
INSERT INTO composite_v3
VALUES (6, '2026-01-05 00:00:00', 'east', 'after');
SELECT id, label FROM composite_v3;

SELECT string_agg(field.spec->>'name', ', ' ORDER BY field.ordinal) AS partition_fields
FROM iceberg.iceberg_metadata
CROSS JOIN LATERAL (SELECT pg_read_file(metadata_location)::jsonb AS metadata) AS file
CROSS JOIN LATERAL jsonb_array_elements(metadata->'partition-specs'->0->'fields')
    WITH ORDINALITY AS field(spec, ordinal)
WHERE relid = 'composite_v3'::regclass;

--
-- Cleanup
--

RESET search_path;
DROP SCHEMA partitioned_table_test CASCADE;
DROP ROLE partitioned_copy_user;
DROP EXTENSION lagodb_iceberg CASCADE;
\! rm -f "${LAGODB_REGRESS_COPY_FILE_ROOT}.parquet" "${LAGODB_REGRESS_COPY_FILE_ROOT}.json.gz"
