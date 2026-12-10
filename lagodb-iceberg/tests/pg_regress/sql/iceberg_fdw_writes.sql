--
-- ICEBERG_FDW_WRITES
--
-- Writable Iceberg FDW lifecycle against REST/MinIO tables: INSERT/UPDATE/
-- DELETE, savepoints, COPY, inferred/imported/fallback writes, partitioned
-- foreign-table RETURNING and pruning, format-v3 deletion vectors, partition
-- evolution writes, nested JSONB and V3 nanosecond writes, batch inserts,
-- multi-table and multi-catalog publication, configuration/2PC invalidation,
-- concurrent serializable conflicts, post-write ANALYZE, failure-proxy
-- warnings, and mid-transaction retargeting.
--
-- Scope vs. sibling regression suites:
--   * iceberg_fdw_writes.sql covers REST writable foreign DML, COPY,
--     transactions, and write-side validation under native FDW with
--     lagodb.query_offload_mode = 'off'.
--   * iceberg_fdw_reads.sql covers native FDW read routing, v3 deletion-vector
--     reads, pushdown/parameter plan identity, nested JSONB reads, and decode
--     error recovery.
--   * iceberg_fdw_schema.sql covers foreign schema contracts, CREATE-time type
--     and NOT NULL validation, schema_id evolution, and IMPORT FOREIGN SCHEMA.
--   * iceberg_fdw_sqlite.sql covers SQLite catalog privileges, staged remote
--     creation DDL/savepoint lifecycle, and local catalog publication.
--   * query_offload_foreign_tables.sql covers DataFusion query offload over
--     foreign Iceberg tables.
--

\setenv PGDATABASE :DBNAME
\set iceberg_fixture fdw-writes
\i include/iceberg_fixture.sql

SELECT rest_uri AS regress_rest_uri,
       fallback_rest_uri AS regress_fallback_rest_uri,
       failure_rest_uri AS regress_failure_rest_uri,
       endpoint AS regress_s3_endpoint,
       fallback_bucket AS regress_fallback_bucket,
       region AS regress_s3_region,
       access_key_id AS regress_s3_access_key_id,
       secret_access_key AS regress_s3_secret_access_key
FROM lagodb_regress.object_storage_fixture
\gset
\set regress_bucket_a_scope 's3://' :regress_fallback_bucket '/'

DROP EXTENSION IF EXISTS dblink;
DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE EXTENSION dblink;
CREATE SCHEMA iceberg_fdw_regress;
SET search_path = iceberg_fdw_regress, public;

SET lagodb.query_offload_mode = 'off';

CREATE SERVER iceberg_rest
TYPE 'rest'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (uri :'regress_rest_uri');

CREATE SERVER iceberg_rest_failure
TYPE 'rest'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (uri :'regress_failure_rest_uri');

CREATE SERVER iceberg_rest_second
TYPE 'rest'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (uri :'regress_rest_uri');

CREATE SERVER iceberg_rest_fallback
TYPE 'rest'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (
    uri :'regress_fallback_rest_uri',
    request_vended_credentials 'false'
);

CREATE SERVER bucket_a_storage
TYPE 'storage'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (
    provider 's3_compatible',
    endpoint :'regress_s3_endpoint',
    region :'regress_s3_region',
    scope :'regress_bucket_a_scope',
    allow_http 'true',
    virtual_hosted_style_request 'false'
);

-- Keep an explicit mapping for iceberg_rest to test ALTER USER MAPPING
-- invalidation; other unauthenticated REST servers need no empty mapping.
CREATE USER MAPPING FOR CURRENT_USER SERVER iceberg_rest;
CREATE USER MAPPING FOR CURRENT_USER SERVER bucket_a_storage
OPTIONS (
    access_key_id :'regress_s3_access_key_id',
    secret_access_key :'regress_s3_secret_access_key'
);

--
-- Core DML, savepoints, COPY, inferred/imported/fallback writes, and guards
--

-- CREATE checks declared names and types; the write entry point checks the
-- complete writable contract after PostgreSQL has processed local columns.
CREATE FOREIGN TABLE writable (
    id integer,
    payload text
)
SERVER iceberg_rest
OPTIONS (table 'fdw_writes.rows_v2');

SELECT * FROM writable ORDER BY id;

-- Unsupported maintenance commands are rejected cleanly on Iceberg foreign tables.
TRUNCATE writable;
VACUUM writable;
VACUUM (ANALYZE) writable;

-- INSERT/UPDATE/DELETE are visible to later statements in the same PostgreSQL
-- transaction, and savepoint rollback removes only its own staged actions.
BEGIN;
INSERT INTO writable VALUES (4, 'four');
SELECT array_agg(id ORDER BY id) AS ids_after_insert FROM writable;
UPDATE writable
SET payload = 'two-updated'
WHERE id = 2
RETURNING id, payload;
SELECT payload AS payload_after_update FROM writable WHERE id = 2;
SAVEPOINT delete_three;
DELETE FROM writable
WHERE id = 3
RETURNING id, payload;
SELECT array_agg(id ORDER BY id) AS ids_after_delete FROM writable;
ROLLBACK TO SAVEPOINT delete_three;
SELECT array_agg(id ORDER BY id) AS ids_after_savepoint_rollback FROM writable;
COMMIT;

SELECT * FROM writable ORDER BY id;

COPY writable FROM stdin WITH (FORMAT csv);
5,five
6,six
\.
SELECT array_agg(id ORDER BY id) AS ids_after_copy FROM writable;

-- Inferred and IMPORT-created definitions are writable without an opt-in mode.
CREATE FOREIGN TABLE inferred ()
SERVER iceberg_rest
OPTIONS (table 'fdw_writes.import_rows_v2');
SELECT * FROM inferred ORDER BY id;

CREATE SCHEMA iceberg_fdw_import;
IMPORT FOREIGN SCHEMA fdw_writes
LIMIT TO (import_rows_v2)
FROM SERVER iceberg_rest
INTO iceberg_fdw_import;
INSERT INTO iceberg_fdw_import.import_rows_v2 VALUES (15, 'fifteen');
SELECT array_agg(id ORDER BY id) AS imported_write_rows
FROM iceberg_fdw_import.import_rows_v2;

INSERT INTO inferred VALUES (11, 'eleven');
SELECT array_agg(id ORDER BY id) AS inferred_write_rows FROM inferred;

-- A catalog that does not vend storage access writes through independently
-- scoped Iceberg-owned storage profiles.
CREATE FOREIGN TABLE fallback_writable (
    id integer,
    payload text
)
SERVER iceberg_rest_fallback
OPTIONS (table 'fdw_writes.rows_v2');
SELECT * FROM fallback_writable ORDER BY id;
INSERT INTO fallback_writable VALUES (101, 'client-fallback');
SELECT * FROM fallback_writable ORDER BY id;

--
-- Partitioned foreign-table UPDATE/DELETE, RETURNING, and pruning
--

CREATE TABLE delete_parent (
    id integer,
    payload text
) PARTITION BY RANGE (id);

CREATE FOREIGN TABLE delete_first
PARTITION OF delete_parent
FOR VALUES FROM (MINVALUE) TO (2)
SERVER iceberg_rest
OPTIONS (
    table 'fdw_writes.partition_delete_first_v2',
    create_remote_if_missing 'true'
);

-- Attach a leaf whose physical attnos differ from the parent's. PostgreSQL
-- maps partition columns by name; DELETE RETURNING columns must do the same.
CREATE FOREIGN TABLE delete_second (
    payload text,
    id integer
)
SERVER iceberg_rest
OPTIONS (
    table 'fdw_writes.partition_delete_second_v2',
    create_remote_if_missing 'true'
);
ALTER TABLE delete_parent
ATTACH PARTITION delete_second
FOR VALUES FROM (2) TO (MAXVALUE);

INSERT INTO delete_parent VALUES (1, 'first'), (2, 'second');

-- UPDATE uses the same partition-leaf target scan binding as DELETE.
UPDATE delete_parent
SET payload = 'first-updated'
WHERE id = 1
RETURNING id, payload;

-- A direct foreign target whose scan becomes a plan-time dummy Result still
-- calls BeginForeignModify. With no ForeignScan state it must initialize as a
-- no-op and never call the foreign row callback.
DELETE FROM delete_first
WHERE false
RETURNING id, payload;

SET plan_cache_mode = force_generic_plan;
PREPARE partitioned_delete(integer) AS
DELETE FROM delete_parent
WHERE id = $1
RETURNING id, payload;
-- NULL initially prunes every leaf; retained PG17/PG18 modify states are no-ops.
EXECUTE partitioned_delete(NULL);
EXECUTE partitioned_delete(2);
DEALLOCATE partitioned_delete;
RESET plan_cache_mode;

SELECT * FROM delete_parent;

-- AddForeignUpdateTargets runs before the leaf RelOptInfo exists. A two-level
-- result-relation chain must translate RETURNING through both AppendRelInfos.
CREATE TABLE multilevel_parent (
    id integer,
    payload text
) PARTITION BY RANGE (id);
CREATE TABLE multilevel_middle
PARTITION OF multilevel_parent
FOR VALUES FROM (MINVALUE) TO (MAXVALUE)
PARTITION BY RANGE (id);
CREATE FOREIGN TABLE multilevel_leaf
PARTITION OF multilevel_middle
FOR VALUES FROM (MINVALUE) TO (MAXVALUE)
SERVER iceberg_rest
OPTIONS (
    table 'fdw_writes.partition_delete_multilevel_v2',
    create_remote_if_missing 'true'
);
INSERT INTO multilevel_parent VALUES (3, 'multilevel');
DELETE FROM multilevel_parent
WHERE id = 3
RETURNING id, payload;

--
-- Format-v3 deletion vectors and Iceberg partition evolution writes
--

-- The provisioned format-v3 table already contains Spark deletion vectors.
-- Exercise FDW reads of that state, then create FDW deletion vectors through
-- UPDATE/DELETE while preserving read-own-writes semantics.
CREATE FOREIGN TABLE v3_mutations (
    id integer,
    payload text
)
SERVER iceberg_rest
OPTIONS (table 'fdw_writes.deletion_vectors_v3');
SELECT * FROM v3_mutations ORDER BY id;

BEGIN;
INSERT INTO v3_mutations VALUES (5, 'five');
UPDATE v3_mutations
SET payload = 'one-pg' WHERE id = 1
RETURNING id, payload;
DELETE FROM v3_mutations
WHERE id = 4
RETURNING id, payload;
SELECT * FROM v3_mutations ORDER BY id;
COMMIT;
SELECT * FROM v3_mutations ORDER BY id;

-- The foreign table consumes the remote default spec directly. Existing data
-- spans two specs; UPDATE writes new data with the current spec while v2
-- position deletes retain each target file's original spec and partition.
CREATE FOREIGN TABLE partition_evolution_v2 ()
SERVER iceberg_rest
OPTIONS (table 'fdw_writes.partition_evolution_v2');
SELECT array_agg(id ORDER BY id) AS initial_partitioned_rows
FROM partition_evolution_v2;

BEGIN;
INSERT INTO partition_evolution_v2 VALUES (7, NULL, NULL, 'seven');
UPDATE partition_evolution_v2
SET category = 'delta', event_date = DATE '2024-02-01', payload = 'one-updated'
WHERE id = 1
RETURNING id, category, payload;
WITH deleted AS (
    DELETE FROM partition_evolution_v2
    WHERE id IN (2, 5)
    RETURNING id
)
SELECT array_agg(id ORDER BY id) AS deleted_partitioned_rows FROM deleted;
SELECT array_agg(id ORDER BY id) AS transaction_partitioned_rows,
       max(payload) FILTER (WHERE id = 1) AS updated_partitioned_payload
FROM partition_evolution_v2;
COMMIT;

COPY partition_evolution_v2 FROM stdin WITH (FORMAT csv);
8,theta,2024-03-01,copy-eight
9,iota,2024-03-02,copy-nine
\.
SELECT array_agg(id ORDER BY id) AS committed_partitioned_rows
FROM partition_evolution_v2;

--
-- Nested JSONB, V3 nanosecond timestamps, batch inserts, and write validation
--

-- JSONB writes use the remote schema, including recursive values and NULLs.
CREATE FOREIGN TABLE nested (
    id integer, record jsonb, items jsonb, labels jsonb,
    indexed jsonb, structured jsonb, numbers integer[]
)
SERVER iceberg_rest
OPTIONS (table 'fdw_writes.nested_rows_v2');

CREATE TEMP TABLE nested_before AS SELECT * FROM nested;
INSERT INTO nested
SELECT id + 10, record, items, labels, indexed, structured, numbers
FROM nested_before;

SELECT count(*) AS rows,
       count(*) FILTER (
           WHERE ROW(a.record, a.items, a.labels, a.indexed, a.structured, a.numbers)
                 IS DISTINCT FROM
                 ROW(b.record, b.items, b.labels, b.indexed, b.structured, b.numbers)
       ) AS mismatches
FROM nested a JOIN nested_before b ON a.id = b.id + 10;

-- Display precision and Numeric zero normalization must not alter float leaves.
-- Both float widths retain signed zero through INSERT and id-only UPDATE.
SET extra_float_digits = 0;
SELECT record->'special' AS special,
       record->'single' AS single
FROM nested WHERE id = 11;
UPDATE nested SET id = 21 WHERE id = 11;
RESET extra_float_digits;

SELECT count(*) AS rows,
       count(*) FILTER (
           WHERE ROW(a.record, a.items, a.labels, a.indexed, a.structured, a.numbers)
                 IS DISTINCT FROM
                 ROW(b.record, b.items, b.labels, b.indexed, b.structured, b.numbers)
       ) AS mismatches,
       a.record->'special' AS special,
       a.record->'single' AS single
FROM nested a JOIN nested_before b ON b.id = 1
WHERE a.id = 21
GROUP BY a.record;

-- Updating one field also rewrites the other nested columns without loss.
UPDATE nested
SET id = 11, record = jsonb_set(record, '{label}', '"updated"')
WHERE id = 21;

SELECT record->>'label' AS label,
       record->'amount' AS amount,
       indexed,
       numbers
FROM nested WHERE id = 11;

-- Alternate populated, empty, and NULL containers across the 1000-row FDW batch boundary.
INSERT INTO nested
SELECT 100 + n, record, items, labels, indexed, structured, numbers
FROM generate_series(0, 1099) AS n
JOIN nested_before ON id = n % 3 + 1
ORDER BY n;

SELECT count(*) AS rows,
       count(DISTINCT a.id) AS distinct_ids,
       count(*) FILTER (
           WHERE ROW(a.record, a.items, a.labels, a.indexed, a.structured, a.numbers)
                 IS DISTINCT FROM
                 ROW(b.record, b.items, b.labels, b.indexed, b.structured, b.numbers)
       ) AS mismatches
FROM nested a
LEFT JOIN nested_before b ON b.id = (a.id - 100) % 3 + 1
WHERE a.id >= 100;

CREATE FOREIGN TABLE nanos ()
SERVER iceberg_rest
OPTIONS (table 'fdw_writes.nanos_v3');

CREATE TEMP TABLE nanos_before AS SELECT id, detail FROM nanos;
INSERT INTO nanos (id, detail)
SELECT id + 20, detail FROM nanos_before;

SELECT count(*) AS rows,
       count(*) FILTER (WHERE a.detail IS DISTINCT FROM b.detail) AS mismatches
FROM nanos a JOIN nanos_before b ON a.id = b.id + 20;

-- Missing fields use write-default, not initial-default; explicit null stays null.
INSERT INTO nanos (id, detail) VALUES
    (40, '{"ts":"1969-12-31T23:59:59.999999999"}'),
    (41, '{"ts":"1970-01-01T00:00:00.000000000","label":null}');

SELECT id, detail FROM nanos WHERE id IN (40, 41) ORDER BY id;

-- Lossy nanosecond UPDATE, invalid JSONB shapes, required fields, invalid
-- timestamps, and duplicate typed map keys are rejected at the write boundary.
UPDATE nanos SET id = 100 WHERE id = 1;
INSERT INTO nested (id, record) VALUES (50, '{"unknown":1}');
-- Special float strings do not make arbitrary numeric strings valid input.
INSERT INTO nested (id, record) VALUES (50, '{"single":["0.0"]}');
INSERT INTO nanos (id, detail) VALUES (50, '{"ts":null}');
-- Removing the nanosecond fraction must not make an invalid time valid.
INSERT INTO nanos (id, detail)
VALUES (50, '{"ts":"1970-01-01T24:00:00.000000001"}');
INSERT INTO nested (id, indexed)
VALUES (50, '[{"key":1,"value":[]},{"key":1.0,"value":[]}]');

-- DELETE does not rewrite timestamp values and remains supported.
DELETE FROM nanos WHERE id = 1 RETURNING id;

-- A failed append must not leave a partial row visible to the next statement.
INSERT INTO nested (id, numbers) VALUES (60, ARRAY[3,NULL,4]);
SELECT id, numbers FROM nested WHERE id IN (50, 60) ORDER BY id;

DROP TABLE nested_before, nanos_before;

-- Fixed-width binary columns reject writes whose byte length differs from the
-- Iceberg fixed width before staging or publishing any remote data.
CREATE FOREIGN TABLE fixed_width_guard ()
SERVER iceberg_rest
OPTIONS (table 'fdw_predicates.rows_v2');
INSERT INTO fixed_width_guard (id, fixed_payload) VALUES (100, '\x01');
DROP FOREIGN TABLE fixed_width_guard;

--
-- Multi-table publication, multi-catalog commit, and configuration/2PC guards
--

-- One PostgreSQL transaction publishes changes for multiple remote tables in
-- one REST transaction request.
CREATE FOREIGN TABLE second (
    id integer,
    payload text
)
SERVER iceberg_rest
OPTIONS (table 'fdw_writes.import_rows_v2');

BEGIN;
INSERT INTO writable VALUES (7, 'seven');
INSERT INTO second VALUES (20, 'twenty');
COMMIT;
SELECT array_agg(id ORDER BY id) AS writable_after_multi_table_commit FROM writable;
SELECT array_agg(id ORDER BY id) AS second_after_multi_table_commit FROM second;

-- Distinct immutable REST catalog transaction states publish independently
-- in one PostgreSQL transaction.
CREATE FOREIGN TABLE second_server_table (
    id integer,
    payload text
)
SERVER iceberg_rest_second
OPTIONS (table 'fdw_writes.import_rows_v2');

BEGIN;
INSERT INTO writable VALUES (30, 'thirty');
INSERT INTO second_server_table VALUES (31, 'thirty-one');
COMMIT;
SELECT count(*) AS first_catalog_committed FROM writable WHERE id = 30;
SELECT count(*) AS second_catalog_committed FROM second_server_table WHERE id = 31;

-- Catalog identity is fixed when the server is created. Runtime and
-- authentication behavior remains configurable.
ALTER SERVER iceberg_rest OPTIONS (SET uri :'regress_failure_rest_uri');

-- Once a server/effective-user pair participates in a writable transaction,
-- changing a mutable option is rejected before another write or scan can
-- attach to the frozen transaction view.
BEGIN;
INSERT INTO writable VALUES (40, 'forty');
ALTER SERVER iceberg_rest OPTIONS (ADD request_vended_credentials 'false');
INSERT INTO writable VALUES (41, 'forty-one');
ROLLBACK;
SELECT count(*) AS changed_catalog_rows FROM writable WHERE id IN (40, 41);

-- A change after the final write must also block publication at pre-commit.
BEGIN;
INSERT INTO writable VALUES (44, 'forty-four');
ALTER SERVER iceberg_rest OPTIONS (ADD request_vended_credentials 'false');
COMMIT;
SELECT count(*) AS invalidated_precommit_rows FROM writable WHERE id = 44;

-- User-mapping invalidation reaches the same transaction admission boundary.
BEGIN;
INSERT INTO writable VALUES (45, 'forty-five');
ALTER USER MAPPING FOR CURRENT_USER SERVER iceberg_rest
    OPTIONS (ADD scope 'changed');
COMMIT;
SELECT count(*) AS invalidated_mapping_rows FROM writable WHERE id = 45;

-- Two-phase commit is rejected when foreign catalog writes are staged.
BEGIN;
INSERT INTO writable VALUES (50, 'fifty');
PREPARE TRANSACTION 'iceberg_fdw_must_not_prepare';
SELECT count(*) AS unprepared_remote_rows FROM writable WHERE id = 50;

--
-- Concurrent serializable conflict, post-write ANALYZE, and local DROP
--

-- Two real PostgreSQL backends update disjoint rows from the same Iceberg
-- snapshot. Serializable Iceberg validation rejects the stale committer.
SELECT dblink_connect(
    'iceberg_concurrent',
    format(
        'host=localhost port=%s dbname=%I',
        current_setting('port'),
        current_database()
    )
);
SELECT dblink_exec('iceberg_concurrent', 'BEGIN');
SELECT dblink_exec(
    'iceberg_concurrent',
    $$UPDATE iceberg_fdw_regress.writable
      SET payload = 'backend-b' WHERE id = 1$$
);
BEGIN;
UPDATE writable SET payload = 'backend-a' WHERE id = 2;
SELECT dblink_exec('iceberg_concurrent', 'COMMIT');
COMMIT;
SELECT id, payload FROM writable WHERE id IN (1, 2) ORDER BY id;
SELECT dblink_disconnect('iceberg_concurrent');

-- ANALYZE reflects post-mutation live rows, NULL fractions, and bounds.
UPDATE writable SET payload = NULL WHERE id = 7;
ANALYZE writable;
SELECT reltuples::integer AS analyzed_live_rows
FROM pg_class
WHERE oid = 'writable'::regclass;
SELECT attname, null_frac, n_distinct, most_common_vals, histogram_bounds
FROM pg_stats
WHERE schemaname = 'iceberg_fdw_regress'
  AND tablename = 'writable'
ORDER BY attname;

-- DROP removes only PostgreSQL's local foreign-table metadata. Rebinding the
-- same remote identifier exposes the unchanged remote table and its data.
DROP FOREIGN TABLE writable;
SELECT to_regclass('iceberg_fdw_regress.writable') AS dropped_writable;
CREATE FOREIGN TABLE rebound ()
SERVER iceberg_rest
OPTIONS (table 'fdw_writes.rows_v2');
SELECT array_agg(id ORDER BY id) AS remote_rows_survive_local_drop FROM rebound;

--
-- Failure-proxy publication warning and mid-transaction retargeting
--

-- The proxy forwards all reads and preparation requests but rejects only the
-- post-commit REST publication. PostgreSQL COMMIT therefore succeeds and emits
-- a warning; the uncommitted remote row is absent through the normal server.
CREATE FOREIGN TABLE failure_writable (
    id integer,
    payload text
)
SERVER iceberg_rest_failure
OPTIONS (table 'fdw_writes.rows_v2');

BEGIN;
INSERT INTO failure_writable VALUES (99, 'not-published');
COMMIT;
SELECT count(*) AS unpublished_remote_rows FROM rebound WHERE id = 99;

-- Retargeting affects later statements, not writes already staged for A.
CREATE FOREIGN TABLE retargeted (id integer, payload text)
SERVER iceberg_rest OPTIONS (table 'fdw_writes.rows_v2');

BEGIN;
INSERT INTO retargeted VALUES (60, 'target-a');
ALTER FOREIGN TABLE retargeted OPTIONS (SET table 'fdw_writes.import_rows_v2');
INSERT INTO retargeted VALUES (61, 'target-b');
COMMIT;
SELECT array_agg(id ORDER BY id) AS target_a FROM rebound WHERE id IN (60, 61);
SELECT array_agg(id ORDER BY id) AS target_b FROM retargeted WHERE id IN (60, 61);

-- Rollback removes staged writes to both targets and restores local options.
BEGIN;
INSERT INTO retargeted VALUES (62, 'rollback-b');
ALTER FOREIGN TABLE retargeted OPTIONS (SET table 'fdw_writes.rows_v2');
INSERT INTO retargeted VALUES (63, 'rollback-a');
ROLLBACK;
SELECT array_agg(id ORDER BY id) AS target_a FROM rebound WHERE id BETWEEN 60 AND 63;
SELECT array_agg(id ORDER BY id) AS target_b FROM retargeted WHERE id BETWEEN 60 AND 63;
SELECT option_name, option_value
FROM pg_foreign_table, LATERAL pg_options_to_table(ftoptions)
WHERE ftrelid = 'retargeted'::regclass
ORDER BY option_name;

--
-- Cleanup
--

RESET lagodb.query_offload_mode;
RESET search_path;

DROP SCHEMA iceberg_fdw_regress CASCADE;
DROP SCHEMA iceberg_fdw_import CASCADE;
DROP SERVER iceberg_rest CASCADE;
DROP SERVER iceberg_rest_failure CASCADE;
DROP SERVER iceberg_rest_second CASCADE;
DROP SERVER iceberg_rest_fallback CASCADE;
DROP SERVER bucket_a_storage CASCADE;
DROP EXTENSION dblink;
DROP EXTENSION lagodb_iceberg CASCADE;
