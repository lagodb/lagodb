--
-- ICEBERG_FDW_READS
--
-- Native FDW read path, REST/storage credential routing, v3 deletion-vector
-- reads, exact/conservative/residual plan identity, parameterized rescans,
-- stale cached-plan invalidation, nested JSONB and V3 nanosecond decoding,
-- multi-batch materialization, ANALYZE, and decode error recovery.
--
-- Scope vs. sibling regression suites:
--   * iceberg_fdw_reads.sql covers foreign Iceberg table reads under native
--     FDW with lagodb.query_offload_mode = 'off' (routing, v3 deletion
--     vectors, basic pushdown/parameter plan identity, nested JSONB, and
--     decode error boundaries).
--   * iceberg_fdw_pruning.sql covers cross-spec physical partition pruning,
--     layout costing, V3 nanosecond predicate pushdown, and foreign scalar
--     predicate truth sets.
--   * iceberg_fdw_schema.sql covers foreign DDL, schema evolution, and
--     IMPORT FOREIGN SCHEMA (LIMIT TO / EXCEPT / strict).
--   * iceberg_fdw_writes.sql covers writable foreign DML, COPY, and
--     transactions.
--   * query_offload_foreign_tables.sql covers DataFusion query offload over
--     foreign Iceberg tables.
--

\setenv PGDATABASE :DBNAME

SELECT rest_uri AS regress_rest_uri,
       fallback_rest_uri AS regress_fallback_rest_uri,
       endpoint AS regress_s3_endpoint,
       format('s3://%s/', bucket) AS regress_vended_scope,
       fallback_bucket AS regress_fallback_bucket,
       fallback_second_bucket AS regress_fallback_second_bucket,
       region AS regress_s3_region,
       access_key_id AS regress_s3_access_key_id,
       secret_access_key AS regress_s3_secret_access_key
FROM lagodb_regress.object_storage_fixture
\gset
\set regress_bucket_a_scope 's3://' :regress_fallback_bucket '/'
\set regress_bucket_a_narrow_scope 's3://' :regress_fallback_bucket '/iceberg-fallback/fdw_reads/'
\set regress_bucket_b_scope 's3://' :regress_fallback_second_bucket '/'

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA iceberg_fdw_read;
SET search_path = iceberg_fdw_read, public;

SET lagodb.query_offload_mode = 'off';
SET max_parallel_workers_per_gather = 0;

--
-- REST catalog servers, storage routing profiles, and auth validation
--

-- Unauthenticated REST catalogs require no empty user mappings.
CREATE SERVER iceberg_read_rest
TYPE 'rest'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (uri :'regress_rest_uri', "rest.auth.type" 'none');

CREATE SERVER iceberg_read_fallback
TYPE 'rest'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (
    uri :'regress_fallback_rest_uri',
    "rest.auth.type" 'none',
    request_vended_credentials 'false'
);

-- Complete REST credentials must bypass a local mapping, including its role.
CREATE SERVER iceberg_read_storage_vended
TYPE 'storage'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (
    scope :'regress_vended_scope', endpoint :'regress_s3_endpoint',
    region :'regress_s3_region', allow_http 'true',
    virtual_hosted_style_request 'false'
);
CREATE USER MAPPING FOR CURRENT_USER SERVER iceberg_read_storage_vended
OPTIONS (
    aws_profile 'unused-regression-profile',
    role_arn 'arn:aws:iam::123456789012:role/unused-regression-role'
);

CREATE SERVER iceberg_read_storage_broad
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
CREATE SERVER iceberg_read_storage_narrow
TYPE 'storage'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (
    endpoint :'regress_s3_endpoint',
    region :'regress_s3_region',
    scope :'regress_bucket_a_narrow_scope',
    allow_http 'true',
    virtual_hosted_style_request 'false'
);
CREATE SERVER iceberg_read_storage_b
TYPE 'storage'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (
    provider 's3_compatible',
    endpoint :'regress_s3_endpoint',
    region :'regress_s3_region',
    scope :'regress_bucket_b_scope',
    allow_http 'true',
    virtual_hosted_style_request 'false'
);

-- The broader fallback route is unused; its GCS identity is invalid for S3.
CREATE USER MAPPING FOR CURRENT_USER SERVER iceberg_read_storage_broad
OPTIONS (service_account_key '{}');
CREATE USER MAPPING FOR CURRENT_USER SERVER iceberg_read_storage_narrow
OPTIONS (
    access_key_id :'regress_s3_access_key_id',
    secret_access_key :'regress_s3_secret_access_key'
);
CREATE USER MAPPING FOR CURRENT_USER SERVER iceberg_read_storage_b
OPTIONS (
    access_key_id :'regress_s3_access_key_id',
    secret_access_key :'regress_s3_secret_access_key'
);

CREATE FOREIGN TABLE filters (
    id integer,
    payload text,
    event_date date
)
SERVER iceberg_read_rest
OPTIONS (table 'fdw_reads.filter_rows_v2');

-- Unlike unauthenticated REST, OAuth2 requires catalog credentials.
ALTER SERVER iceberg_read_rest OPTIONS (SET "rest.auth.type" 'oauth2');
CREATE FOREIGN TABLE oauth_missing ()
SERVER iceberg_read_rest OPTIONS (table 'fdw_reads.filter_rows_v2');
ALTER SERVER iceberg_read_rest OPTIONS (SET "rest.auth.type" 'none');

--
-- Basic projection, v3 deletion vectors, and dropped partition source
--

-- Projection and zero-column aggregation use the remote schema contract.
SELECT payload FROM filters WHERE id IN (1, 4) ORDER BY id;
SELECT count(*) AS all_rows FROM filters;

-- Spark creates a format-v3 table, then DELETE and UPDATE produce deletion
-- vectors. Reading it through the FDW verifies REST metadata and delete-aware
-- scan wiring independently from the writable adapter.
CREATE FOREIGN TABLE v3_mutations (
    id integer,
    payload text
)
SERVER iceberg_read_rest
OPTIONS (table 'fdw_reads.deletion_vectors_v3');
SELECT * FROM v3_mutations ORDER BY id;

-- Historical partition files remain readable after their source column is dropped.
CREATE FOREIGN TABLE dropped_partition_source_v2 ()
SERVER iceberg_read_rest
OPTIONS (table 'fdw_reads.dropped_partition_source_v2');
SELECT array_agg(id ORDER BY id) AS dropped_source_rows
FROM dropped_partition_source_v2;

--
-- Exact, conservative, and residual pushdown plans and parameters
--

-- Exact, conservative, and unsupported filters must remain distinguishable in
-- both the plan and result.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT payload FROM filters WHERE id = 2;
SELECT array_agg(id ORDER BY id) AS exact_rows
FROM filters WHERE id = 2;

EXPLAIN (VERBOSE, COSTS OFF)
SELECT id FROM filters WHERE event_date = DATE '2024-01-02';
SELECT array_agg(id ORDER BY id) AS conservative_rows
FROM filters WHERE event_date = DATE '2024-01-02';

EXPLAIN (VERBOSE, COSTS OFF)
SELECT id FROM filters WHERE length(payload) = 3;
SELECT array_agg(id ORDER BY id) AS residual_rows
FROM filters WHERE length(payload) = 3;

EXPLAIN (VERBOSE, COSTS OFF)
SELECT id FROM filters
WHERE payload IS NULL OR (id >= 2 AND NOT id = 4);
SELECT array_agg(id ORDER BY id) AS boolean_and_null_rows
FROM filters
WHERE payload IS NULL OR (id >= 2 AND NOT id = 4);

-- Generic parameters (PARAM_EXTERN) and lateral rescans (PARAM_EXEC) exercise
-- runtime binding without rebuilding the schema contract per row.
SET plan_cache_mode = force_generic_plan;
PREPARE iceberg_read_by_id(integer) AS
SELECT payload FROM filters WHERE id = $1;
EXPLAIN (VERBOSE, COSTS OFF) EXECUTE iceberg_read_by_id(2);
EXECUTE iceberg_read_by_id(1);
EXECUTE iceberg_read_by_id(3);
DEALLOCATE iceberg_read_by_id;
RESET plan_cache_mode;

EXPLAIN (VERBOSE, COSTS OFF)
SELECT wanted.id, matched.payload
FROM (VALUES (1), (4)) AS wanted(id)
CROSS JOIN LATERAL (
    SELECT payload
    FROM filters
    WHERE filters.id = wanted.id
    OFFSET 0
) AS matched;

SELECT wanted.id, matched.payload
FROM (VALUES (1), (4)) AS wanted(id)
CROSS JOIN LATERAL (
    SELECT payload
    FROM filters
    WHERE filters.id = wanted.id
    OFFSET 0
) AS matched
ORDER BY wanted.id;

--
-- Stale cached-plan invalidation and no-vending storage routing
--

-- Replace both the remote UUID and schema: the stale-plan error takes precedence
-- over binding the now-absent payload column. Other read fixtures stay intact.
CREATE FOREIGN TABLE cached_plan ()
SERVER iceberg_read_rest
OPTIONS (table 'fdw_cached_plan.filter_rows_v2');
PREPARE iceberg_stale_read AS
SELECT payload FROM cached_plan WHERE id = 2;
EXECUTE iceberg_stale_read;
\set iceberg_fixture cached-plan
\i include/iceberg_fixture.sql
EXECUTE iceberg_stale_read;
DEALLOCATE iceberg_stale_read;

-- The no-vending path selects the longest normalized scope and supports a
-- second bucket through an independent profile.
CREATE FOREIGN TABLE fallback_main ()
SERVER iceberg_read_fallback
OPTIONS (table 'fdw_reads.rows_v2');
CREATE FOREIGN TABLE fallback_second_bucket ()
SERVER iceberg_read_fallback
OPTIONS (table 'fdw_reads.second_bucket_v2');
SELECT * FROM fallback_main ORDER BY id;
SELECT * FROM fallback_second_bucket ORDER BY id;

-- Two storage profiles with the same normalized scope fail as ambiguous.
-- Enable DETAIL only here to verify the conflicting profile names in the cause.
CREATE SERVER iceberg_read_storage_ambiguous
TYPE 'storage'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (
    provider 's3_compatible',
    endpoint :'regress_s3_endpoint',
    region :'regress_s3_region',
    scope :'regress_bucket_a_narrow_scope',
    allow_http 'true',
    virtual_hosted_style_request 'false'
);
CREATE USER MAPPING FOR CURRENT_USER SERVER iceberg_read_storage_ambiguous
OPTIONS (
    access_key_id :'regress_s3_access_key_id',
    secret_access_key :'regress_s3_secret_access_key'
);
\set VERBOSITY default
SELECT * FROM fallback_main;
\set VERBOSITY terse

--
-- Nested JSONB schema binding, direct materialization, and V3 nanoseconds
--

IMPORT FOREIGN SCHEMA fdw_nested LIMIT TO (rows_v2)
FROM SERVER iceberg_read_rest INTO iceberg_fdw_read;

-- Defaults preserve native basic arrays and use JSONB for complex columns.
SELECT attname, format_type(atttypid, atttypmod) AS type
FROM pg_attribute
WHERE attrelid = 'rows_v2'::regclass
  AND attnum > 0 AND NOT attisdropped
ORDER BY attnum;

-- Nested struct fields preserve numeric precision, hex binary, UTC/local ISO
-- temporal formatting, JSON null fields, and full float precision even when
-- SQL extra_float_digits rounds.
SET extra_float_digits = 0;
SELECT key, value
FROM rows_v2, LATERAL jsonb_each(record) AS fields(key, value)
WHERE id = 1
ORDER BY key COLLATE "C";
RESET extra_float_digits;

-- Row 1 carries recursive values and structured map keys; row 2 has empty
-- containers; row 3 has SQL NULLs across every nested and array column.
SELECT id, record FROM rows_v2 WHERE id IN (2, 3) ORDER BY id;
SELECT id, items, labels FROM rows_v2 ORDER BY id;
SELECT id, indexed, structured, numbers FROM rows_v2 ORDER BY id;

-- Explicit declarations use JSONB for nested values and native arrays for basic lists.
CREATE FOREIGN TABLE explicit_types (
    id integer,
    record jsonb,
    items jsonb,
    labels jsonb,
    indexed jsonb,
    structured jsonb,
    numbers integer[]
)
SERVER iceberg_read_rest
OPTIONS (table 'fdw_nested.rows_v2');
SELECT id, numbers FROM explicit_types ORDER BY id;

CREATE FOREIGN TABLE nanos ()
SERVER iceberg_read_rest
OPTIONS (table 'fdw_nanos.rows_v3');

-- Top-level timestamps floor to PG microseconds; nested values retain nanoseconds.
SELECT id,
       (extract(epoch FROM ts) * 1000000)::bigint AS ts_us,
       (extract(epoch FROM tz) * 1000000)::bigint AS tz_us
FROM nanos
ORDER BY id;

SELECT id,
       detail ->> 'ts' AS nested_ts,
       detail ->> 'tz' AS nested_tz
FROM nanos
WHERE id BETWEEN 4 AND 6
ORDER BY id;

--
-- Multi-batch decoding, ANALYZE, and decode error recovery
--

CREATE FOREIGN TABLE batches ()
SERVER iceberg_read_rest
OPTIONS (table 'fdw_nested.batches_v2');

-- Every nested output must belong to its own row across batch transitions.
SELECT count(*) AS rows,
       count(*) FILTER (
           WHERE value IS DISTINCT FROM jsonb_build_object(
               'id', id, 'values', jsonb_build_array(id, NULL))
       ) AS mismatches
FROM batches;

-- ANALYZE uses its own row context and materializes the same nested columns.
ANALYZE batches;
SELECT reltuples FROM pg_class WHERE oid = 'batches'::regclass;

-- Invalid Arrow strings must fail at the statement boundary, then permit
-- another scan. The UPDATE target scan decodes every column and reports the
-- same provider error and SQLSTATE.
CREATE FOREIGN TABLE invalid_string ()
SERVER iceberg_read_rest
OPTIONS (table 'fdw_nested.invalid_string_v2');

SELECT value FROM invalid_string;
\echo :LAST_ERROR_SQLSTATE
UPDATE invalid_string SET id = id;
\echo :LAST_ERROR_SQLSTATE

SELECT id, numbers FROM rows_v2 ORDER BY id;

--
-- Cleanup
--

RESET max_parallel_workers_per_gather;
RESET lagodb.query_offload_mode;
RESET search_path;

DROP SCHEMA iceberg_fdw_read CASCADE;
DROP SERVER iceberg_read_rest CASCADE;
DROP SERVER iceberg_read_fallback CASCADE;
DROP SERVER iceberg_read_storage_vended CASCADE;
DROP SERVER iceberg_read_storage_broad CASCADE;
DROP SERVER iceberg_read_storage_narrow CASCADE;
DROP SERVER iceberg_read_storage_b CASCADE;
DROP SERVER iceberg_read_storage_ambiguous CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
