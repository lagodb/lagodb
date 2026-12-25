--
-- QUERY_OFFLOAD_DISTINCT
--
-- Aggregate-DISTINCT and query-level DISTINCT across primitive, temporal,
-- varlena, and fixed-width character(n) key types for managed Iceberg query
-- offload.
--
-- Scope vs. sibling regression suites:
--   * query_offload_distinct.sql covers aggregate DISTINCT, query DISTINCT,
--     DISTINCT ON rejection, and bpchar vs. char(n) key boundaries.
--   * query_offload_aggregates.sql covers single-relation GROUP BY and
--     non-DISTINCT aggregate families.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA query_offload_distinct;
SET search_path = query_offload_distinct, public;

SET lagodb.query_batch_rows = 2;

CREATE TABLE distinct_basic (
    id integer,
    value_bool boolean,
    value_i4 integer,
    value_f8 double precision,
    value_numeric numeric(12, 2),
    value_text text,
    value_text_c text COLLATE "C",
    value_date date,
    value_time time,
    value_timestamp timestamp,
    value_timestamptz timestamptz,
    value_uuid uuid,
    value_bytea bytea
) USING iceberg;

INSERT INTO distinct_basic VALUES
    (1, true, 10, 1.5, 1.25, 'alpha', 'alpha',
     DATE '2024-01-01', TIME '10:00:00',
     TIMESTAMP '2024-01-01 10:00:00',
     TIMESTAMPTZ '2024-01-01 10:00:00+00',
     UUID '00000000-0000-0000-0000-000000000001', '\x01'),
    (2, true, 10, 1.5, 1.25, 'alpha', 'alpha',
     DATE '2024-01-01', TIME '10:00:00',
     TIMESTAMP '2024-01-01 10:00:00',
     TIMESTAMPTZ '2024-01-01 10:00:00+00',
     UUID '00000000-0000-0000-0000-000000000001', '\x01'),
    (3, false, 20, 2.5, 2.50, 'beta', 'beta',
     DATE '2024-01-02', TIME '11:00:00',
     TIMESTAMP '2024-01-02 11:00:00',
     TIMESTAMPTZ '2024-01-02 11:00:00+00',
     UUID '00000000-0000-0000-0000-000000000002', '\x02'),
    (4, NULL, NULL, NULL, NULL, NULL, NULL,
     NULL, NULL, NULL, NULL, NULL, NULL),
    (5, true, NULL, 1.5, 1.25, 'alpha', 'alpha',
     DATE '2024-01-01', TIME '10:00:00',
     TIMESTAMP '2024-01-01 10:00:00',
     TIMESTAMPTZ '2024-01-01 10:00:00+00',
     UUID '00000000-0000-0000-0000-000000000001', '\x01');

-- ============================================================================
-- Aggregate DISTINCT across the primitive and output families.
-- ============================================================================

SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(DISTINCT value_bool) AS bool_values,
       count(DISTINCT value_i4) AS i4_values,
       count(DISTINCT value_f8) AS f8_values,
       count(DISTINCT value_numeric) AS numeric_values,
       count(DISTINCT value_text) AS text_values,
       count(DISTINCT value_date) AS date_values,
       count(DISTINCT value_time) AS time_values,
       count(DISTINCT value_timestamp) AS timestamp_values,
       count(DISTINCT value_timestamptz) AS timestamptz_values,
       count(DISTINCT value_uuid) AS uuid_values,
       count(DISTINCT value_bytea) AS bytea_values,
       min(DISTINCT value_i4) AS min_i4,
       max(DISTINCT value_i4) AS max_i4,
       sum(DISTINCT value_i4) AS sum_i4,
       avg(DISTINCT value_i4)::numeric(20, 4) AS avg_i4,
       round(var_pop(DISTINCT value_i4), 6) AS var_pop_i4,
       bool_and(DISTINCT value_bool) AS all_true,
       bool_or(DISTINCT value_bool) AS any_true,
       array_agg(DISTINCT value_i4 ORDER BY value_i4) AS ordered_i4,
       array_agg(DISTINCT value_i4 ORDER BY value_i4)
           FILTER (WHERE id <= 4) AS filtered_ordered_i4,
       string_agg(DISTINCT value_text_c, ',' ORDER BY value_text_c) AS ordered_text,
       array_agg(DISTINCT value_text_c ORDER BY value_text_c) AS ordered_texts
FROM distinct_basic;

SELECT count(DISTINCT value_bool) AS bool_values,
       count(DISTINCT value_i4) AS i4_values,
       count(DISTINCT value_f8) AS f8_values,
       count(DISTINCT value_numeric) AS numeric_values,
       count(DISTINCT value_text) AS text_values,
       count(DISTINCT value_date) AS date_values,
       count(DISTINCT value_time) AS time_values,
       count(DISTINCT value_timestamp) AS timestamp_values,
       count(DISTINCT value_timestamptz) AS timestamptz_values,
       count(DISTINCT value_uuid) AS uuid_values,
       count(DISTINCT value_bytea) AS bytea_values,
       min(DISTINCT value_i4) AS min_i4,
       max(DISTINCT value_i4) AS max_i4,
       sum(DISTINCT value_i4) AS sum_i4,
       avg(DISTINCT value_i4)::numeric(20, 4) AS avg_i4,
       round(var_pop(DISTINCT value_i4), 6) AS var_pop_i4,
       bool_and(DISTINCT value_bool) AS all_true,
       bool_or(DISTINCT value_bool) AS any_true,
       array_agg(DISTINCT value_i4 ORDER BY value_i4) AS ordered_i4,
       array_agg(DISTINCT value_i4 ORDER BY value_i4)
           FILTER (WHERE id <= 4) AS filtered_ordered_i4,
       string_agg(DISTINCT value_text_c, ',' ORDER BY value_text_c) AS ordered_text,
       array_agg(DISTINCT value_text_c ORDER BY value_text_c) AS ordered_texts
FROM distinct_basic;

-- ============================================================================
-- Query-level DISTINCT over fixed-width, temporal, and varlena keys.
-- ============================================================================

EXPLAIN (COSTS OFF)
SELECT DISTINCT value_bool,
                value_i4,
                value_f8,
                value_numeric
FROM distinct_basic
ORDER BY value_bool NULLS LAST,
         value_i4 NULLS LAST,
         value_f8 NULLS LAST,
         value_numeric NULLS LAST;

SELECT DISTINCT value_bool,
                value_i4,
                value_f8,
                value_numeric
FROM distinct_basic
ORDER BY value_bool NULLS LAST,
         value_i4 NULLS LAST,
         value_f8 NULLS LAST,
         value_numeric NULLS LAST;

EXPLAIN (COSTS OFF)
SELECT DISTINCT value_text_c,
                value_date,
                value_time,
                value_timestamp,
                value_timestamptz,
                value_uuid,
                value_bytea
FROM distinct_basic
ORDER BY value_text_c NULLS LAST,
         value_date NULLS LAST,
         value_time NULLS LAST,
         value_timestamp NULLS LAST,
         value_timestamptz NULLS LAST,
         value_uuid NULLS LAST,
         value_bytea NULLS LAST;

SELECT DISTINCT value_text_c,
                value_date,
                value_time,
                value_timestamp,
                value_timestamptz,
                value_uuid,
                value_bytea
FROM distinct_basic
ORDER BY value_text_c NULLS LAST,
         value_date NULLS LAST,
         value_time NULLS LAST,
         value_timestamp NULLS LAST,
         value_timestamptz NULLS LAST,
         value_uuid NULLS LAST,
         value_bytea NULLS LAST;

-- Query-level DISTINCT followed by ORDER BY sorts boolean, uuid, bytea, date,
-- time, and timestamp keys in the engine: each has one Arrow representation
-- ordered as PostgreSQL's btree comparison, peers included, so rows 1, 2, and
-- 5 tie on every preceding key and reach id DESC.
EXPLAIN (COSTS OFF)
SELECT DISTINCT id,
                value_bool,
                value_uuid,
                value_bytea,
                value_date,
                value_time,
                value_timestamp,
                value_timestamptz
FROM distinct_basic
ORDER BY value_bool DESC NULLS LAST,
         value_uuid,
         value_bytea DESC,
         value_date,
         value_time DESC,
         value_timestamp,
         value_timestamptz DESC,
         id DESC;

SELECT DISTINCT id,
                value_bool,
                value_uuid,
                value_bytea,
                value_date,
                value_time,
                value_timestamp,
                value_timestamptz
FROM distinct_basic
ORDER BY value_bool DESC NULLS LAST,
         value_uuid,
         value_bytea DESC,
         value_date,
         value_time DESC,
         value_timestamp,
         value_timestamptz DESC,
         id DESC;

-- ============================================================================
-- Exact residual, provider pruning, and DISTINCT ON boundary.
-- ============================================================================

-- The integer conjunct is available for Iceberg pruning; quote_ident(value_text)
-- remains in the complete DataFusion residual as one PostgreSQL UDF.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT DISTINCT value_i4
FROM distinct_basic
WHERE id <= 4 AND quote_ident(value_text) = 'alpha'
ORDER BY value_i4 NULLS LAST;

SELECT DISTINCT value_i4
FROM distinct_basic
WHERE id <= 4 AND quote_ident(value_text) = 'alpha'
ORDER BY value_i4 NULLS LAST;

-- DISTINCT ON remains outside the query-level DISTINCT capability.
EXPLAIN (COSTS OFF)
SELECT DISTINCT ON (value_i4) value_i4, id
FROM distinct_basic
ORDER BY value_i4 NULLS LAST, id;

SELECT DISTINCT ON (value_i4) value_i4, id
FROM distinct_basic
ORDER BY value_i4 NULLS LAST, id;

-- ============================================================================
-- Text-family DISTINCT: fixed character(n) vs. unconstrained bpchar.
-- ============================================================================

CREATE TABLE distinct_text_keys (
    value_bpchar bpchar,
    value_char char(3) COLLATE "C"
) USING iceberg;

INSERT INTO distinct_text_keys VALUES
    ('a', 'ab'), ('a ', 'ab '), ('b', 'b'), (NULL, NULL);

EXPLAIN (COSTS OFF)
SELECT DISTINCT value_char
FROM distinct_text_keys
ORDER BY value_char NULLS LAST;

SELECT DISTINCT value_char
FROM distinct_text_keys
ORDER BY value_char NULLS LAST;

EXPLAIN (COSTS OFF)
SELECT count(DISTINCT value_char) AS char_values
FROM distinct_text_keys;

SELECT count(DISTINCT value_char) AS char_values
FROM distinct_text_keys;

EXPLAIN (COSTS OFF)
SELECT DISTINCT value_bpchar FROM distinct_text_keys;

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET lagodb.query_batch_rows;
RESET lagodb.query_offload_mode;
RESET lagodb.customscan_mode;
RESET search_path;
DROP SCHEMA query_offload_distinct CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
