--
-- QUERY_OFFLOAD_AGGREGATES
--
-- Single-relation grouping, aggregate families, FILTER/HAVING, aggregate-local
-- ORDER BY classification, float/int8/numeric precision boundaries,
-- aggregation below a join, and PARAM_EXTERN binding for managed Iceberg
-- query offload.
-- PostgreSQL 15 has no presorted aggregates, so its plans have no Sort below
-- an ordered or DISTINCT aggregate; _1.out is the PostgreSQL 15 output.
--
-- Scope vs. sibling regression suites:
--   * query_offload_aggregates.sql covers single-relation GROUP BY, aggregate
--     functions, FILTER/HAVING, aggregation below a join, and GUC ownership
--     on managed Iceberg tables.
--   * query_offload_distinct.sql covers aggregate DISTINCT and query DISTINCT.
--   * query_offload_expressions.sql covers scalar expressions, arithmetic, and
--     PostgreSQL fallback converter boundaries.
--   * query_offload_foreign_tables.sql covers foreign Iceberg tables.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA query_offload_aggregates;
SET search_path = query_offload_aggregates, public;

-- A small batch limit exercises multiple Arrow batches.
SET lagodb.query_batch_rows = 2;

CREATE TABLE aggregate_basic (
    id integer,
    group_i4 integer,
    group_i8 bigint,
    value_i2 smallint,
    value_i4 integer,
    value_i8 bigint,
    value_f4 real,
    value_f8 double precision,
    value_numeric numeric(12, 2),
    value_bool boolean,
    value_date date,
    value_time time,
    value_timestamp timestamp,
    value_timestamptz timestamptz,
    value_text text,
    value_text_c text COLLATE "C"
) USING iceberg;

INSERT INTO aggregate_basic VALUES
    (1, 1, 10,  1,  10,  100,  1.0,  10.0,  1.25, true,
     DATE '2024-01-01', TIME '10:00:00',
     TIMESTAMP '2024-01-01 10:00:00',
     TIMESTAMPTZ '2024-01-01 10:00:00+00', 'alpha', 'alpha'),
    (2, 1, 10,  2,  20,  200,  2.0,  20.0,  2.50, false,
     DATE '2024-01-02', TIME '11:00:00',
     TIMESTAMP '2024-01-02 11:00:00',
     TIMESTAMPTZ '2024-01-02 11:00:00+00', 'beta', 'beta'),
    (3, 2, 20, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
     NULL, NULL, NULL, NULL, NULL, NULL),
    (4, 2, 20, -2, -20, -200, -2.0, -20.0, -2.50, true,
     DATE '2023-12-31', TIME '09:00:00',
     TIMESTAMP '2023-12-31 09:00:00',
     TIMESTAMPTZ '2023-12-31 09:00:00+00', 'alpha', 'alpha'),
    (5, 2, 30,  3,  30,  300,  3.0,  30.0,  3.75, false,
     DATE '2024-01-03', TIME '12:00:00',
     TIMESTAMP '2024-01-03 12:00:00',
     TIMESTAMPTZ '2024-01-03 12:00:00+00', 'gamma', 'gamma'),
    (6, 3, 30, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
     NULL, NULL, NULL, NULL, NULL, NULL);

-- ============================================================================
-- GUC ownership: either path family remains usable while the other is off.
-- ============================================================================

-- Relation CustomScan only.
SET lagodb.customscan_mode = 'force';
SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM aggregate_basic
WHERE id = 1;

-- Query offload only.
SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM aggregate_basic
WHERE id = 1;

-- Auto mode prices the offload path against PostgreSQL's plan. Extreme engine
-- costs make each side win whatever the calibrated defaults are.
SET lagodb.query_offload_mode = 'auto';
SET lagodb.query_offload_setup_cost = 1e10;
EXPLAIN (COSTS OFF)
SELECT group_i4, count(*)
FROM aggregate_basic
GROUP BY group_i4;

SET lagodb.query_offload_setup_cost = 0;
SET lagodb.query_offload_cpu_cost_multiplier = 0;
EXPLAIN (COSTS OFF)
SELECT group_i4, count(*)
FROM aggregate_basic
GROUP BY group_i4;

-- The Iceberg reader's per-row CPU prices only the relation CustomScan, which
-- replaces the SeqScan when CustomScan is on. Against an offload path costing
-- its setup of 10 plus the same pages, the reader cost of the six rows decides:
-- nothing at multiplier 0, and 6 * cpu_tuple_cost * 1000 = 60 at 1000.
SET lagodb.customscan_mode = 'auto';
SET lagodb.query_offload_setup_cost = 10;
SET lagodb_iceberg.scan_cpu_cost_multiplier = 0;
EXPLAIN (COSTS OFF)
SELECT group_i4, count(*)
FROM aggregate_basic
GROUP BY group_i4;

SET lagodb_iceberg.scan_cpu_cost_multiplier = 1000;
EXPLAIN (COSTS OFF)
SELECT group_i4, count(*)
FROM aggregate_basic
GROUP BY group_i4;
RESET lagodb_iceberg.scan_cpu_cost_multiplier;
RESET lagodb.query_offload_setup_cost;
RESET lagodb.query_offload_cpu_cost_multiplier;
SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_mode = 'force';

-- ============================================================================
-- Metadata COUNT: exact snapshot counts and reader fallback for deletes.
-- ============================================================================

CREATE TABLE metadata_count (id integer) USING iceberg;
-- An empty snapshot still produces one COUNT row.
SELECT count(*) FROM metadata_count;
-- Count all rows across two files, including NULL, using a reusable plan.
INSERT INTO metadata_count VALUES (1), (NULL);
INSERT INTO metadata_count VALUES (3);
PREPARE metadata_count_plan AS SELECT count(*) FROM metadata_count;
EXECUTE metadata_count_plan;
-- COUNT(column) must retain NULL exclusion.
SELECT count(id) FROM metadata_count;
-- Each execution sees current transaction data, not a cached COUNT value.
BEGIN;
INSERT INTO metadata_count VALUES (4);
EXECUTE metadata_count_plan;
ROLLBACK;
EXECUTE metadata_count_plan;
DEALLOCATE metadata_count_plan;
-- A positional delete requires reader fallback instead of raw file counts.
DELETE FROM metadata_count WHERE id = 1;
SELECT count(*) FROM metadata_count;
DROP TABLE metadata_count;

-- ============================================================================
-- Unfiltered and filtered grouped aggregates, pure GROUP BY, COUNT, and
-- integer MIN/MAX. The filtered EXPLAIN must show both the exact `Filter`
-- evaluated by DataFusion and the provider-accepted `Pushed Filter` used
-- for Iceberg storage pruning.
-- ============================================================================

EXPLAIN (COSTS OFF)
SELECT group_i4,
       group_i8,
       count(*) AS rows,
       count(value_i4) AS nonnull_i4,
       min(value_i4) AS min_i4,
       max(value_i4) AS max_i4,
       min(value_i8) AS min_i8,
       max(value_i8) AS max_i8
FROM aggregate_basic
GROUP BY group_i4, group_i8
ORDER BY group_i4, group_i8;

SELECT group_i4,
       group_i8,
       count(*) AS rows,
       count(value_i4) AS nonnull_i4,
       min(value_i4) AS min_i4,
       max(value_i4) AS max_i4,
       min(value_i8) AS min_i8,
       max(value_i8) AS max_i8
FROM aggregate_basic
GROUP BY group_i4, group_i8
ORDER BY group_i4, group_i8;

EXPLAIN (COSTS OFF)
SELECT group_i4,
       count(*) AS rows,
       min(value_i4) AS min_i4,
       max(value_i4) AS max_i4
FROM aggregate_basic
WHERE id >= 2
GROUP BY group_i4
ORDER BY group_i4;

SELECT group_i4,
       count(*) AS rows,
       min(value_i4) AS min_i4,
       max(value_i4) AS max_i4
FROM aggregate_basic
WHERE id >= 2
GROUP BY group_i4
ORDER BY group_i4;

EXPLAIN (COSTS OFF)
SELECT group_i4, group_i8
FROM aggregate_basic
GROUP BY group_i4, group_i8
ORDER BY group_i4, group_i8;

SELECT group_i4, group_i8
FROM aggregate_basic
GROUP BY group_i4, group_i8
ORDER BY group_i4, group_i8;

-- PostgreSQL 16 and later drop a GROUP BY key equal to a constant from the
-- keys they group by, but still aggregate by group: no input row yields no
-- group, not one row counting zero.
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows
FROM aggregate_basic
WHERE group_i4 = 42
GROUP BY group_i4;

SELECT count(*) AS rows
FROM aggregate_basic
WHERE group_i4 = 42
GROUP BY group_i4;

-- Boolean and date keys share query DISTINCT's native grouping domain.
EXPLAIN (COSTS OFF)
SELECT value_bool, value_date, count(*) AS rows
FROM aggregate_basic
GROUP BY value_bool, value_date
ORDER BY value_bool, value_date;

SELECT value_bool, value_date, count(*) AS rows
FROM aggregate_basic
GROUP BY value_bool, value_date
ORDER BY value_bool, value_date;

-- A time key groups on the engine's time values, as DISTINCT does; the two
-- NULL times form one group.
EXPLAIN (COSTS OFF)
SELECT value_time, count(*) AS rows
FROM aggregate_basic
GROUP BY value_time
ORDER BY value_time;

SELECT value_time, count(*) AS rows
FROM aggregate_basic
GROUP BY value_time
ORDER BY value_time;

-- extract(year from date) groups on the engine's integer year; the output
-- converts it to NUMERIC.
EXPLAIN (COSTS OFF)
SELECT extract(year from value_date) AS year, sum(value_numeric) AS total
FROM aggregate_basic
GROUP BY extract(year from value_date)
ORDER BY year;

SELECT extract(year from value_date) AS year, sum(value_numeric) AS total
FROM aggregate_basic
GROUP BY extract(year from value_date)
ORDER BY year;

-- The year compares as an integer with NUMERIC constants bound as exact
-- int4, in WHERE IN lists and HAVING: the NULL years fail the list, and
-- HAVING removes 2023.
EXPLAIN (COSTS OFF)
SELECT extract(year from value_date) AS year, count(*) AS rows
FROM aggregate_basic
WHERE extract(year from value_date) IN (2023, 2024)
GROUP BY extract(year from value_date)
HAVING extract(year from value_date) > 2023
ORDER BY year;

SELECT extract(year from value_date) AS year, count(*) AS rows
FROM aggregate_basic
WHERE extract(year from value_date) IN (2023, 2024)
GROUP BY extract(year from value_date)
HAVING extract(year from value_date) > 2023
ORDER BY year;

-- Integers PostgreSQL casts to NUMERIC compare with the year as integers, an
-- int4 and an int8 alike; a fixed decimal compares in the common decimal
-- type. The list matches only the 2024 rows.
EXPLAIN (COSTS OFF)
SELECT count(*) FILTER (WHERE extract(year from value_date) = group_i4 + 2022)
           AS int4_years,
       count(*) FILTER (WHERE extract(year from value_date) = group_i8 + 2014)
           AS int8_years,
       count(*) FILTER (WHERE extract(year from value_date) > value_numeric * 1000)
           AS decimal_years,
       count(*) FILTER (WHERE extract(year from value_date) IN (2024, 2025))
           AS listed_years
FROM aggregate_basic;

SELECT count(*) FILTER (WHERE extract(year from value_date) = group_i4 + 2022)
           AS int4_years,
       count(*) FILTER (WHERE extract(year from value_date) = group_i8 + 2014)
           AS int8_years,
       count(*) FILTER (WHERE extract(year from value_date) > value_numeric * 1000)
           AS decimal_years,
       count(*) FILTER (WHERE extract(year from value_date) IN (2024, 2025))
           AS listed_years
FROM aggregate_basic;

-- A generic plan keeps integer parameters, which compare the same way.
SET plan_cache_mode = force_generic_plan;
PREPARE year_rows(integer, bigint) AS
SELECT count(*) FILTER (WHERE extract(year from value_date) = $1) AS single,
       count(*) FILTER (WHERE extract(year from value_date) IN ($1, $2)) AS listed
FROM aggregate_basic;
EXPLAIN (COSTS OFF) EXECUTE year_rows(2023, 2024);
EXECUTE year_rows(2023, 2024);
DEALLOCATE year_rows;
RESET plan_cache_mode;

-- An integer AVG is Float64 in the engine: HAVING compares it with a fixed
-- decimal and computes + - * over it in float8.
EXPLAIN (COSTS OFF)
SELECT group_i4, avg(value_i4) AS average
FROM aggregate_basic
GROUP BY group_i4
HAVING avg(value_i4) > max(value_numeric)
   AND avg(value_i4) - avg(value_numeric) > 10
   AND avg(value_i4) * 2 > 10
ORDER BY group_i4;

SELECT group_i4, avg(value_i4) AS average
FROM aggregate_basic
GROUP BY group_i4
HAVING avg(value_i4) > max(value_numeric)
   AND avg(value_i4) - avg(value_numeric) > 10
   AND avg(value_i4) * 2 > 10
ORDER BY group_i4;

-- The query's own HAVING forms no equivalence class, so a Float64 equality
-- there runs in the engine.
EXPLAIN (COSTS OFF)
SELECT group_i4, avg(value_i4) AS average
FROM aggregate_basic
GROUP BY group_i4
HAVING avg(value_i4) = 15
ORDER BY group_i4;

SELECT group_i4, avg(value_i4) AS average
FROM aggregate_basic
GROUP BY group_i4
HAVING avg(value_i4) = 15
ORDER BY group_i4;

-- In a subquery's HAVING, a simple CASE over the Float64 average attributes
-- its divergence to the outer CASE rather than its CaseTestExpr placeholder,
-- so a sibling exact CASE equality still offloads.
EXPLAIN (COSTS OFF)
SELECT s.group_i4
FROM (SELECT group_i4 FROM aggregate_basic GROUP BY group_i4
      HAVING CASE avg(value_i4) WHEN 0 THEN 0 ELSE 1 END > 0
         AND CASE sum(value_numeric) WHEN 3.75 THEN 1 ELSE 0 END = 1) AS s
ORDER BY s.group_i4;

SELECT s.group_i4
FROM (SELECT group_i4 FROM aggregate_basic GROUP BY group_i4
      HAVING CASE avg(value_i4) WHEN 0 THEN 0 ELSE 1 END > 0
         AND CASE sum(value_numeric) WHEN 3.75 THEN 1 ELSE 0 END = 1) AS s
ORDER BY s.group_i4;

-- A COALESCE mixing the integer year with a NUMERIC constant has no engine
-- representation, so HAVING does not compare it in float8, where the
-- constant would round to 2024: no group matches.
EXPLAIN (COSTS OFF)
SELECT extract(year from value_date) AS year, count(*) AS rows
FROM aggregate_basic
GROUP BY extract(year from value_date)
HAVING coalesce(extract(year from value_date), 0) = 2024.0000000000000001;

SELECT extract(year from value_date) AS year, count(*) AS rows
FROM aggregate_basic
GROUP BY extract(year from value_date)
HAVING coalesce(extract(year from value_date), 0) = 2024.0000000000000001;

-- ============================================================================
-- Integer aggregates, aggregate FILTER, and HAVING.
-- Cast AVG results to a fixed scale so the accepted native-Float64 transition
-- contract is compared over values with a stable PostgreSQL representation.
-- ============================================================================

EXPLAIN (COSTS OFF)
SELECT group_i4,
       count(*) FILTER (WHERE id >= 2) AS filtered_rows,
       sum(value_i4) FILTER (WHERE id >= 2) AS filtered_sum_i4,
       sum(value_i2) AS sum_i2,
       sum(value_i4) AS sum_i4,
       sum(value_i8) AS sum_i8,
       avg(value_i2)::numeric(20, 4) AS avg_i2,
       avg(value_i4)::numeric(20, 4) AS avg_i4,
       avg(value_i8)::numeric(20, 4) AS avg_i8
FROM aggregate_basic
GROUP BY group_i4
HAVING count(*) >= 2
ORDER BY group_i4;

SELECT group_i4,
       count(*) FILTER (WHERE id >= 2) AS filtered_rows,
       sum(value_i4) FILTER (WHERE id >= 2) AS filtered_sum_i4,
       sum(value_i2) AS sum_i2,
       sum(value_i4) AS sum_i4,
       sum(value_i8) AS sum_i8,
       avg(value_i2)::numeric(20, 4) AS avg_i2,
       avg(value_i4)::numeric(20, 4) AS avg_i4,
       avg(value_i8)::numeric(20, 4) AS avg_i8
FROM aggregate_basic
GROUP BY group_i4
HAVING count(*) >= 2
ORDER BY group_i4;

-- HAVING over integer SUM and integer AVG exercises the Int64 and Float64
-- physical result domains used by the query engine.
EXPLAIN (COSTS OFF)
SELECT group_i4,
       sum(value_i4) AS sum_i4,
       avg(value_i4)::numeric(20, 4) AS avg_i4
FROM aggregate_basic
GROUP BY group_i4
HAVING sum(value_i4) >= 0 AND avg(value_i4) >= 10
ORDER BY group_i4;

SELECT group_i4,
       sum(value_i4) AS sum_i4,
       avg(value_i4)::numeric(20, 4) AS avg_i4
FROM aggregate_basic
GROUP BY group_i4
HAVING sum(value_i4) >= 0 AND avg(value_i4) >= 10
ORDER BY group_i4;

-- An integer AVG inside COALESCE keeps that Float64 comparison, while SUM
-- arithmetic compares exactly in its fixed decimal type.
EXPLAIN (COSTS OFF)
SELECT group_i4, sum(value_numeric) AS sum_numeric
FROM aggregate_basic
GROUP BY group_i4
HAVING coalesce(avg(value_i4), 0) >= 10 AND sum(value_numeric) * 2 > 1.00
ORDER BY group_i4;

SELECT group_i4, sum(value_numeric) AS sum_numeric
FROM aggregate_basic
GROUP BY group_i4
HAVING coalesce(avg(value_i4), 0) >= 10 AND sum(value_numeric) * 2 > 1.00
ORDER BY group_i4;

-- ============================================================================
-- Bounded NUMERIC, float, temporal, boolean, ARRAY_AGG, and STRING_AGG.
-- ============================================================================

EXPLAIN (COSTS OFF)
SELECT min(value_numeric) AS min_numeric,
       max(value_numeric) AS max_numeric,
       sum(value_numeric)::numeric(20, 2) AS sum_numeric,
       avg(value_numeric)::numeric(20, 4) AS avg_numeric
FROM aggregate_basic;

SELECT min(value_numeric) AS min_numeric,
       max(value_numeric) AS max_numeric,
       sum(value_numeric)::numeric(20, 2) AS sum_numeric,
       avg(value_numeric)::numeric(20, 4) AS avg_numeric
FROM aggregate_basic;

-- Only finite exactly representable float inputs are used here; NaN and
-- signed-zero differences are documented in docs/query-offload-semantics.md.
EXPLAIN (COSTS OFF)
SELECT min(value_f4) AS min_f4,
       max(value_f4) AS max_f4,
       sum(value_f4)::numeric(20, 4) AS sum_f4,
       avg(value_f4)::numeric(20, 4) AS avg_f4,
       min(value_f8) AS min_f8,
       max(value_f8) AS max_f8,
       sum(value_f8)::numeric(20, 4) AS sum_f8,
       avg(value_f8)::numeric(20, 4) AS avg_f8,
       min(value_date) AS min_date,
       max(value_date) AS max_date,
       min(value_time) AS min_time,
       max(value_time) AS max_time,
       min(value_timestamp) AS min_timestamp,
       max(value_timestamp) AS max_timestamp,
       min(value_timestamptz) AS min_timestamptz,
       max(value_timestamptz) AS max_timestamptz,
       bool_and(value_bool) AS all_true,
       bool_or(value_bool) AS any_true,
       array_agg(value_i4 ORDER BY id) AS ordered_i4,
       string_agg(value_text, ',' ORDER BY id) AS ordered_text,
       string_agg(value_text, NULL ORDER BY id) AS concatenated_text
FROM aggregate_basic;

SELECT min(value_f4) AS min_f4,
       max(value_f4) AS max_f4,
       sum(value_f4)::numeric(20, 4) AS sum_f4,
       avg(value_f4)::numeric(20, 4) AS avg_f4,
       min(value_f8) AS min_f8,
       max(value_f8) AS max_f8,
       sum(value_f8)::numeric(20, 4) AS sum_f8,
       avg(value_f8)::numeric(20, 4) AS avg_f8,
       min(value_date) AS min_date,
       max(value_date) AS max_date,
       min(value_time) AS min_time,
       max(value_time) AS max_time,
       min(value_timestamp) AS min_timestamp,
       max(value_timestamp) AS max_timestamp,
       min(value_timestamptz) AS min_timestamptz,
       max(value_timestamptz) AS max_timestamptz,
       bool_and(value_bool) AS all_true,
       bool_or(value_bool) AS any_true,
       array_agg(value_i4 ORDER BY id) AS ordered_i4,
       string_agg(value_text, ',' ORDER BY id) AS ordered_text,
       string_agg(value_text, NULL ORDER BY id) AS concatenated_text
FROM aggregate_basic;

-- ============================================================================
-- Aggregate-local ORDER BY classification.
-- ============================================================================

-- ORDER BY does not affect these transition functions. Query offload may
-- discard it after validating direct-column keys and built-in comparators.
EXPLAIN (COSTS OFF)
SELECT count(value_i4 ORDER BY value_time DESC) AS count_i4,
       min(value_i4 ORDER BY id DESC) AS min_i4,
       max(value_i4 ORDER BY id) AS max_i4,
       bool_and(value_bool ORDER BY value_bool DESC) AS all_true,
       string_agg(value_text_c, ',' ORDER BY value_time) AS ordered_time,
       string_agg(value_text_c, ',' ORDER BY value_text_c USING ~<~)
           AS ordered_pattern
FROM aggregate_basic;

SELECT count(value_i4 ORDER BY value_time DESC) AS count_i4,
       min(value_i4 ORDER BY id DESC) AS min_i4,
       max(value_i4 ORDER BY id) AS max_i4,
       bool_and(value_bool ORDER BY value_bool DESC) AS all_true,
       string_agg(value_text_c, ',' ORDER BY value_time) AS ordered_time,
       string_agg(value_text_c, ',' ORDER BY value_text_c USING ~<~)
           AS ordered_pattern
FROM aggregate_basic;

-- ARRAY_AGG honors ORDER BY, so a boolean key exercises the executed-order
-- BOOLOID admission rather than only the order-insensitive classification.
EXPLAIN (COSTS OFF)
SELECT array_agg(value_bool ORDER BY value_bool)
FROM aggregate_basic;

-- Floating transitions remain order-sensitive. SUM covers arithmetic state;
-- MIN and MAX separately protect their signed-zero and NaN transition rules.
EXPLAIN (COSTS OFF)
SELECT sum(value_f8 ORDER BY id)
FROM aggregate_basic;

EXPLAIN (COSTS OFF)
SELECT min(value_f8 ORDER BY id)
FROM aggregate_basic;

EXPLAIN (COSTS OFF)
SELECT max(value_f8 ORDER BY id)
FROM aggregate_basic;

-- Ignored ORDER BY expressions must be direct columns.
EXPLAIN (COSTS OFF)
SELECT count(value_i4 ORDER BY id + 0)
FROM aggregate_basic;

-- A user-defined btree ordering operator is not an admissible built-in even
-- when it delegates to the same comparison function.
CREATE OPERATOR #<# (
    LEFTARG = integer,
    RIGHTARG = integer,
    PROCEDURE = int4lt
);
CREATE OPERATOR FAMILY int4_ops USING btree;
ALTER OPERATOR FAMILY int4_ops USING btree ADD
    OPERATOR 1 #<# (integer, integer),
    OPERATOR 3 = (integer, integer);

EXPLAIN (COSTS OFF)
SELECT count(value_i4 ORDER BY id USING #<#)
FROM aggregate_basic;

DROP OPERATOR FAMILY int4_ops USING btree;
DROP OPERATOR #<# (integer, integer);

-- ============================================================================
-- Variance/stddev output and empty-input aggregate semantics.
-- ============================================================================

EXPLAIN (COSTS OFF)
SELECT round(var_pop(value_i4), 6) AS var_pop_i4,
       round(var_samp(value_i4), 6) AS var_samp_i4,
       round(stddev_pop(value_i4), 6) AS stddev_pop_i4,
       round(stddev_samp(value_i4), 6) AS stddev_samp_i4
FROM aggregate_basic
WHERE id <= 2;

SELECT round(var_pop(value_i4), 6) AS var_pop_i4,
       round(var_samp(value_i4), 6) AS var_samp_i4,
       round(stddev_pop(value_i4), 6) AS stddev_pop_i4,
       round(stddev_samp(value_i4), 6) AS stddev_samp_i4
FROM aggregate_basic
WHERE id <= 2;

EXPLAIN (COSTS OFF)
SELECT count(*) AS rows,
       count(value_i4) AS nonnull_i4,
       min(value_i4) AS min_i4,
       max(value_i4) AS max_i4,
       sum(value_i4) AS sum_i4,
       avg(value_i4)::numeric(20, 4) AS avg_i4
FROM aggregate_basic
WHERE id > 100;

SELECT count(*) AS rows,
       count(value_i4) AS nonnull_i4,
       min(value_i4) AS min_i4,
       max(value_i4) AS max_i4,
       sum(value_i4) AS sum_i4,
       avg(value_i4)::numeric(20, 4) AS avg_i4
FROM aggregate_basic
WHERE id > 100;

-- ============================================================================
-- Exact-expression fallback smoke coverage.
-- Detailed expression-shape, lazy-evaluation, codec, and overflow coverage
-- lives in query_offload_expressions.sql.
-- ============================================================================

-- The exact filter contains both conjuncts, while Iceberg receives only the
-- independently safe integer conjunct. VERBOSE also locks the shared
-- `Filter` / `Pushed Filter` EXPLAIN vocabulary.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT group_i4, count(*) AS rows
FROM aggregate_basic
WHERE id >= 2 AND quote_ident(value_text) = 'alpha'
GROUP BY group_i4
ORDER BY group_i4;

SELECT group_i4, count(*) AS rows
FROM aggregate_basic
WHERE id >= 2 AND quote_ident(value_text) = 'alpha'
GROUP BY group_i4
ORDER BY group_i4;

-- Aggregate FILTER and HAVING use the same exact-expression planner. Unary
-- minus keeps a PostgreSQL fallback over the aggregate output beneath native
-- mod(); mod(-x, 7) <= 0 selects the same groups as mod(x, 7) >= 0.
EXPLAIN (COSTS OFF)
SELECT group_i4,
       count(*) FILTER (WHERE quote_ident(value_text) = 'alpha') AS alpha_rows
FROM aggregate_basic
GROUP BY group_i4
HAVING mod(-sum(value_i4), 7) <= 0
ORDER BY group_i4;

SELECT group_i4,
       count(*) FILTER (WHERE quote_ident(value_text) = 'alpha') AS alpha_rows
FROM aggregate_basic
GROUP BY group_i4
HAVING mod(-sum(value_i4), 7) <= 0
ORDER BY group_i4;

-- PostgreSQL evaluates FILTER before aggregate arguments. This expression
-- argument must therefore keep the complete query on the native path.
EXPLAIN (COSTS OFF)
SELECT sum(abs(value_i4)) FILTER (WHERE id >= 2)
FROM aggregate_basic;

SELECT sum(abs(value_i4)) FILTER (WHERE id >= 2)
FROM aggregate_basic;

-- ============================================================================
-- Float, int8, and wide NUMERIC aggregate precision boundaries.
-- ============================================================================

-- SUM(real) must round to Float32 before HAVING, not only at final output.
-- 2^24 + 1 is exact in Float64 but rounds to 2^24 in Float32.
CREATE TABLE real_sum (group_id integer, value real) USING iceberg;
INSERT INTO real_sum VALUES (1, 16777216), (1, 1), (2, NULL);
SELECT group_id, sum(value) AS rounded
FROM real_sum
GROUP BY group_id
HAVING sum(value) = 16777216::real;

SELECT sum(value) AS empty_sum
FROM real_sum WHERE value < 0;

TRUNCATE real_sum;
INSERT INTO real_sum VALUES (1, 3e38::real), (1, 3e38::real);
SELECT sum(value) FROM real_sum;
DROP TABLE real_sum;

-- Float GROUP BY and HAVING comparison run in the engine; ORDER BY on a float
-- stays in PostgreSQL. The data holds a single NaN bit pattern, so the NaN
-- payload difference documented in docs/query-offload-semantics.md cannot
-- appear. It holds both 0 and -0, which form one group whose displayed sign
-- may differ from PostgreSQL; HAVING max(f8) > 0 filters that group out.
CREATE TABLE float_keys (id integer, f4 real, f8 double precision)
USING iceberg;
INSERT INTO float_keys VALUES
    (1, 0, 0), (2, '-0', '-0'), (3, 'NaN', 'NaN'), (4, 1.5, 1.5),
    (5, 1.5, 1.5), (6, -1.5, -1.5), (7, 'Infinity', 'Infinity'), (8, NULL, NULL);
EXPLAIN (COSTS OFF)
SELECT f4, count(*) AS rows
FROM float_keys
GROUP BY f4
HAVING max(f8) > 0
ORDER BY f4 DESC;

SELECT f4, count(*) AS rows
FROM float_keys
GROUP BY f4
HAVING max(f8) > 0
ORDER BY f4 DESC;

-- Infinity - Infinity is a NaN, which the engine may order below 0 where
-- PostgreSQL orders it above. The filter puts k in a class with 1, which
-- PostgreSQL drops from the sort keys, so its projection could compute k
-- 999 for a row the engine passed; the float key has no ordered path for
-- the engine's projection. The join is not offloaded, and PostgreSQL
-- filters out id 7.
EXPLAIN (COSTS OFF)
SELECT a.id,
       CASE WHEN a.f8 - 'Infinity' < 0 THEN 1
            WHEN a.id = 7 THEN 999 ELSE 1 END AS k
FROM float_keys AS a
JOIN float_keys AS b ON a.id = b.id
WHERE CASE WHEN a.f8 - 'Infinity' < 0 THEN 1
           WHEN a.id = 7 THEN 999 ELSE 1 END = 1
ORDER BY k, a.id DESC, b.f8;

SELECT a.id,
       CASE WHEN a.f8 - 'Infinity' < 0 THEN 1
            WHEN a.id = 7 THEN 999 ELSE 1 END AS k
FROM float_keys AS a
JOIN float_keys AS b ON a.id = b.id
WHERE CASE WHEN a.f8 - 'Infinity' < 0 THEN 1
           WHEN a.id = 7 THEN 999 ELSE 1 END = 1
ORDER BY k, a.id DESC, b.f8;

-- A class with a NaN constant: PostgreSQL replaces a.f8 = b.f8 with
-- a.f8 = 'NaN' and derives b.f8 = 'NaN' in an inner-side class across a
-- LEFT JOIN. Because NaN tests match every NaN while engine float comparisons
-- distinguish NaNs by sign, the entire level stays in PostgreSQL, whether the
-- inequality is in an outer-join condition or only in the output list.
INSERT INTO float_keys VALUES (9, NULL, 'NaN'), (9, NULL, -'NaN'::float8);
EXPLAIN (COSTS OFF)
SELECT a.id, b.id
FROM float_keys AS a
LEFT JOIN float_keys AS b
  ON a.id = b.id AND a.f8 = b.f8 AND a.f8 <> b.f8
WHERE a.f8 = 'NaN'::float8
ORDER BY a.id;

SELECT a.id, b.id
FROM float_keys AS a
LEFT JOIN float_keys AS b
  ON a.id = b.id AND a.f8 = b.f8 AND a.f8 <> b.f8
WHERE a.f8 = 'NaN'::float8
ORDER BY a.id;

EXPLAIN (COSTS OFF)
SELECT a.id, a.f8 <> b.f8 AS different
FROM float_keys AS a
JOIN float_keys AS b ON a.id = b.id AND a.f8 = b.f8
WHERE a.f8 = 'NaN'::float8
ORDER BY a.id;

SELECT a.id, a.f8 <> b.f8 AS different
FROM float_keys AS a
JOIN float_keys AS b ON a.id = b.id AND a.f8 = b.f8
WHERE a.f8 = 'NaN'::float8
ORDER BY a.id;

-- PostgreSQL proves the subquery's f8 distinct from its GROUP BY and may
-- stop the join it executes at the first match, while the engine would
-- group the two NaNs of id 9 apart. The subquery is not offloaded on its
-- own, so one row counts both.
CREATE TEMP TABLE nan_probe (f8 double precision);
INSERT INTO nan_probe VALUES ('NaN');
EXPLAIN (COSTS OFF)
SELECT h.f8, s.n
FROM nan_probe AS h
LEFT JOIN (SELECT f8, count(*) AS n
           FROM float_keys WHERE id = 9 GROUP BY f8) AS s
  ON h.f8 = s.f8;

SELECT h.f8, s.n
FROM nan_probe AS h
LEFT JOIN (SELECT f8, count(*) AS n
           FROM float_keys WHERE id = 9 GROUP BY f8) AS s
  ON h.f8 = s.f8;

DROP TABLE nan_probe;
DROP TABLE float_keys;

-- SUM(int8) accumulates in 128-bit integers: two int8 maxima exceed int8, and
-- HAVING compares the exact sum with an integral constant.
CREATE TABLE int8_sum (group_id integer, value bigint) USING iceberg;
INSERT INTO int8_sum VALUES
    (1, 9223372036854775807), (1, 9223372036854775807),
    (2, -9223372036854775808), (2, -1), (3, NULL);
EXPLAIN (COSTS OFF)
SELECT group_id, sum(value) AS total
FROM int8_sum
GROUP BY group_id
HAVING sum(value) > 9223372036854775807
ORDER BY group_id;

SELECT group_id, sum(value) AS total
FROM int8_sum
GROUP BY group_id
HAVING sum(value) > 9223372036854775807
ORDER BY group_id;

DROP TABLE int8_sum;

-- sum(numeric) over more than 18 digits accumulates in 128-bit integers and
-- raises when the sum leaves them, where PostgreSQL returns 39 digits. The
-- native avg keeps 4 more fractional digits in DataFusion's result type,
-- Decimal256 from 35 input digits on, so a 38-digit average is exact.
CREATE TABLE wide_sum (value numeric(38, 0)) USING iceberg;
INSERT INTO wide_sum VALUES
    (99999999999999999999999999999999999999),
    (99999999999999999999999999999999999999);
SELECT sum(value) AS total FROM wide_sum;
SELECT avg(value) AS average FROM wide_sum;
DROP TABLE wide_sum;

-- A Decimal256 average keeps its type where it is used: HAVING binds the
-- constant in it, a correlated subquery's average compares with the
-- numeric(36, 2) column in their common type, and the averages of a grouped
-- subquery are counted, summed and maximized, and grouped by.
CREATE TABLE wide_avg (group_id integer, value numeric(36, 2))
USING iceberg;
INSERT INTO wide_avg VALUES
    (1, 1.00), (1, 2.00), (1, 2.00),
    (2, -9999999999999999999999999999999999.99), (2, -0.01),
    (3, NULL), (4, 0.05), (5, 0.05);
EXPLAIN (COSTS OFF)
SELECT group_id, avg(value) AS average
FROM wide_avg
GROUP BY group_id
HAVING avg(value) < 1.67
ORDER BY group_id;

SELECT group_id, avg(value) AS average
FROM wide_avg
GROUP BY group_id
HAVING avg(value) < 1.67
ORDER BY group_id;

EXPLAIN (COSTS OFF)
SELECT o.group_id, o.value
FROM wide_avg AS o
WHERE o.value > (
    SELECT avg(i.value)
    FROM wide_avg AS i
    WHERE i.group_id = o.group_id
)
ORDER BY o.group_id, o.value;

SELECT o.group_id, o.value
FROM wide_avg AS o
WHERE o.value > (
    SELECT avg(i.value)
    FROM wide_avg AS i
    WHERE i.group_id = o.group_id
)
ORDER BY o.group_id, o.value;

EXPLAIN (COSTS OFF)
SELECT count(*) AS groups, count(DISTINCT average) AS averages,
       sum(average) AS total, max(average) AS highest
FROM (
    SELECT group_id, avg(value) AS average
    FROM wide_avg
    GROUP BY group_id
) AS g;

SELECT count(*) AS groups, count(DISTINCT average) AS averages,
       sum(average) AS total, max(average) AS highest
FROM (
    SELECT group_id, avg(value) AS average
    FROM wide_avg
    GROUP BY group_id
) AS g;

SELECT average, count(*) AS groups
FROM (
    SELECT group_id, avg(value) AS average
    FROM wide_avg
    GROUP BY group_id
) AS g
GROUP BY average
HAVING count(*) > 1;

-- Over 56 input digits, sum and avg accumulate in checked 256-bit integers.
-- Doubling an average computes in the operands' common Decimal256 type, so
-- the product and both aggregates keep its 76 digits and scale 12, where
-- PostgreSQL's product keeps scale 6. A group without values sums and
-- averages to NULL.
EXPLAIN (COSTS OFF)
SELECT sum(average * 2) AS doubled, avg(average * 2) AS doubled_average
FROM (
    SELECT group_id, avg(value) AS average
    FROM wide_avg
    GROUP BY group_id
) AS g;

SELECT sum(average * 2) AS doubled, avg(average * 2) AS doubled_average
FROM (
    SELECT group_id, avg(value) AS average
    FROM wide_avg
    GROUP BY group_id
) AS g;

EXPLAIN (COSTS OFF)
SELECT group_id, sum(average * 2) AS doubled,
       avg(average * 2) AS doubled_average
FROM (
    SELECT group_id, avg(value) AS average
    FROM wide_avg
    GROUP BY group_id
) AS g
GROUP BY group_id
ORDER BY group_id;

SELECT group_id, sum(average * 2) AS doubled,
       avg(average * 2) AS doubled_average
FROM (
    SELECT group_id, avg(value) AS average
    FROM wide_avg
    GROUP BY group_id
) AS g
GROUP BY group_id
ORDER BY group_id;

-- A constant whose typmod needs Decimal256 is bound exactly in the column's
-- type instead, so the comparison stays a filter of the scan.
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches
FROM wide_avg
WHERE value = 0.05::numeric(50, 2);

SELECT count(*) AS matches
FROM wide_avg
WHERE value = 0.05::numeric(50, 2);

-- The square of a 33-digit average fits 256-bit integers; the sum of two
-- leaves them and raises instead of wrapping. The average of one keeps 4
-- more fractional digits, which leave them too, where PostgreSQL returns the
-- square.
INSERT INTO wide_avg VALUES
    (6, 240000000000000000000000000000000.00),
    (7, 240000000000000000000000000000000.00);

SELECT sum(average * average) AS squared
FROM (
    SELECT group_id, avg(value) AS average
    FROM wide_avg
    WHERE group_id = 6
    GROUP BY group_id
) AS g;

SELECT sum(average * average) AS squared
FROM (
    SELECT group_id, avg(value) AS average
    FROM wide_avg
    WHERE group_id >= 6
    GROUP BY group_id
) AS g;

SELECT avg(average * average) AS squared_average
FROM (
    SELECT group_id, avg(value) AS average
    FROM wide_avg
    WHERE group_id = 6
    GROUP BY group_id
) AS g;

DROP TABLE wide_avg;

-- avg(numeric) keeps the input scale plus 4 digits and truncates: group 1
-- averages to 1.666666, where PostgreSQL returns 1.6666666666666667, so the
-- offloaded HAVING drops it.
CREATE TABLE numeric_avg (group_id integer, value numeric(15, 2)) USING iceberg;
INSERT INTO numeric_avg VALUES
    (1, 1.00), (1, 2.00), (1, 2.00), (2, 3.00), (2, NULL), (3, NULL);
EXPLAIN (COSTS OFF)
SELECT group_id, avg(value) AS average
FROM numeric_avg
GROUP BY group_id
HAVING avg(value) > 1.666666
ORDER BY group_id;

SELECT group_id, avg(value) AS average
FROM numeric_avg
GROUP BY group_id
HAVING avg(value) > 1.666666
ORDER BY group_id;

DROP TABLE numeric_avg;

-- ============================================================================
-- Float64 NUMERIC propagation, division, simple CASE, and HAVING unification.
-- ============================================================================

-- Coefficient of variation over grouped integers: stddev_samp(int4) * 1.000,
-- a HAVING simple CASE with Float64 division, and a CTE output CASE carrying
-- the Float64 representation into an outer self-join (the top-level ORDER BY
-- over Float64 NUMERIC stays in PG).
CREATE TABLE inv_stats (
    wh integer,
    item integer,
    moy integer,
    qty integer
) USING iceberg;
INSERT INTO inv_stats VALUES
    (1, 10, 1, 0), (1, 10, 1, 0), (1, 10, 1, 100),
    (1, 10, 2, 0), (1, 10, 2, 0), (1, 10, 2, 60),
    (1, 20, 1, 0), (1, 20, 1, 0),
    (1, 20, 2, 5), (1, 20, 2, 5);

EXPLAIN (COSTS OFF)
WITH inv AS (
    SELECT wh, item, moy, stdev, mean,
           CASE mean WHEN 0 THEN NULL ELSE stdev / mean END AS cov
    FROM (
        SELECT wh, item, moy,
               stddev_samp(qty) * 1.000 AS stdev,
               avg(qty) AS mean
        FROM inv_stats
        GROUP BY wh, item, moy
    ) AS foo
    WHERE CASE mean WHEN 0 THEN 0 ELSE stdev / mean END > 1
)
SELECT inv1.wh, inv1.item, inv1.moy AS moy1,
       inv1.mean::numeric(12, 4) AS mean1, inv1.cov::numeric(12, 4) AS cov1,
       inv2.moy AS moy2,
       inv2.mean::numeric(12, 4) AS mean2, inv2.cov::numeric(12, 4) AS cov2
FROM inv AS inv1
JOIN inv AS inv2 ON inv1.item = inv2.item AND inv1.wh = inv2.wh
WHERE inv1.moy = 1 AND inv2.moy = 2
ORDER BY inv1.wh, inv1.item, inv1.mean, inv1.cov;

WITH inv AS (
    SELECT wh, item, moy, stdev, mean,
           CASE mean WHEN 0 THEN NULL ELSE stdev / mean END AS cov
    FROM (
        SELECT wh, item, moy,
               stddev_samp(qty) * 1.000 AS stdev,
               avg(qty) AS mean
        FROM inv_stats
        GROUP BY wh, item, moy
    ) AS foo
    WHERE CASE mean WHEN 0 THEN 0 ELSE stdev / mean END > 1
)
SELECT inv1.wh, inv1.item, inv1.moy AS moy1,
       inv1.mean::numeric(12, 4) AS mean1, inv1.cov::numeric(12, 4) AS cov1,
       inv2.moy AS moy2,
       inv2.mean::numeric(12, 4) AS mean2, inv2.cov::numeric(12, 4) AS cov2
FROM inv AS inv1
JOIN inv AS inv2 ON inv1.item = inv2.item AND inv1.wh = inv2.wh
WHERE inv1.moy = 1 AND inv2.moy = 2
ORDER BY inv1.wh, inv1.item, inv1.mean, inv1.cov;

-- Float64-derived NUMERIC division inside a derived subquery follows
-- DataFusion's native IEEE semantics: finite/0 gives Infinity/-Infinity,
-- 0/0 gives NaN, and NULL stays NULL.
CREATE TABLE float_div_edge (
    grp integer,
    num integer,
    den integer
) USING iceberg;
INSERT INTO float_div_edge VALUES
    (1,  10, 2),
    (2,  10, 0),
    (3, -10, 0),
    (4,   0, 0),
    (5, NULL, 0);

EXPLAIN (COSTS OFF)
SELECT grp, quotient
FROM (
    SELECT grp, avg(num) / avg(den) AS quotient
    FROM float_div_edge
    GROUP BY grp
) AS q
ORDER BY grp;

SELECT grp, quotient
FROM (
    SELECT grp, avg(num) / avg(den) AS quotient
    FROM float_div_edge
    GROUP BY grp
) AS q
ORDER BY grp;

DROP TABLE float_div_edge;
DROP TABLE inv_stats;

-- Simple CASE over a fixed-decimal aggregate output and non-numeric HAVING
-- predicates remain natively offloaded after unifying scalar domains.
EXPLAIN (COSTS OFF)
SELECT group_i4, sum(value_numeric) AS total
FROM aggregate_basic
GROUP BY group_i4
HAVING max(value_date) >= DATE '2024-01-01'
   AND string_agg(value_text_c, ',' ORDER BY id) = 'alpha,beta'
   AND CASE sum(value_numeric) WHEN 3.75 THEN 10.00 ELSE 0.00 END > 5.00
ORDER BY group_i4;

SELECT group_i4, sum(value_numeric) AS total
FROM aggregate_basic
GROUP BY group_i4
HAVING max(value_date) >= DATE '2024-01-01'
   AND string_agg(value_text_c, ',' ORDER BY id) = 'alpha,beta'
   AND CASE sum(value_numeric) WHEN 3.75 THEN 10.00 ELSE 0.00 END > 5.00
ORDER BY group_i4;

-- Precision isolation: a CASE mixing a Float64 average with an exact sum would
-- approximate the exact branch, so the HAVING clause stays in PostgreSQL.
EXPLAIN (COSTS OFF)
SELECT group_i4, count(*) AS rows
FROM aggregate_basic
GROUP BY group_i4
HAVING CASE WHEN group_i4 = 1 THEN avg(value_i4) ELSE sum(value_i8) END > 10
ORDER BY group_i4;

-- A COALESCE or CASE over NUMERIC parameters alone compares as a parameter
-- does: against an integer average it runs in float8 in the engine.
SET plan_cache_mode = force_generic_plan;
PREPARE numeric_param_bounds(numeric, numeric, numeric) AS
SELECT group_i4, count(*) AS rows
FROM aggregate_basic
GROUP BY group_i4
HAVING avg(value_i4) > coalesce($1, $2)
   AND avg(value_i4) < CASE WHEN count(*) > 1 THEN $3 ELSE $2 END
ORDER BY group_i4;
EXPLAIN (COSTS OFF)
EXECUTE numeric_param_bounds(NULL, 4, 12);
EXECUTE numeric_param_bounds(NULL, 4, 12);
DEALLOCATE numeric_param_bounds;

-- It has no exact engine type, so as an output column PostgreSQL computes it
-- above the offloaded aggregate and keeps every digit of the parameter.
PREPARE numeric_param_output(numeric, numeric) AS
SELECT group_i4, CASE WHEN count(*) > 2 THEN $1 ELSE $2 END AS bound
FROM aggregate_basic
GROUP BY group_i4
ORDER BY group_i4;
EXPLAIN (COSTS OFF)
EXECUTE numeric_param_output(1.0000000000000000001, 2);
EXECUTE numeric_param_output(1.0000000000000000001, 2);
DEALLOCATE numeric_param_output;

-- Without ORDER BY too: the engine cannot output the parameter, so
-- PostgreSQL's projection over the offloaded aggregate computes it.
PREPARE numeric_param_total(numeric, numeric) AS
SELECT CASE WHEN count(*) > 2 THEN $1 ELSE $2 END AS bound
FROM aggregate_basic;
EXPLAIN (COSTS OFF)
EXECUTE numeric_param_total(1.0000000000000000001, 2);
EXECUTE numeric_param_total(1.0000000000000000001, 2);
DEALLOCATE numeric_param_total;

-- Compared with an exact decimal sum it would be approximate, so the HAVING
-- clause stays in PostgreSQL.
PREPARE numeric_param_exact(numeric, numeric) AS
SELECT group_i4, count(*) AS rows
FROM aggregate_basic
GROUP BY group_i4
HAVING sum(value_numeric) > coalesce($1, $2)
ORDER BY group_i4;
EXPLAIN (COSTS OFF)
EXECUTE numeric_param_exact(NULL, 1);
DEALLOCATE numeric_param_exact;
RESET plan_cache_mode;

-- ============================================================================
-- Aggregation below a join.
-- ============================================================================

-- Every aggregate reads only the fact rows, 400 in 4 item groups: the engine
-- groups them by the join key below the join, which then emits one row per
-- item, and combines the partial results per category above it.
CREATE TABLE eager_fact (
    item_id integer,
    quantity integer,
    amount numeric(7, 2)
) USING iceberg;

CREATE TABLE eager_item (
    item_id integer,
    category text COLLATE "C"
) USING iceberg;

INSERT INTO eager_fact
SELECT g % 4 + 1, g % 9, (g % 13) * 0.75
FROM generate_series(1, 400) AS g;

INSERT INTO eager_item VALUES (1, 'books'), (2, 'books'), (3, 'music'), (4, 'toys');

ANALYZE eager_fact;
ANALYZE eager_item;

EXPLAIN (COSTS OFF)
SELECT i.category, count(*) AS n, sum(f.quantity) AS quantity,
       sum(f.amount) AS amount, min(f.amount) AS low, avg(f.quantity) AS avg_qty
FROM eager_fact AS f
JOIN eager_item AS i ON i.item_id = f.item_id
GROUP BY i.category
ORDER BY 1;

SELECT i.category, count(*) AS n, sum(f.quantity) AS quantity,
       sum(f.amount) AS amount, min(f.amount) AS low, avg(f.quantity) AS avg_qty
FROM eager_fact AS f
JOIN eager_item AS i ON i.item_id = f.item_id
GROUP BY i.category
ORDER BY 1;

-- The fact side is the preserved side of a LEFT JOIN: the facts of item 4,
-- which no item row matches under the ON condition, form the NULL category
-- with their partial results, as the join emits them unmatched.
EXPLAIN (COSTS OFF)
SELECT i.category, count(*) AS n, sum(f.quantity) AS quantity
FROM eager_fact AS f
LEFT JOIN eager_item AS i ON i.item_id = f.item_id AND i.category <> 'toys'
GROUP BY i.category
ORDER BY 1;

SELECT i.category, count(*) AS n, sum(f.quantity) AS quantity
FROM eager_fact AS f
LEFT JOIN eager_item AS i ON i.item_id = f.item_id AND i.category <> 'toys'
GROUP BY i.category
ORDER BY 1;

-- A volatile key is evaluated once per joined row; aggregating the fact rows
-- below the join would evaluate it once per item group, so the aggregation
-- stays above the join.
EXPLAIN (COSTS OFF)
SELECT i.category, random() >= 0 AS sampled, count(*) AS n,
       sum(f.quantity) AS quantity
FROM eager_fact AS f
JOIN eager_item AS i ON i.item_id = f.item_id
GROUP BY 1, 2
ORDER BY 1;

-- No fact column is read above the join, so a first stage would group by
-- nothing and emit a row even when the filter removes every fact row; the
-- aggregation stays above the join, which emits no row.
SELECT i.category, count(f.quantity) AS n
FROM eager_fact AS f
CROSS JOIN eager_item AS i
WHERE f.quantity > (SELECT 100)
GROUP BY i.category
ORDER BY 1;

-- Fact rows of an item no join row matches sum beyond the 128-bit checked
-- SUM; the join removes them before PostgreSQL sums, so the aggregation stays
-- above the join and raises no overflow.
CREATE TABLE eager_wide (
    item_id integer,
    amount numeric(38, 0)
) USING iceberg;

INSERT INTO eager_wide
SELECT g % 4 + 1, g
FROM generate_series(1, 400) AS g;

INSERT INTO eager_wide
SELECT 99, 90000000000000000000000000000000000000
FROM generate_series(1, 3);

ANALYZE eager_wide;

SELECT i.category, sum(w.amount) AS amount
FROM eager_wide AS w
JOIN eager_item AS i ON i.item_id = w.item_id
GROUP BY i.category
ORDER BY 1;

DROP TABLE eager_wide;
DROP TABLE eager_item;
DROP TABLE eager_fact;

-- The first 100000 fact rows are groups of their own and the last 20000 repeat
-- the first groups, but PostgreSQL estimates at most a tenth of the rows as
-- groups of two columns, an average group of 10, so the fact side is
-- aggregated below the joins. The engine stops grouping there once 100000 rows
-- have not reduced, and passes the rest on as partial results, so the
-- aggregation above combines several partial results of one group. One
-- partition must read all rows, and work_mem must hold the first 100000
-- groups.
CREATE TABLE eager_probe (
    item_id integer,
    day_id integer,
    quantity integer,
    total bigint,
    amount numeric(7, 2),
    price double precision
) USING iceberg;

CREATE TABLE eager_probe_item (
    item_id integer,
    category text COLLATE "C"
) USING iceberg;

CREATE TABLE eager_probe_day (
    day_id integer,
    season integer
) USING iceberg;

INSERT INTO eager_probe
SELECT g % 400, g % 100000 / 400, nullif(g % 11, 0), g, (g % 13) * 0.75,
       (g % 8) * 0.25
FROM generate_series(0, 119999) AS g;

-- Items 0 and 1 have two rows each, so the join repeats their partial results.
INSERT INTO eager_probe_item
SELECT g % 400, 'category-' || g % 3 FROM generate_series(0, 401) AS g;

INSERT INTO eager_probe_day
SELECT g, g % 4 FROM generate_series(0, 299) AS g;

ANALYZE eager_probe;
ANALYZE eager_probe_item;
ANALYZE eager_probe_day;

\i include/explain_text.sql

RESET lagodb.query_batch_rows;
SET max_parallel_workers_per_gather = 0;
SET work_mem = '64MB';

-- AVG shares its partial sum and count with the other two calls, so the
-- engine computes each aggregate of the first stage once for both.
EXPLAIN (COSTS OFF)
SELECT i.category, sum(f.price) AS price, avg(f.price) AS avg_price,
       count(f.price) AS n
FROM eager_probe AS f
JOIN eager_probe_item AS i ON i.item_id = f.item_id
JOIN eager_probe_day AS d ON d.day_id = f.day_id
GROUP BY i.category
ORDER BY 1;

SELECT i.category, sum(f.price) AS price, avg(f.price) AS avg_price,
       count(f.price) AS n
FROM eager_probe AS f
JOIN eager_probe_item AS i ON i.item_id = f.item_id
JOIN eager_probe_day AS d ON d.day_id = f.day_id
GROUP BY i.category
ORDER BY 1;

-- Each kind of partial result passed on without grouping, over NULL and
-- filtered arguments.
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AggregateExec"
                   && @."Metric: skipped_aggregation_rows" > 0)')
           AS stopped_grouping
FROM pg_temp.explain_json($$
SELECT i.category, count(*) AS n, count(f.quantity) AS quantities,
       count(*) FILTER (WHERE f.quantity > 5) AS large,
       sum(f.quantity) AS quantity, sum(f.total) AS total,
       sum(f.amount) FILTER (WHERE f.quantity > 5) AS amount,
       min(f.amount) AS low, max(f.total) AS high,
       avg(f.quantity) AS avg_qty
FROM eager_probe AS f
JOIN eager_probe_item AS i ON i.item_id = f.item_id
JOIN eager_probe_day AS d ON d.day_id = f.day_id
GROUP BY i.category
ORDER BY 1
$$) AS document(plan);

SELECT i.category, count(*) AS n, count(f.quantity) AS quantities,
       count(*) FILTER (WHERE f.quantity > 5) AS large,
       sum(f.quantity) AS quantity, sum(f.total) AS total,
       sum(f.amount) FILTER (WHERE f.quantity > 5) AS amount,
       min(f.amount) AS low, max(f.total) AS high,
       avg(f.quantity) AS avg_qty
FROM eager_probe AS f
JOIN eager_probe_item AS i ON i.item_id = f.item_id
JOIN eager_probe_day AS d ON d.day_id = f.day_id
GROUP BY i.category
ORDER BY 1;

-- A work_mem too small for the groups makes the first stage emit the partial
-- results it holds and start over, instead of spilling.
SET work_mem = '256kB';

SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AggregateExec"
                   && @."Metric: early_emit_count" > 0)')
           AS emitted_early
FROM pg_temp.explain_json($$
SELECT i.category, count(*) AS n, count(f.quantity) AS quantities,
       sum(f.total) AS total, avg(f.quantity) AS avg_qty
FROM eager_probe AS f
JOIN eager_probe_item AS i ON i.item_id = f.item_id
JOIN eager_probe_day AS d ON d.day_id = f.day_id
GROUP BY i.category
ORDER BY 1
$$) AS document(plan);

SELECT i.category, count(*) AS n, count(f.quantity) AS quantities,
       sum(f.total) AS total, avg(f.quantity) AS avg_qty
FROM eager_probe AS f
JOIN eager_probe_item AS i ON i.item_id = f.item_id
JOIN eager_probe_day AS d ON d.day_id = f.day_id
GROUP BY i.category
ORDER BY 1;

RESET work_mem;
RESET max_parallel_workers_per_gather;
SET lagodb.query_batch_rows = 2;

DROP TABLE eager_probe_day;
DROP TABLE eager_probe_item;
DROP TABLE eager_probe;

-- ============================================================================
-- PARAM_EXTERN is bound when each query-offload execution begins.
-- ============================================================================

SET plan_cache_mode = force_generic_plan;
PREPARE aggregate_param(integer) AS
SELECT count(*)
FROM aggregate_basic
WHERE id >= $1;

EXPLAIN (VERBOSE, COSTS OFF)
EXECUTE aggregate_param(2);
EXECUTE aggregate_param(2);
EXECUTE aggregate_param(100);
DEALLOCATE aggregate_param;
RESET plan_cache_mode;

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET lagodb.query_batch_rows;
RESET lagodb.query_offload_mode;
RESET lagodb.customscan_mode;
RESET search_path;
DROP SCHEMA query_offload_aggregates CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
