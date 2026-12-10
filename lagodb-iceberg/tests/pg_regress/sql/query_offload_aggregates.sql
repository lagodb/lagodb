-- query_offload_aggregates.sql
-- Basic single-relation grouping, aggregate, FILTER, and HAVING coverage.
-- PostgreSQL 15 has no presorted aggregates, so its plans have no Sort below
-- an ordered or DISTINCT aggregate; _1.out is the PostgreSQL 15 output.

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;

-- A small batch limit exercises multiple Arrow batches.
-- Keep CustomScan off while comparing query offload with PostgreSQL.
SET lagodb.query_batch_rows = 2;

CREATE TABLE query_offload_aggregate_basic (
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

INSERT INTO query_offload_aggregate_basic VALUES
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
FROM query_offload_aggregate_basic
WHERE id = 1;

-- Query offload only.
SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM query_offload_aggregate_basic
WHERE id = 1;

-- Auto mode prices the offload path against PostgreSQL's plan. Extreme engine
-- costs make each side win whatever the calibrated defaults are.
SET lagodb.query_offload_mode = 'auto';
SET lagodb.query_offload_setup_cost = 1e10;
EXPLAIN (COSTS OFF)
SELECT group_i4, count(*)
FROM query_offload_aggregate_basic
GROUP BY group_i4;

SET lagodb.query_offload_setup_cost = 0;
SET lagodb.query_offload_cpu_cost_multiplier = 0;
EXPLAIN (COSTS OFF)
SELECT group_i4, count(*)
FROM query_offload_aggregate_basic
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
FROM query_offload_aggregate_basic
GROUP BY group_i4;

SET lagodb_iceberg.scan_cpu_cost_multiplier = 1000;
EXPLAIN (COSTS OFF)
SELECT group_i4, count(*)
FROM query_offload_aggregate_basic
GROUP BY group_i4;
RESET lagodb_iceberg.scan_cpu_cost_multiplier;
RESET lagodb.query_offload_setup_cost;
RESET lagodb.query_offload_cpu_cost_multiplier;
SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_mode = 'force';

-- ============================================================================
-- Metadata COUNT: exact snapshot counts and reader fallback for deletes.
-- ============================================================================

CREATE TABLE query_offload_metadata_count (id integer) USING iceberg;
-- An empty snapshot still produces one COUNT row.
SELECT count(*) FROM query_offload_metadata_count;
-- Count all rows across two files, including NULL, using a reusable plan.
INSERT INTO query_offload_metadata_count VALUES (1), (NULL);
INSERT INTO query_offload_metadata_count VALUES (3);
PREPARE metadata_count AS SELECT count(*) FROM query_offload_metadata_count;
EXECUTE metadata_count;
-- COUNT(column) must retain NULL exclusion.
SELECT count(id) FROM query_offload_metadata_count;
-- Each execution sees current transaction data, not a cached COUNT value.
BEGIN;
INSERT INTO query_offload_metadata_count VALUES (4);
EXECUTE metadata_count;
ROLLBACK;
EXECUTE metadata_count;
DEALLOCATE metadata_count;
-- A positional delete requires reader fallback instead of raw file counts.
DELETE FROM query_offload_metadata_count WHERE id = 1;
SELECT count(*) FROM query_offload_metadata_count;
DROP TABLE query_offload_metadata_count;

-- ============================================================================
-- Unfiltered and filtered grouped aggregates, pure GROUP BY, COUNT, and
-- integer MIN/MAX. The filtered EXPLAIN must show both the exact `Filter`
-- evaluated by DataFusion and the provider-accepted `Pushed Filter` used
-- for Iceberg storage pruning.
-- ============================================================================

-- Query offload plan and result.
EXPLAIN (COSTS OFF)
SELECT group_i4,
       group_i8,
       count(*) AS rows,
       count(value_i4) AS nonnull_i4,
       min(value_i4) AS min_i4,
       max(value_i4) AS max_i4,
       min(value_i8) AS min_i8,
       max(value_i8) AS max_i8
FROM query_offload_aggregate_basic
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
FROM query_offload_aggregate_basic
GROUP BY group_i4, group_i8
ORDER BY group_i4, group_i8;

-- PostgreSQL native result.
SET lagodb.query_offload_mode = 'off';
SELECT group_i4,
       group_i8,
       count(*) AS rows,
       count(value_i4) AS nonnull_i4,
       min(value_i4) AS min_i4,
       max(value_i4) AS max_i4,
       min(value_i8) AS min_i8,
       max(value_i8) AS max_i8
FROM query_offload_aggregate_basic
GROUP BY group_i4, group_i8
ORDER BY group_i4, group_i8;

-- Query offload filtered plan and result.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT group_i4,
       count(*) AS rows,
       min(value_i4) AS min_i4,
       max(value_i4) AS max_i4
FROM query_offload_aggregate_basic
WHERE id >= 2
GROUP BY group_i4
ORDER BY group_i4;

SELECT group_i4,
       count(*) AS rows,
       min(value_i4) AS min_i4,
       max(value_i4) AS max_i4
FROM query_offload_aggregate_basic
WHERE id >= 2
GROUP BY group_i4
ORDER BY group_i4;

-- PostgreSQL native filtered result.
SET lagodb.query_offload_mode = 'off';
SELECT group_i4,
       count(*) AS rows,
       min(value_i4) AS min_i4,
       max(value_i4) AS max_i4
FROM query_offload_aggregate_basic
WHERE id >= 2
GROUP BY group_i4
ORDER BY group_i4;

-- Query offload plan and result.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT group_i4, group_i8
FROM query_offload_aggregate_basic
GROUP BY group_i4, group_i8
ORDER BY group_i4, group_i8;

SELECT group_i4, group_i8
FROM query_offload_aggregate_basic
GROUP BY group_i4, group_i8
ORDER BY group_i4, group_i8;

-- PostgreSQL native result.
SET lagodb.query_offload_mode = 'off';
SELECT group_i4, group_i8
FROM query_offload_aggregate_basic
GROUP BY group_i4, group_i8
ORDER BY group_i4, group_i8;

-- PostgreSQL 16 and later drop a GROUP BY key equal to a constant from the
-- keys they group by, but still aggregate by group: no input row yields no
-- group, not one row counting zero.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows
FROM query_offload_aggregate_basic
WHERE group_i4 = 42
GROUP BY group_i4;

SELECT count(*) AS rows
FROM query_offload_aggregate_basic
WHERE group_i4 = 42
GROUP BY group_i4;

-- PostgreSQL native result.
SET lagodb.query_offload_mode = 'off';
SELECT count(*) AS rows
FROM query_offload_aggregate_basic
WHERE group_i4 = 42
GROUP BY group_i4;

-- Boolean and date keys share query DISTINCT's native grouping domain.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT value_bool, value_date, count(*) AS rows
FROM query_offload_aggregate_basic
GROUP BY value_bool, value_date
ORDER BY value_bool, value_date;

SELECT value_bool, value_date, count(*) AS rows
FROM query_offload_aggregate_basic
GROUP BY value_bool, value_date
ORDER BY value_bool, value_date;

-- A time key groups on the engine's time values, as DISTINCT does; the two
-- NULL times form one group.
EXPLAIN (COSTS OFF)
SELECT value_time, count(*) AS rows
FROM query_offload_aggregate_basic
GROUP BY value_time
ORDER BY value_time;

SELECT value_time, count(*) AS rows
FROM query_offload_aggregate_basic
GROUP BY value_time
ORDER BY value_time;

-- extract(year from date) groups on the engine's integer year; the output
-- converts it to NUMERIC.
EXPLAIN (COSTS OFF)
SELECT extract(year from value_date) AS year, sum(value_numeric) AS total
FROM query_offload_aggregate_basic
GROUP BY extract(year from value_date)
ORDER BY year;

SELECT extract(year from value_date) AS year, sum(value_numeric) AS total
FROM query_offload_aggregate_basic
GROUP BY extract(year from value_date)
ORDER BY year;

-- The year compares as an integer with NUMERIC constants bound as exact
-- int4, in WHERE IN lists and HAVING: the NULL years fail the list, and
-- HAVING removes 2023.
EXPLAIN (COSTS OFF)
SELECT extract(year from value_date) AS year, count(*) AS rows
FROM query_offload_aggregate_basic
WHERE extract(year from value_date) IN (2023, 2024)
GROUP BY extract(year from value_date)
HAVING extract(year from value_date) > 2023
ORDER BY year;

SELECT extract(year from value_date) AS year, count(*) AS rows
FROM query_offload_aggregate_basic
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
FROM query_offload_aggregate_basic;

SELECT count(*) FILTER (WHERE extract(year from value_date) = group_i4 + 2022)
           AS int4_years,
       count(*) FILTER (WHERE extract(year from value_date) = group_i8 + 2014)
           AS int8_years,
       count(*) FILTER (WHERE extract(year from value_date) > value_numeric * 1000)
           AS decimal_years,
       count(*) FILTER (WHERE extract(year from value_date) IN (2024, 2025))
           AS listed_years
FROM query_offload_aggregate_basic;

-- A generic plan keeps integer parameters, which compare the same way.
SET plan_cache_mode = force_generic_plan;
PREPARE query_offload_year_rows(integer, bigint) AS
SELECT count(*) FILTER (WHERE extract(year from value_date) = $1) AS single,
       count(*) FILTER (WHERE extract(year from value_date) IN ($1, $2)) AS listed
FROM query_offload_aggregate_basic;
EXPLAIN (COSTS OFF) EXECUTE query_offload_year_rows(2023, 2024);
EXECUTE query_offload_year_rows(2023, 2024);
DEALLOCATE query_offload_year_rows;
RESET plan_cache_mode;

-- An integer AVG is Float64 in the engine: HAVING compares it with a fixed
-- decimal and computes + - * over it in float8.
EXPLAIN (COSTS OFF)
SELECT group_i4, avg(value_i4) AS average
FROM query_offload_aggregate_basic
GROUP BY group_i4
HAVING avg(value_i4) > max(value_numeric)
   AND avg(value_i4) - avg(value_numeric) > 10
   AND avg(value_i4) * 2 > 10
ORDER BY group_i4;

SELECT group_i4, avg(value_i4) AS average
FROM query_offload_aggregate_basic
GROUP BY group_i4
HAVING avg(value_i4) > max(value_numeric)
   AND avg(value_i4) - avg(value_numeric) > 10
   AND avg(value_i4) * 2 > 10
ORDER BY group_i4;

-- A COALESCE mixing the integer year with a NUMERIC constant has no engine
-- representation, so HAVING does not compare it in float8, where the
-- constant would round to 2024: no group matches.
EXPLAIN (COSTS OFF)
SELECT extract(year from value_date) AS year, count(*) AS rows
FROM query_offload_aggregate_basic
GROUP BY extract(year from value_date)
HAVING coalesce(extract(year from value_date), 0) = 2024.0000000000000001;

SELECT extract(year from value_date) AS year, count(*) AS rows
FROM query_offload_aggregate_basic
GROUP BY extract(year from value_date)
HAVING coalesce(extract(year from value_date), 0) = 2024.0000000000000001;

-- ============================================================================
-- Integer aggregates, aggregate FILTER, and HAVING.
-- Cast AVG results to a fixed scale so the accepted native-Float64 transition
-- contract is compared over values with a stable PostgreSQL representation.
-- ============================================================================

-- Query offload plan and result.
SET lagodb.query_offload_mode = 'force';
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
FROM query_offload_aggregate_basic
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
FROM query_offload_aggregate_basic
GROUP BY group_i4
HAVING count(*) >= 2
ORDER BY group_i4;

-- PostgreSQL native result.
SET lagodb.query_offload_mode = 'off';
SELECT group_i4,
       count(*) FILTER (WHERE id >= 2) AS filtered_rows,
       sum(value_i4) FILTER (WHERE id >= 2) AS filtered_sum_i4,
       sum(value_i2) AS sum_i2,
       sum(value_i4) AS sum_i4,
       sum(value_i8) AS sum_i8,
       avg(value_i2)::numeric(20, 4) AS avg_i2,
       avg(value_i4)::numeric(20, 4) AS avg_i4,
       avg(value_i8)::numeric(20, 4) AS avg_i8
FROM query_offload_aggregate_basic
GROUP BY group_i4
HAVING count(*) >= 2
ORDER BY group_i4;

-- HAVING over integer SUM and integer AVG exercises the Int64 and Float64
-- physical result domains used by the query engine.
-- Query offload plan and result.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT group_i4,
       sum(value_i4) AS sum_i4,
       avg(value_i4)::numeric(20, 4) AS avg_i4
FROM query_offload_aggregate_basic
GROUP BY group_i4
HAVING sum(value_i4) >= 0 AND avg(value_i4) >= 10
ORDER BY group_i4;

SELECT group_i4,
       sum(value_i4) AS sum_i4,
       avg(value_i4)::numeric(20, 4) AS avg_i4
FROM query_offload_aggregate_basic
GROUP BY group_i4
HAVING sum(value_i4) >= 0 AND avg(value_i4) >= 10
ORDER BY group_i4;

-- PostgreSQL native result.
SET lagodb.query_offload_mode = 'off';
SELECT group_i4,
       sum(value_i4) AS sum_i4,
       avg(value_i4)::numeric(20, 4) AS avg_i4
FROM query_offload_aggregate_basic
GROUP BY group_i4
HAVING sum(value_i4) >= 0 AND avg(value_i4) >= 10
ORDER BY group_i4;

-- An integer AVG inside COALESCE keeps that Float64 comparison, while SUM
-- arithmetic compares exactly in its fixed decimal type.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT group_i4, sum(value_numeric) AS sum_numeric
FROM query_offload_aggregate_basic
GROUP BY group_i4
HAVING coalesce(avg(value_i4), 0) >= 10 AND sum(value_numeric) * 2 > 1.00
ORDER BY group_i4;
SELECT group_i4, sum(value_numeric) AS sum_numeric
FROM query_offload_aggregate_basic
GROUP BY group_i4
HAVING coalesce(avg(value_i4), 0) >= 10 AND sum(value_numeric) * 2 > 1.00
ORDER BY group_i4;

-- ============================================================================
-- Bounded NUMERIC aggregates.
-- ============================================================================

-- Query offload plan and result.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT min(value_numeric) AS min_numeric,
       max(value_numeric) AS max_numeric,
       sum(value_numeric)::numeric(20, 2) AS sum_numeric,
       avg(value_numeric)::numeric(20, 4) AS avg_numeric
FROM query_offload_aggregate_basic;

SELECT min(value_numeric) AS min_numeric,
       max(value_numeric) AS max_numeric,
       sum(value_numeric)::numeric(20, 2) AS sum_numeric,
       avg(value_numeric)::numeric(20, 4) AS avg_numeric
FROM query_offload_aggregate_basic;

-- PostgreSQL native result.
SET lagodb.query_offload_mode = 'off';
SELECT min(value_numeric) AS min_numeric,
       max(value_numeric) AS max_numeric,
       sum(value_numeric)::numeric(20, 2) AS sum_numeric,
       avg(value_numeric)::numeric(20, 4) AS avg_numeric
FROM query_offload_aggregate_basic;

-- ============================================================================
-- Float, temporal, boolean, ARRAY_AGG, and STRING_AGG families.
-- Only finite exactly representable float inputs are used by this basic
-- parity test; NaN and signed-zero differences are documented in
-- docs/query-offload-semantics.md.
-- ============================================================================

-- Query offload plan and result.
SET lagodb.query_offload_mode = 'force';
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
FROM query_offload_aggregate_basic;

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
FROM query_offload_aggregate_basic;

-- PostgreSQL native result.
SET lagodb.query_offload_mode = 'off';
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
FROM query_offload_aggregate_basic;

-- ============================================================================
-- Aggregate-local ORDER BY classification.
-- ============================================================================

-- ORDER BY does not affect these transition functions. Query offload may
-- discard it after validating direct-column keys and built-in comparators.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(value_i4 ORDER BY value_time DESC) AS count_i4,
       min(value_i4 ORDER BY id DESC) AS min_i4,
       max(value_i4 ORDER BY id) AS max_i4,
       bool_and(value_bool ORDER BY value_bool DESC) AS all_true,
       string_agg(value_text_c, ',' ORDER BY value_time) AS ordered_time,
       string_agg(value_text_c, ',' ORDER BY value_text_c USING ~<~)
           AS ordered_pattern
FROM query_offload_aggregate_basic;

SELECT count(value_i4 ORDER BY value_time DESC) AS count_i4,
       min(value_i4 ORDER BY id DESC) AS min_i4,
       max(value_i4 ORDER BY id) AS max_i4,
       bool_and(value_bool ORDER BY value_bool DESC) AS all_true,
       string_agg(value_text_c, ',' ORDER BY value_time) AS ordered_time,
       string_agg(value_text_c, ',' ORDER BY value_text_c USING ~<~)
           AS ordered_pattern
FROM query_offload_aggregate_basic;

SET lagodb.query_offload_mode = 'off';
SELECT count(value_i4 ORDER BY value_time DESC) AS count_i4,
       min(value_i4 ORDER BY id DESC) AS min_i4,
       max(value_i4 ORDER BY id) AS max_i4,
       bool_and(value_bool ORDER BY value_bool DESC) AS all_true,
       string_agg(value_text_c, ',' ORDER BY value_time) AS ordered_time,
       string_agg(value_text_c, ',' ORDER BY value_text_c USING ~<~)
           AS ordered_pattern
FROM query_offload_aggregate_basic;

-- ARRAY_AGG honors ORDER BY, so a boolean key exercises the executed-order
-- BOOLOID admission rather than only the order-insensitive classification.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT array_agg(value_bool ORDER BY value_bool)
FROM query_offload_aggregate_basic;

-- Floating transitions remain order-sensitive. SUM covers arithmetic state;
-- MIN and MAX separately protect their signed-zero and NaN transition rules.
EXPLAIN (COSTS OFF)
SELECT sum(value_f8 ORDER BY id)
FROM query_offload_aggregate_basic;

EXPLAIN (COSTS OFF)
SELECT min(value_f8 ORDER BY id)
FROM query_offload_aggregate_basic;

EXPLAIN (COSTS OFF)
SELECT max(value_f8 ORDER BY id)
FROM query_offload_aggregate_basic;

-- Ignored ORDER BY expressions must be direct columns.
EXPLAIN (COSTS OFF)
SELECT count(value_i4 ORDER BY id + 0)
FROM query_offload_aggregate_basic;

-- A user-defined btree ordering operator is not an admissible built-in even
-- when it delegates to the same comparison function.
CREATE OPERATOR #<# (
    LEFTARG = integer,
    RIGHTARG = integer,
    PROCEDURE = int4lt
);
CREATE OPERATOR FAMILY query_offload_int4_ops USING btree;
ALTER OPERATOR FAMILY query_offload_int4_ops USING btree ADD
    OPERATOR 1 #<# (integer, integer),
    OPERATOR 3 = (integer, integer);

EXPLAIN (COSTS OFF)
SELECT count(value_i4 ORDER BY id USING #<#)
FROM query_offload_aggregate_basic;

DROP OPERATOR FAMILY query_offload_int4_ops USING btree;
DROP OPERATOR #<# (integer, integer);

-- ============================================================================
-- Variance/stddev output and empty-input aggregate semantics.
-- ============================================================================

-- Query offload plan and result.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT round(var_pop(value_i4), 6) AS var_pop_i4,
       round(var_samp(value_i4), 6) AS var_samp_i4,
       round(stddev_pop(value_i4), 6) AS stddev_pop_i4,
       round(stddev_samp(value_i4), 6) AS stddev_samp_i4
FROM query_offload_aggregate_basic
WHERE id <= 2;

SELECT round(var_pop(value_i4), 6) AS var_pop_i4,
       round(var_samp(value_i4), 6) AS var_samp_i4,
       round(stddev_pop(value_i4), 6) AS stddev_pop_i4,
       round(stddev_samp(value_i4), 6) AS stddev_samp_i4
FROM query_offload_aggregate_basic
WHERE id <= 2;

-- PostgreSQL native result.
SET lagodb.query_offload_mode = 'off';
SELECT round(var_pop(value_i4), 6) AS var_pop_i4,
       round(var_samp(value_i4), 6) AS var_samp_i4,
       round(stddev_pop(value_i4), 6) AS stddev_pop_i4,
       round(stddev_samp(value_i4), 6) AS stddev_samp_i4
FROM query_offload_aggregate_basic
WHERE id <= 2;

-- Query offload plan and result.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows,
       count(value_i4) AS nonnull_i4,
       min(value_i4) AS min_i4,
       max(value_i4) AS max_i4,
       sum(value_i4) AS sum_i4,
       avg(value_i4)::numeric(20, 4) AS avg_i4
FROM query_offload_aggregate_basic
WHERE id > 100;

SELECT count(*) AS rows,
       count(value_i4) AS nonnull_i4,
       min(value_i4) AS min_i4,
       max(value_i4) AS max_i4,
       sum(value_i4) AS sum_i4,
       avg(value_i4)::numeric(20, 4) AS avg_i4
FROM query_offload_aggregate_basic
WHERE id > 100;

-- PostgreSQL native result.
SET lagodb.query_offload_mode = 'off';
SELECT count(*) AS rows,
       count(value_i4) AS nonnull_i4,
       min(value_i4) AS min_i4,
       max(value_i4) AS max_i4,
       sum(value_i4) AS sum_i4,
       avg(value_i4)::numeric(20, 4) AS avg_i4
FROM query_offload_aggregate_basic
WHERE id > 100;

-- ============================================================================
-- Exact-expression fallback smoke coverage.
-- Detailed expression-shape, lazy-evaluation, codec, and overflow coverage is
-- kept in query_offload_expressions.sql rather than this basic aggregate suite.
-- ============================================================================

-- The exact filter contains both conjuncts, while Iceberg receives only the
-- independently safe integer conjunct. VERBOSE also locks the shared
-- `Filter` / `Pushed Filter` EXPLAIN vocabulary.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (VERBOSE, COSTS OFF)
SELECT group_i4, count(*) AS rows
FROM query_offload_aggregate_basic
WHERE id >= 2 AND quote_ident(value_text) = 'alpha'
GROUP BY group_i4
ORDER BY group_i4;

SELECT group_i4, count(*) AS rows
FROM query_offload_aggregate_basic
WHERE id >= 2 AND quote_ident(value_text) = 'alpha'
GROUP BY group_i4
ORDER BY group_i4;

SET lagodb.query_offload_mode = 'off';
SELECT group_i4, count(*) AS rows
FROM query_offload_aggregate_basic
WHERE id >= 2 AND quote_ident(value_text) = 'alpha'
GROUP BY group_i4
ORDER BY group_i4;

-- Aggregate FILTER and HAVING use the same exact-expression planner. Unary
-- minus keeps a PostgreSQL fallback over the aggregate output beneath native
-- mod(); mod(-x, 7) <= 0 selects the same groups as mod(x, 7) >= 0.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT group_i4,
       count(*) FILTER (WHERE quote_ident(value_text) = 'alpha') AS alpha_rows
FROM query_offload_aggregate_basic
GROUP BY group_i4
HAVING mod(-sum(value_i4), 7) <= 0
ORDER BY group_i4;

SELECT group_i4,
       count(*) FILTER (WHERE quote_ident(value_text) = 'alpha') AS alpha_rows
FROM query_offload_aggregate_basic
GROUP BY group_i4
HAVING mod(-sum(value_i4), 7) <= 0
ORDER BY group_i4;

SET lagodb.query_offload_mode = 'off';
SELECT group_i4,
       count(*) FILTER (WHERE quote_ident(value_text) = 'alpha') AS alpha_rows
FROM query_offload_aggregate_basic
GROUP BY group_i4
HAVING mod(-sum(value_i4), 7) <= 0
ORDER BY group_i4;

-- PostgreSQL evaluates FILTER before aggregate arguments. This expression
-- argument must therefore keep the complete query on the native path.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT sum(abs(value_i4)) FILTER (WHERE id >= 2)
FROM query_offload_aggregate_basic;

SELECT sum(abs(value_i4)) FILTER (WHERE id >= 2)
FROM query_offload_aggregate_basic;

SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT sum(abs(value_i4)) FILTER (WHERE id >= 2)
FROM query_offload_aggregate_basic;

SELECT sum(abs(value_i4)) FILTER (WHERE id >= 2)
FROM query_offload_aggregate_basic;


-- SUM(real) must round to Float32 before HAVING, not only at final output.
-- 2^24 + 1 is exact in Float64 but rounds to 2^24 in Float32.
SET lagodb.query_offload_mode = 'force';
CREATE TABLE query_offload_real_sum (group_id integer, value real) USING iceberg;
INSERT INTO query_offload_real_sum VALUES (1, 16777216), (1, 1), (2, NULL);
SELECT sum(value) = 16777216::real AS rounded
FROM query_offload_real_sum
GROUP BY group_id
HAVING sum(value) = 16777216::real;

SELECT sum(value) IS NULL AS empty_sum
FROM query_offload_real_sum WHERE value < 0;

TRUNCATE query_offload_real_sum;
INSERT INTO query_offload_real_sum VALUES (1, 3e38::real), (1, 3e38::real);
\set VERBOSITY sqlstate
SELECT sum(value) FROM query_offload_real_sum;
\set VERBOSITY default
DROP TABLE query_offload_real_sum;

-- Float GROUP BY and HAVING comparison run in the engine; ORDER BY on a float
-- stays in PostgreSQL. The data holds a single NaN bit pattern, so the NaN
-- payload difference documented in docs/query-offload-semantics.md cannot
-- appear. It holds both 0 and -0, which form one group whose displayed sign
-- may differ from PostgreSQL; HAVING max(f8) > 0 filters that group out.
CREATE TABLE query_offload_float_keys (id integer, f4 real, f8 double precision)
USING iceberg;
INSERT INTO query_offload_float_keys VALUES
    (1, 0, 0), (2, '-0', '-0'), (3, 'NaN', 'NaN'), (4, 1.5, 1.5),
    (5, 1.5, 1.5), (6, -1.5, -1.5), (7, 'Infinity', 'Infinity'), (8, NULL, NULL);
EXPLAIN (COSTS OFF)
SELECT f4, count(*) AS rows
FROM query_offload_float_keys
GROUP BY f4
HAVING max(f8) > 0
ORDER BY f4 DESC;

SELECT f4, count(*) AS rows
FROM query_offload_float_keys
GROUP BY f4
HAVING max(f8) > 0
ORDER BY f4 DESC;

DROP TABLE query_offload_float_keys;

-- SUM(int8) accumulates in 128-bit integers: two int8 maxima exceed int8, and
-- HAVING compares the exact sum with an integral constant.
CREATE TABLE query_offload_int8_sum (group_id integer, value bigint) USING iceberg;
INSERT INTO query_offload_int8_sum VALUES
    (1, 9223372036854775807), (1, 9223372036854775807),
    (2, -9223372036854775808), (2, -1), (3, NULL);
EXPLAIN (COSTS OFF)
SELECT group_id, sum(value) AS total
FROM query_offload_int8_sum
GROUP BY group_id
HAVING sum(value) > 9223372036854775807
ORDER BY group_id;

SELECT group_id, sum(value) AS total
FROM query_offload_int8_sum
GROUP BY group_id
HAVING sum(value) > 9223372036854775807
ORDER BY group_id;

DROP TABLE query_offload_int8_sum;

-- sum(numeric) over more than 18 digits accumulates in 128-bit integers and
-- raises when the sum leaves them, where PostgreSQL returns 39 digits. The
-- native avg keeps 4 more fractional digits in DataFusion's result type,
-- Decimal256 from 35 input digits on, so a 38-digit average is exact.
CREATE TABLE query_offload_wide_sum (value numeric(38, 0)) USING iceberg;
INSERT INTO query_offload_wide_sum VALUES
    (99999999999999999999999999999999999999),
    (99999999999999999999999999999999999999);
SELECT sum(value) AS total FROM query_offload_wide_sum;
SELECT avg(value) AS average FROM query_offload_wide_sum;
DROP TABLE query_offload_wide_sum;

-- A Decimal256 average keeps its type where it is used: HAVING binds the
-- constant in it, a correlated subquery's average compares with the
-- numeric(36, 2) column in their common type, and the averages of a grouped
-- subquery are counted, summed and maximized, and grouped by.
CREATE TABLE query_offload_wide_avg (group_id integer, value numeric(36, 2))
USING iceberg;
INSERT INTO query_offload_wide_avg VALUES
    (1, 1.00), (1, 2.00), (1, 2.00),
    (2, -9999999999999999999999999999999999.99), (2, -0.01),
    (3, NULL), (4, 0.05), (5, 0.05);
EXPLAIN (COSTS OFF)
SELECT group_id, avg(value) AS average
FROM query_offload_wide_avg
GROUP BY group_id
HAVING avg(value) < 1.67
ORDER BY group_id;

SELECT group_id, avg(value) AS average
FROM query_offload_wide_avg
GROUP BY group_id
HAVING avg(value) < 1.67
ORDER BY group_id;

EXPLAIN (COSTS OFF)
SELECT o.group_id, o.value
FROM query_offload_wide_avg AS o
WHERE o.value > (
    SELECT avg(i.value)
    FROM query_offload_wide_avg AS i
    WHERE i.group_id = o.group_id
)
ORDER BY o.group_id, o.value;

SELECT o.group_id, o.value
FROM query_offload_wide_avg AS o
WHERE o.value > (
    SELECT avg(i.value)
    FROM query_offload_wide_avg AS i
    WHERE i.group_id = o.group_id
)
ORDER BY o.group_id, o.value;

EXPLAIN (COSTS OFF)
SELECT count(*) AS groups, count(DISTINCT average) AS averages,
       sum(average) AS total, max(average) AS highest
FROM (
    SELECT group_id, avg(value) AS average
    FROM query_offload_wide_avg
    GROUP BY group_id
) AS g;

SELECT count(*) AS groups, count(DISTINCT average) AS averages,
       sum(average) AS total, max(average) AS highest
FROM (
    SELECT group_id, avg(value) AS average
    FROM query_offload_wide_avg
    GROUP BY group_id
) AS g;

SELECT average, count(*) AS groups
FROM (
    SELECT group_id, avg(value) AS average
    FROM query_offload_wide_avg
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
    FROM query_offload_wide_avg
    GROUP BY group_id
) AS g;

SELECT sum(average * 2) AS doubled, avg(average * 2) AS doubled_average
FROM (
    SELECT group_id, avg(value) AS average
    FROM query_offload_wide_avg
    GROUP BY group_id
) AS g;

EXPLAIN (COSTS OFF)
SELECT group_id, sum(average * 2) AS doubled,
       avg(average * 2) AS doubled_average
FROM (
    SELECT group_id, avg(value) AS average
    FROM query_offload_wide_avg
    GROUP BY group_id
) AS g
GROUP BY group_id
ORDER BY group_id;

SELECT group_id, sum(average * 2) AS doubled,
       avg(average * 2) AS doubled_average
FROM (
    SELECT group_id, avg(value) AS average
    FROM query_offload_wide_avg
    GROUP BY group_id
) AS g
GROUP BY group_id
ORDER BY group_id;

-- A constant whose typmod needs Decimal256 is bound exactly in the column's
-- type instead, so the comparison stays a filter of the scan.

EXPLAIN (COSTS OFF)
SELECT count(*) AS matches
FROM query_offload_wide_avg
WHERE value = 0.05::numeric(50, 2);

SELECT count(*) AS matches
FROM query_offload_wide_avg
WHERE value = 0.05::numeric(50, 2);

-- The square of a 33-digit average fits 256-bit integers; the sum of two
-- leaves them and raises instead of wrapping. The average of one keeps 4
-- more fractional digits, which leave them too, where PostgreSQL returns the
-- square.
INSERT INTO query_offload_wide_avg VALUES
    (6, 240000000000000000000000000000000.00),
    (7, 240000000000000000000000000000000.00);

SELECT sum(average * average) AS squared
FROM (
    SELECT group_id, avg(value) AS average
    FROM query_offload_wide_avg
    WHERE group_id = 6
    GROUP BY group_id
) AS g;

SELECT sum(average * average) AS squared
FROM (
    SELECT group_id, avg(value) AS average
    FROM query_offload_wide_avg
    WHERE group_id >= 6
    GROUP BY group_id
) AS g;

SELECT avg(average * average) AS squared_average
FROM (
    SELECT group_id, avg(value) AS average
    FROM query_offload_wide_avg
    WHERE group_id = 6
    GROUP BY group_id
) AS g;

DROP TABLE query_offload_wide_avg;

-- avg(numeric) keeps the input scale plus 4 digits and truncates: group 1
-- averages to 1.666666, where PostgreSQL returns 1.6666666666666667, so the
-- offloaded HAVING drops it.
CREATE TABLE query_offload_numeric_avg (group_id integer, value numeric(15, 2)) USING iceberg;
INSERT INTO query_offload_numeric_avg VALUES
    (1, 1.00), (1, 2.00), (1, 2.00), (2, 3.00), (2, NULL), (3, NULL);
EXPLAIN (COSTS OFF)
SELECT group_id, avg(value) AS average
FROM query_offload_numeric_avg
GROUP BY group_id
HAVING avg(value) > 1.666666
ORDER BY group_id;

SELECT group_id, avg(value) AS average
FROM query_offload_numeric_avg
GROUP BY group_id
HAVING avg(value) > 1.666666
ORDER BY group_id;

DROP TABLE query_offload_numeric_avg;

-- ============================================================================
-- PARAM_EXTERN is bound when each query-offload execution begins.
-- Separate prepared statements prevent a cached generic plan from crossing
-- the offload/native comparison boundary.
-- ============================================================================
SET plan_cache_mode = force_generic_plan;

SET lagodb.query_offload_mode = 'force';
PREPARE query_offload_aggregate_param(integer) AS
SELECT count(*)
FROM query_offload_aggregate_basic
WHERE id >= $1;

EXPLAIN (VERBOSE, COSTS OFF)
EXECUTE query_offload_aggregate_param(2);
EXECUTE query_offload_aggregate_param(2);
EXECUTE query_offload_aggregate_param(100);
DEALLOCATE query_offload_aggregate_param;

SET lagodb.query_offload_mode = 'off';
PREPARE query_native_aggregate_param(integer) AS
SELECT count(*)
FROM query_offload_aggregate_basic
WHERE id >= $1;

EXECUTE query_native_aggregate_param(2);
EXECUTE query_native_aggregate_param(100);
DEALLOCATE query_native_aggregate_param;

RESET plan_cache_mode;

-- ============================================================================
-- Cleanup
-- ============================================================================

DROP TABLE query_offload_aggregate_basic;

RESET lagodb.query_batch_rows;
RESET lagodb.query_offload_mode;
RESET lagodb.customscan_mode;
