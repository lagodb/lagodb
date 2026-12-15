--
-- QUERY_OFFLOAD_FOREIGN_TABLES
--
-- Foreign Iceberg scan binding, transaction visibility, worker reconstruction,
-- nested JSONB/array and nanosecond output contracts, and multi-spec foreign
-- partition pruning under query offload.
-- PostgreSQL 15 has no presorted aggregates, so its plans have no Sort below
-- an ordered or DISTINCT aggregate; _1.out is the PostgreSQL 15 output.
--
-- Scope vs. sibling regression suites:
--   * query_offload_foreign_tables.sql covers foreign Iceberg tables through
--     the FDW provider path under query offload.
--   * Operator matrices for managed Iceberg tables live in
--     query_offload_{aggregates,distinct,expressions,joins,grouping_sets,
--     windows,setops,ctes}.sql.
--   * Native FDW read/pruning/write/schema tests live in iceberg_fdw_*.sql.
--

\setenv PGDATABASE :DBNAME
\set iceberg_fixture query-offload-writes
\i include/iceberg_fixture.sql
SELECT rest_uri AS regress_rest_uri
FROM lagodb_regress.object_storage_fixture
\gset

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA query_offload_foreign;
SET search_path = query_offload_foreign, public;
\i include/explain_text.sql

CREATE SERVER query_offload_foreign_rest
TYPE 'rest'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (uri :'regress_rest_uri');
CREATE USER MAPPING FOR CURRENT_USER SERVER query_offload_foreign_rest;

CREATE FOREIGN TABLE left_source (
    id integer,
    group_key integer,
    measure integer,
    payload text COLLATE "C"
)
SERVER query_offload_foreign_rest
OPTIONS (
    table 'query_offload_reads.left_source'
);

CREATE FOREIGN TABLE writable_source (
    id integer,
    group_key integer,
    measure integer,
    payload text
)
SERVER query_offload_foreign_rest
OPTIONS (
    table 'query_offload_writes.left_source'
);

CREATE FOREIGN TABLE parallel_source (
    id integer,
    group_key integer,
    measure integer,
    file_group integer
)
SERVER query_offload_foreign_rest
OPTIONS (
    table 'query_offload_writes.parallel_source'
);

SET lagodb.query_batch_rows = 2;
SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_mode = 'force';
SET max_parallel_workers_per_gather = 0;

-- ============================================================================
-- Schema binding, count/filter/DISTINCT/join, and generic parameters.
-- ============================================================================

-- Decimal conversion must fall back before offloaded filtering or aggregation.
CREATE FOREIGN TABLE decimals (id integer, amount numeric(5,2))
SERVER query_offload_foreign_rest OPTIONS (table 'fdw_schema.decimals', schema_id '0');
SELECT sum(amount) FROM decimals WHERE id < 3 AND amount > 10;
\set VERBOSITY default
SELECT sum(amount) FROM decimals WHERE id = 3;
\set VERBOSITY terse
DROP FOREIGN TABLE decimals;

-- Different selected schemas of the same remote table share its read view.
-- The historical definition includes an unused removed column; scans use current.
CREATE FOREIGN TABLE historical (body text, id integer, removed integer)
SERVER query_offload_foreign_rest
OPTIONS (table 'fdw_schema.evolving', schema_id '1');
CREATE FOREIGN TABLE current_definition (id integer, body text)
SERVER query_offload_foreign_rest OPTIONS (table 'fdw_schema.evolving');
SELECT h.id, h.body
FROM historical h
JOIN current_definition c ON h.id = c.id AND h.body = c.body
WHERE h.body >= 'one'
ORDER BY h.id;

-- A column-free aggregate exercises the foreign CountRows scan projection.
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows
FROM left_source;

SELECT count(*) AS rows
FROM left_source;

-- A generic parameter is retained as a runtime binding and can execute with
-- different values against the same planned foreign source.
SET plan_cache_mode = force_generic_plan;
PREPARE foreign_by_id(integer) AS
SELECT count(*) AS rows, sum(measure) AS total
FROM left_source
WHERE id >= $1;

EXPLAIN (COSTS OFF) EXECUTE foreign_by_id(3);
EXECUTE foreign_by_id(3);
EXECUTE foreign_by_id(5);
DEALLOCATE foreign_by_id;
RESET plan_cache_mode;

-- One projected aggregate covers foreign grouping, scalar expressions and
-- a scan-local filter; detailed aggregate semantics live in the managed suite.
EXPLAIN (COSTS OFF)
SELECT group_key, count(*) AS rows, sum(abs(measure)) AS absolute_total
FROM left_source
WHERE id >= 2
GROUP BY group_key
ORDER BY group_key NULLS LAST;

SELECT group_key, count(*) AS rows, sum(abs(measure)) AS absolute_total
FROM left_source
WHERE id >= 2
GROUP BY group_key
ORDER BY group_key NULLS LAST;

-- Explicit C ordering lets DISTINCT, sorting and pagination share one offloaded
-- fragment across platforms.
EXPLAIN (COSTS OFF)
SELECT DISTINCT payload
FROM left_source
ORDER BY payload NULLS LAST
LIMIT 3 OFFSET 1;

SELECT DISTINCT payload
FROM left_source
ORDER BY payload NULLS LAST
LIMIT 3 OFFSET 1;

-- A foreign source and a managed source must resolve independently rather
-- than coupling either adapter to the other.
CREATE TABLE managed_source (
    group_key integer,
    label text
) USING iceberg;
INSERT INTO managed_source VALUES
    (1, 'managed-one'),
    (2, 'managed-two'),
    (4, 'managed-four');
EXPLAIN (COSTS OFF)
SELECT f.id, m.label
FROM left_source AS f
JOIN managed_source AS m USING (group_key)
ORDER BY f.id;

SELECT f.id, m.label
FROM left_source AS f
JOIN managed_source AS m USING (group_key)
ORDER BY f.id;

-- ============================================================================
-- Transaction visibility and parallel foreign worker reconstruction.
-- ============================================================================

-- Multiple scans share a remote source within one execution. Reusing the
-- parameter-free generic plan after a commit must bind the new remote version.
PREPARE foreign_read_view AS
SELECT count(*) AS matches
FROM writable_source a
JOIN writable_source b USING (id)
WHERE a.id = 9001;
EXECUTE foreign_read_view;
INSERT INTO writable_source
VALUES (9001, 9, 90, 'read-view');
EXECUTE foreign_read_view;
DEALLOCATE foreign_read_view;
DELETE FROM writable_source WHERE id = 9001;

-- A writable source binds through the transaction-local Iceberg view. The
-- offloaded scan must observe the staged data file before PostgreSQL commits.
BEGIN;
INSERT INTO writable_source
VALUES (6, 4, 60, 'staged');
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows, sum(measure) AS total
FROM writable_source
WHERE id >= 5;

SELECT count(*) AS rows, sum(measure) AS total
FROM writable_source
WHERE id >= 5;
ROLLBACK;

-- The parallel source has enough independently written files for parallel
-- execution. Worker reconstruction must preserve remote table identity.
SET max_parallel_workers_per_gather = 2;
SET lagodb.query_offload_parallel_min_scan_rows = 0;

-- A transaction-staged create is visible only through the leader backend's
-- foreign transaction, forcing serial execution for the complete fragment.
BEGIN;
CREATE FOREIGN TABLE staged_source (
    id integer,
    payload text
)
SERVER query_offload_foreign_rest
OPTIONS (
    table 'query_offload_writes.staged_source',
    create_remote_if_missing 'true'
);
INSERT INTO staged_source VALUES (1, 'staged');
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT count(*) FROM staged_source s JOIN parallel_source p USING (id)',
    analyze_plan => true
) AS ln
WHERE ln ~ 'Execution Mode:';
ROLLBACK;

SELECT regexp_replace(
           btrim(ln),
           '^(Selected File Bytes): [1-9][0-9]*$',
           '\1: N'
       ) AS plan_line
FROM pg_temp.explain_text($$
SELECT group_key, count(*) AS rows, sum(measure) AS total
FROM parallel_source
WHERE id >= 1
GROUP BY group_key
ORDER BY group_key
$$, analyze_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|Maximum Launched Workers:|Parallel Runs:|Peak Memory Bytes:|Actual Input Rows:|Scan Tasks:|Data Files Selected:|Selected File Bytes:|Pushed Filter:';

SELECT group_key, count(*) AS rows, sum(measure) AS total
FROM parallel_source
WHERE id >= 1
GROUP BY group_key
ORDER BY group_key;

-- ============================================================================
-- Nested JSONB/array outputs and nanosecond timestamp contracts.
-- ============================================================================

SET max_parallel_workers_per_gather = 0;
-- JSON float output must retain precision even when SQL float output rounds.
SET extra_float_digits = 0;
IMPORT FOREIGN SCHEMA fdw_nested LIMIT TO (rows_v2)
FROM SERVER query_offload_foreign_rest INTO query_offload_foreign;

CREATE FOREIGN TABLE explicit_jsonb (
    id integer,
    record jsonb,
    items jsonb,
    labels jsonb,
    indexed jsonb,
    structured jsonb,
    numbers integer[]
)
SERVER query_offload_foreign_rest
OPTIONS (
    table 'fdw_nested.rows_v2'
);

CREATE FOREIGN TABLE batches ()
SERVER query_offload_foreign_rest
OPTIONS (
    table 'fdw_nested.batches_v2'
);

CREATE FOREIGN TABLE invalid_string ()
SERVER query_offload_foreign_rest
OPTIONS (
    table 'fdw_nested.invalid_string_v2'
);

CREATE FOREIGN TABLE nanos ()
SERVER query_offload_foreign_rest
OPTIONS (
    table 'fdw_nanos.rows_v3'
);

-- Capture native FDW baseline rows for nested/nanosecond roundtrip comparisons.
SET lagodb.query_offload_mode = 'off';
CREATE TEMP TABLE nested_fdw_rows AS
SELECT *, numbers AS imported_numbers FROM explicit_jsonb;
CREATE TEMP TABLE nanos_pg AS SELECT id, detail, ts, tz FROM nanos;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT a.id, a.record, a.items, a.labels, a.indexed, a.structured, b.numbers,
       a.numbers AS imported_numbers
FROM rows_v2 a
JOIN explicit_jsonb b ON a.id = b.id;

-- CTAS retains nested outputs from both sides and native arrays from
-- imported and explicitly declared foreign columns in the same query.
CREATE TEMP TABLE nested_join_rows AS
SELECT a.id, a.record, a.items, a.labels, a.indexed, a.structured, b.numbers,
       a.numbers AS imported_numbers
FROM rows_v2 a
JOIN explicit_jsonb b ON a.id = b.id;
SELECT count(*) AS total_rows,
       count(*) FILTER (WHERE a IS NOT DISTINCT FROM b) AS matched_rows
FROM nested_fdw_rows a FULL JOIN nested_join_rows b USING (id);

-- Write nested values, then read the committed Parquet output through offload.
CREATE FOREIGN TABLE nested_writable (
    id integer, record jsonb, items jsonb, labels jsonb,
    indexed jsonb, structured jsonb, numbers integer[]
)
SERVER query_offload_foreign_rest
OPTIONS (
    table 'query_offload_writes.nested_rows_v2'
);
INSERT INTO nested_writable
SELECT id + 10, record, items, labels, indexed, structured, numbers FROM nested_fdw_rows;
EXPLAIN (COSTS OFF)
SELECT a.id, a.record, a.items, a.labels, a.indexed, a.structured, b.numbers
FROM nested_writable a
JOIN nested_writable b ON a.id = b.id WHERE a.id > 10;
CREATE TEMP TABLE nested_written_rows AS
SELECT a.id, a.record, a.items, a.labels, a.indexed, a.structured, b.numbers
FROM nested_writable a
JOIN nested_writable b ON a.id = b.id WHERE a.id > 10;
SELECT count(*) AS total_rows,
       count(*) FILTER (
           WHERE a.id = b.id + 10
             AND ROW(a.record, a.items, a.labels, a.indexed, a.structured, a.numbers)
                 IS NOT DISTINCT FROM
                 ROW(b.record, b.items, b.labels, b.indexed, b.structured, b.numbers)
       ) AS matched_rows
FROM nested_written_rows a FULL JOIN nested_fdw_rows b ON a.id = b.id + 10;
DROP TABLE nested_written_rows;

-- Reading nested values does not imply that different physical containers
-- can be combined inside DataFusion. PG evaluates these JSONB expressions.
EXPLAIN (COSTS OFF)
SELECT a.id,
       CASE WHEN a.id = 1 THEN a.record ELSE b.labels END AS chosen,
       coalesce(a.record, b.labels) AS first_value
FROM rows_v2 a
JOIN rows_v2 b ON a.id = b.id;

CREATE TEMP TABLE nested_branch_rows AS
SELECT a.id,
       CASE WHEN a.id = 1 THEN a.record ELSE b.labels END AS chosen,
       coalesce(a.record, b.labels) AS first_value
FROM rows_v2 a
JOIN rows_v2 b ON a.id = b.id;
SELECT count(*) AS matched_rows
FROM nested_branch_rows r FULL JOIN nested_fdw_rows f USING (id)
WHERE r.id IS NOT DISTINCT FROM f.id
  AND r.chosen IS NOT DISTINCT FROM CASE WHEN f.id = 1 THEN f.record ELSE f.labels END
  AND r.first_value IS NOT DISTINCT FROM coalesce(f.record, f.labels);
DROP TABLE nested_branch_rows;
DROP TABLE nested_fdw_rows;
DROP TABLE nested_join_rows;

-- Nested values can also be consumed internally without JSONB output.
EXPLAIN (COSTS OFF)
SELECT count(*) FROM rows_v2 a
JOIN rows_v2 b ON a.id = b.id WHERE a.record IS NULL;

SELECT count(*) AS null_records
FROM rows_v2 a
JOIN rows_v2 b ON a.id = b.id
WHERE a.record IS NULL;

-- Reordered aliases, repeated columns and outer-join null extension retain
-- the source field contract. Only id=1 has a matching right-side row.
EXPLAIN (COSTS OFF)
SELECT b.items AS right_items, a.id, a.items AS left_items, a.items AS repeated
FROM rows_v2 a
LEFT JOIN rows_v2 b ON a.id = b.id AND b.id = 1;
CREATE TEMP TABLE nested_outer_rows AS
SELECT b.items AS right_items, a.id, a.items AS left_items, a.items AS repeated
FROM rows_v2 a
LEFT JOIN rows_v2 b ON a.id = b.id AND b.id = 1;
SELECT id, left_items IS NOT DISTINCT FROM repeated AS alias_ok,
       CASE WHEN id = 1 THEN right_items = left_items
            ELSE right_items IS NULL END AS outer_ok
FROM nested_outer_rows ORDER BY id;
DROP TABLE nested_outer_rows;

-- Materialize the complete nested result across batches through serial and
-- parallel offload (verifying worker reconstruction and Arrow IPC).
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT a.id, b.value FROM batches a JOIN batches b ON a.id = b.id',
    analyze_plan => true
) AS ln
WHERE ln ~ 'Execution Mode:';
CREATE TEMP TABLE nested_serial_rows AS
SELECT a.id, b.value FROM batches a
JOIN batches b ON a.id = b.id;
SELECT count(*) AS rows,
       count(*) FILTER (
           WHERE value = jsonb_build_object('id', id, 'values', jsonb_build_array(id, NULL))
       ) AS matched_rows
FROM nested_serial_rows;

SET max_parallel_workers_per_gather = 2;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT a.id, b.value FROM batches a JOIN batches b ON a.id = b.id',
    analyze_plan => true
) AS ln
WHERE ln ~ 'Execution Mode:|Maximum Launched Workers:';
CREATE TEMP TABLE nested_parallel_rows AS
SELECT a.id, b.value FROM batches a
JOIN batches b ON a.id = b.id;
SELECT count(*) AS total_rows,
       count(*) FILTER (WHERE a IS NOT DISTINCT FROM b) AS matched_rows
FROM nested_serial_rows a FULL JOIN nested_parallel_rows b USING (id);
DROP TABLE nested_parallel_rows;
DROP TABLE nested_serial_rows;

-- Confirm schema-option binding in an actual parallel offload execution.
-- Integer predicates avoid PostgreSQL expression fallback, which executes serially.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT h.id, h.body FROM historical h JOIN current_definition c ON h.id = c.id WHERE h.id >= 1 ORDER BY h.id',
    analyze_plan => true
) AS ln
WHERE ln ~ 'Execution Mode:|Maximum Launched Workers:';

SELECT h.id, h.body
FROM historical h
JOIN current_definition c ON h.id = c.id AND h.body = c.body
WHERE h.body >= 'one'
ORDER BY h.id;

SET max_parallel_workers_per_gather = 0;

-- Nanosecond leaf formatting and top-level projection survive query output binding.
EXPLAIN (COSTS OFF)
SELECT a.id, a.detail, a.ts, a.tz FROM nanos a
JOIN nanos b ON a.id = b.id;
CREATE TEMP TABLE nanos_offload AS
SELECT a.id, a.detail, a.ts, a.tz FROM nanos a
JOIN nanos b ON a.id = b.id;
-- Whole-row equality includes id, including the all-NULL payload at id=9.
SELECT count(*) AS total_rows,
       count(*) FILTER (WHERE a IS NOT DISTINCT FROM b) AS matched_rows
FROM nanos_pg a FULL JOIN nanos_offload b USING (id);

-- Nanosecond equality stays in PG even when some source values are aligned.
-- Include values that decode to the same microsecond and the NULL row.
EXPLAIN (COSTS OFF)
SELECT count(DISTINCT ts), count(DISTINCT tz)
FROM nanos;

SELECT count(DISTINCT ts) AS ts_count, count(DISTINCT tz) AS tz_count
FROM nanos;

EXPLAIN (COSTS OFF)
SELECT DISTINCT ts FROM nanos;

SELECT count(*) AS distinct_rows
FROM (SELECT DISTINCT ts FROM nanos) AS timestamps;

-- Values that decode to one microsecond are PostgreSQL peers (ids 5, 6, 7),
-- so neither a query Sort (through a join entering QueryOrdering) nor a window
-- orders or partitions by ts in the engine.
EXPLAIN (COSTS OFF)
SELECT a.id
FROM nanos a
JOIN nanos b ON a.id = b.id
WHERE a.id BETWEEN 5 AND 7
ORDER BY a.ts, a.id DESC;

SELECT a.id
FROM nanos a
JOIN nanos b ON a.id = b.id
WHERE a.id BETWEEN 5 AND 7
ORDER BY a.ts, a.id DESC;

-- Uses explain_text to normalize PG18's named WindowAgg wording.
SELECT pg_temp.explain_text($$
SELECT id, row_number() OVER (PARTITION BY ts ORDER BY id) AS rn
FROM nanos
WHERE id BETWEEN 5 AND 7
ORDER BY id
$$);

SELECT id, row_number() OVER (PARTITION BY ts ORDER BY id) AS rn
FROM nanos
WHERE id BETWEEN 5 AND 7
ORDER BY id;

-- Nanosecond set operations stay in PostgreSQL for deduplicating variants
-- (UNION hits Distinct::All; EXCEPT hits both left-side Distinct::All and
-- Join.on), while UNION ALL still offloads.
EXPLAIN (COSTS OFF)
SELECT ts FROM (
    SELECT ts FROM nanos WHERE id = 5
    UNION ALL
    SELECT ts FROM nanos WHERE id = 6
) AS s;

SELECT ts FROM (
    SELECT ts FROM nanos WHERE id = 5
    UNION ALL
    SELECT ts FROM nanos WHERE id = 6
) AS s;

-- Uses explain_text filtering to assert PG fallback without encoding PG16-18
-- native UNION/EXCEPT node changes (HashAggregate vs Unique/Sort, HashSetOp
-- vs SetOp).
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT ts FROM (
    SELECT ts FROM nanos WHERE id = 5
    UNION
    SELECT ts FROM nanos WHERE id = 6
) AS s
$$) AS ln
WHERE ln ~ 'LagoDB Query Offload|Foreign Scan|Pushed Filter';

SELECT ts FROM (
    SELECT ts FROM nanos WHERE id = 5
    UNION
    SELECT ts FROM nanos WHERE id = 6
) AS s;

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT ts FROM (
    SELECT ts FROM nanos WHERE id = 5
    EXCEPT
    SELECT ts FROM nanos WHERE id = 6
) AS s
$$) AS ln
WHERE ln ~ 'LagoDB Query Offload|Foreign Scan|Pushed Filter';

SELECT ts FROM (
    SELECT ts FROM nanos WHERE id = 5
    EXCEPT
    SELECT ts FROM nanos WHERE id = 6
) AS s;

-- GROUPING SETS wrap keys in Expr::GroupingSet and must also decline
-- nanosecond timestamps rather than grouping by raw nanoseconds.
EXPLAIN (COSTS OFF)
SELECT ts, count(*)
FROM nanos
WHERE id BETWEEN 5 AND 7
GROUP BY ROLLUP(ts);

SELECT ts, count(*)
FROM nanos
WHERE id BETWEEN 5 AND 7
GROUP BY ROLLUP(ts)
ORDER BY ts NULLS LAST;

-- A HAVING scalar subquery reading a CTE compiles to Expr::ScalarSubquery;
-- physical admission must descend into the embedded subquery plan as well.
-- Uses explain_text to normalize PG15-16 `InitPlan N (returns $M)` wording.
SELECT pg_temp.explain_text($$
WITH c AS (SELECT id, ts FROM nanos WHERE id BETWEEN 5 AND 7)
SELECT id, count(*)
FROM c
GROUP BY id
HAVING count(*) < (SELECT count(DISTINCT ts) FROM c)
ORDER BY id
$$);

WITH c AS (SELECT id, ts FROM nanos WHERE id BETWEEN 5 AND 7)
SELECT id, count(*)
FROM c
GROUP BY id
HAVING count(*) < (SELECT count(DISTINCT ts) FROM c)
ORDER BY id;

DROP TABLE nanos_offload, nanos_pg;

-- Require the JOIN's output plan to be offloaded before checking its error.
-- Plain EXPLAIN does not read the invalid string or construct its JSONB value.
EXPLAIN (COSTS OFF)
SELECT a.value FROM invalid_string a
JOIN rows_v2 b ON a.id = b.id;

\set VERBOSITY sqlstate
SELECT a.value FROM invalid_string a
JOIN rows_v2 b ON a.id = b.id;
\set VERBOSITY terse

-- A normal offloaded scan must still execute after the output conversion error.
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows_after_error
FROM batches
WHERE value IS NOT NULL;

SELECT count(*) AS rows_after_error
FROM batches
WHERE value IS NOT NULL;

-- ============================================================================
-- Representative multi-spec foreign partition pruning under query offload.
-- ============================================================================

CREATE FOREIGN TABLE partitioned ()
SERVER query_offload_foreign_rest
OPTIONS (table 'fdw_reads.partition_evolution_v2');

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT count(*), min(id), max(id) FROM partitioned WHERE event_date >= DATE ''2024-01-02'' AND event_date < DATE ''2024-01-04''',
    analyze_plan => true
) AS ln
WHERE ln ~ 'Table Scan on|Data Files (Selected|Pruned):|Pushed Filter:';
SELECT count(*) AS rows, min(id) AS min_id, max(id) AS max_id
FROM partitioned
WHERE event_date >= DATE '2024-01-02' AND event_date < DATE '2024-01-04';

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT count(*), min(id), max(id) FROM partitioned WHERE event_date IS NULL',
    analyze_plan => true
) AS ln
WHERE ln ~ 'Table Scan on|Data Files (Selected|Pruned):|Pushed Filter:';
SELECT count(*) AS rows, min(id) AS min_id, max(id) AS max_id
FROM partitioned
WHERE event_date IS NULL;

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET extra_float_digits;
RESET max_parallel_workers_per_gather;
RESET lagodb.query_offload_parallel_min_scan_rows;
RESET lagodb.query_offload_mode;
RESET lagodb.customscan_mode;
RESET lagodb.query_batch_rows;
RESET search_path;
DROP FUNCTION pg_temp.explain_text(text, boolean, boolean, boolean, boolean, boolean);
DROP SCHEMA query_offload_foreign CASCADE;
DROP SERVER query_offload_foreign_rest CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
