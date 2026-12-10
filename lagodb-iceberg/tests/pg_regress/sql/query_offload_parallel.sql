-- query_offload_parallel.sql
-- Leader-owned PostgreSQL-worker execution for query-offload plans. Operator
-- semantics remain in the focused aggregate/join/composition suites; this file
-- protects parallel admission, representative query shapes, and observability.

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;

SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_mode = 'force';
SET lagodb.query_batch_rows = 2;
SET lagodb.query_offload_parallel_min_scan_rows = 0;
SET max_parallel_workers_per_gather = 2;

SELECT current_setting('lagodb.query_offload_parallel_min_scan_rows')::integer = 0
           AS size_gate_disabled;

CREATE TABLE query_offload_parallel_left (
    id integer,
    key integer,
    value integer,
    label text,
    amount numeric(15,2)
) USING iceberg;

CREATE TABLE query_offload_parallel_right (
    id integer,
    key integer,
    value integer
) USING iceberg;

CREATE TABLE query_offload_parallel_small (
    id integer,
    key integer,
    value integer
) USING iceberg;

-- Iceberg's default split weighting charges one 4 MiB open cost per data file
-- and targets 128 MiB groups. Thirty-three separately written files therefore
-- form at least two source work groups without creating a large data fixture.
-- \gexec preserves those statement/file boundaries; one INSERT ... SELECT
-- would put all rows through a single DML session.
\set ECHO none
SELECT format(
    'INSERT INTO query_offload_parallel_left VALUES (%s, %s, %s, %L, %s)',
    row_id,
    row_id % 4,
    CASE
        WHEN row_id % 5 = 0 THEN 'NULL'
        ELSE (row_id * 10)::text
    END,
    'label-' || row_id,
    row_id + 0.5
)
FROM generate_series(1, 33) AS row_id
\gexec
\set ECHO all

INSERT INTO query_offload_parallel_right
SELECT 100 + row_id, row_id % 4, row_id * 100
FROM generate_series(1, 33) AS row_id;

INSERT INTO query_offload_parallel_small VALUES (1, 1, 10);

\i include/explain_text.sql

-- A one-file source has no distributable stage and negotiates serial execution
-- before any worker starts.
SELECT pg_temp.explain_text($$
SELECT key, count(*)
FROM query_offload_parallel_small
GROUP BY key
$$, analyze_plan => true, mask_local_memory => true);

-- The planner-row threshold is an admission gate, not an execution fallback.
SET lagodb.query_offload_parallel_min_scan_rows = 2147483647;
SELECT pg_temp.explain_text($$
SELECT key, count(*)
FROM query_offload_parallel_left
GROUP BY key
$$, analyze_plan => true, mask_local_memory => true);
SET lagodb.query_offload_parallel_min_scan_rows = 0;

-- PostgreSQL worker budget below two producers also negotiates serial mode.
SET max_parallel_workers_per_gather = 0;
SELECT pg_temp.explain_text($$
SELECT key, count(*)
FROM query_offload_parallel_left
GROUP BY key
$$, analyze_plan => true, mask_local_memory => true);
SET max_parallel_workers_per_gather = 2;

-- A filtered grouped aggregate consumes every source work group exactly
-- once. ANALYZE metrics prove that a parallel run was launched and completely
-- reported, while the result is compared with PostgreSQL's native execution.
SELECT pg_temp.explain_text($$
SELECT key,
       count(*) AS rows,
       count(value) AS nonnull_values,
       sum(value) AS total
FROM query_offload_parallel_left
WHERE id >= 1
GROUP BY key
ORDER BY key
$$, analyze_plan => true, mask_local_memory => true);

-- With timing, a launched parallel run also reports its startup time.
SELECT ln FROM pg_temp.explain_text($$
SELECT key, count(*) FROM query_offload_parallel_left GROUP BY key
$$, analyze_plan => true, timing => true) AS ln
WHERE ln ~ 'Startup Time';

SELECT key,
       count(*) AS rows,
       count(value) AS nonnull_values,
       sum(value) AS total
FROM query_offload_parallel_left
WHERE id >= 1
GROUP BY key
ORDER BY key;

-- Two ordered STRING_AGGs with incompatible input orderings must retain the
-- LagoDB wrapper after the partial aggregate is rebuilt inside each worker.
SELECT pg_temp.explain_text($$
SELECT key,
       string_agg(label, ',' ORDER BY id) AS labels_by_id,
       string_agg(label, ',' ORDER BY value DESC NULLS LAST, id)
           AS labels_by_value
FROM query_offload_parallel_left
GROUP BY key
ORDER BY key
$$, analyze_plan => true);

SELECT key,
       string_agg(label, ',' ORDER BY id) AS labels_by_id,
       string_agg(label, ',' ORDER BY value DESC NULLS LAST, id)
           AS labels_by_value
FROM query_offload_parallel_left
GROUP BY key
ORDER BY key;

SET lagodb.query_offload_mode = 'off';
SELECT key,
       count(*) AS rows,
       count(value) AS nonnull_values,
       sum(value) AS total
FROM query_offload_parallel_left
WHERE id >= 1
GROUP BY key
ORDER BY key;

SELECT key,
       string_agg(label, ',' ORDER BY id) AS labels_by_id,
       string_agg(label, ',' ORDER BY value DESC NULLS LAST, id)
           AS labels_by_value
FROM query_offload_parallel_left
GROUP BY key
ORDER BY key;

-- A limited ordered inner join exercises parallel join distribution and
-- early output termination without routing through an aggregate.
SET lagodb.query_offload_mode = 'force';
SELECT pg_temp.explain_text($$
SELECT l.id AS left_id, r.id AS right_id, l.key
FROM query_offload_parallel_left AS l
JOIN query_offload_parallel_right AS r USING (key)
ORDER BY left_id, right_id
LIMIT 8
$$, analyze_plan => true, mask_local_memory => true);

SELECT l.id AS left_id, r.id AS right_id, l.key
FROM query_offload_parallel_left AS l
JOIN query_offload_parallel_right AS r USING (key)
ORDER BY left_id, right_id
LIMIT 8;

SET lagodb.query_offload_mode = 'off';
SELECT l.id AS left_id, r.id AS right_id, l.key
FROM query_offload_parallel_left AS l
JOIN query_offload_parallel_right AS r USING (key)
ORDER BY left_id, right_id
LIMIT 8;

-- Aggregate-over-inner-join reuses the same parallel execution framework
-- and preserves duplicate fanout, NULL aggregate inputs, FILTER, and HAVING.
SET lagodb.query_offload_mode = 'force';
SELECT pg_temp.explain_text($$
SELECT l.key,
       count(*) AS joined_rows,
       count(l.value) AS nonnull_left,
       sum(r.value) FILTER (WHERE r.id >= 120) AS filtered_total
FROM query_offload_parallel_left AS l
JOIN query_offload_parallel_right AS r USING (key)
GROUP BY l.key
HAVING count(*) > 60
ORDER BY l.key
$$, analyze_plan => true, mask_local_memory => true);

SELECT l.key,
       count(*) AS joined_rows,
       count(l.value) AS nonnull_left,
       sum(r.value) FILTER (WHERE r.id >= 120) AS filtered_total
FROM query_offload_parallel_left AS l
JOIN query_offload_parallel_right AS r USING (key)
GROUP BY l.key
HAVING count(*) > 60
ORDER BY l.key;

SET lagodb.query_offload_mode = 'off';
SELECT l.key,
       count(*) AS joined_rows,
       count(l.value) AS nonnull_left,
       sum(r.value) FILTER (WHERE r.id >= 120) AS filtered_total
FROM query_offload_parallel_left AS l
JOIN query_offload_parallel_right AS r USING (key)
GROUP BY l.key
HAVING count(*) > 60
ORDER BY l.key;

-- A pushed numeric comparison is bound into each planned task, so every
-- worker decodes its decimal literal. All 33 files still qualify and keep
-- at least two work groups. The product's type is capped at 38 digits, so
-- its sum runs as LagoDB's checked SUM, which every worker decodes from the
-- physical codec for the partial aggregates.
SET lagodb.query_offload_mode = 'force';
SELECT ln FROM pg_temp.explain_text($$
SELECT key, count(*), sum(amount * amount * amount) AS cubed
FROM query_offload_parallel_left
WHERE amount < 34 GROUP BY key ORDER BY key
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Execution Mode|Launched Workers';

SELECT key, count(*), sum(amount * amount * amount) AS cubed
FROM query_offload_parallel_left
WHERE amount < 34 GROUP BY key ORDER BY key;

-- The average of products capped at 38 digits is Decimal256, and doubling
-- it computes in 76 digits, so the outer sum and avg run as LagoDB's checked
-- Decimal256 aggregates, which every worker decodes from the physical codec.
SELECT ln FROM pg_temp.explain_text($$
SELECT key, sum(average * 2) AS doubled, avg(average * 2) AS doubled_average
FROM (
    SELECT key, id % 3 AS part,
           avg(amount * 10000000000000000000000) AS average
    FROM query_offload_parallel_left
    GROUP BY key, part
) AS g
GROUP BY key ORDER BY key
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Execution Mode|Launched Workers';

SELECT key, sum(average * 2) AS doubled, avg(average * 2) AS doubled_average
FROM (
    SELECT key, id % 3 AS part,
           avg(amount * 10000000000000000000000) AS average
    FROM query_offload_parallel_left
    GROUP BY key, part
) AS g
GROUP BY key ORDER BY key;

-- Integer arithmetic runs as LagoDB UDFs that every worker decodes from the
-- physical codec, in the filter and in the partial aggregates.
SELECT ln FROM pg_temp.explain_text($$
SELECT key, sum(value * 2 - id % 3) AS adjusted
FROM query_offload_parallel_left
WHERE id * 2 >= 2 GROUP BY key ORDER BY key
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Execution Mode|Launched Workers';

SELECT key, sum(value * 2 - id % 3) AS adjusted
FROM query_offload_parallel_left
WHERE id * 2 >= 2 GROUP BY key ORDER BY key;

SET lagodb.query_offload_mode = 'off';
SELECT key, sum(value * 2 - id % 3) AS adjusted
FROM query_offload_parallel_left
WHERE id * 2 >= 2 GROUP BY key ORDER BY key;

-- Date arithmetic in days likewise: every worker decodes the date UDFs.
SET lagodb.query_offload_mode = 'force';
SELECT ln FROM pg_temp.explain_text($$
SELECT key, sum((DATE '2000-01-01' + id - key) - DATE '2000-01-01') AS days
FROM query_offload_parallel_left
WHERE DATE '2000-01-01' + id > DATE '2000-01-05' GROUP BY key ORDER BY key
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Execution Mode|Launched Workers';

SELECT key, sum((DATE '2000-01-01' + id - key) - DATE '2000-01-01') AS days
FROM query_offload_parallel_left
WHERE DATE '2000-01-01' + id > DATE '2000-01-05' GROUP BY key ORDER BY key;

SET lagodb.query_offload_mode = 'off';
SELECT key, sum((DATE '2000-01-01' + id - key) - DATE '2000-01-01') AS days
FROM query_offload_parallel_left
WHERE DATE '2000-01-01' + id > DATE '2000-01-05' GROUP BY key ORDER BY key;

-- A smaller split target turns the one-file scan into multiple scan tasks.
SET lagodb.query_offload_mode = 'force';
ALTER TABLE query_offload_parallel_small SET (
    "read.split.target-size" = 512,
    "read.split.open-file-cost" = 0
);
SELECT pg_temp.explain_text($$
SELECT key, count(*)
FROM query_offload_parallel_small
GROUP BY key
$$, analyze_plan => true, mask_local_memory => true);

SELECT key, count(*) AS rows, sum(value) AS total
FROM query_offload_parallel_small
GROUP BY key;

-- Dynamic filters from a hash join's build side prune probe files in serial
-- execution, filter probe batches in parallel execution, and skip opening
-- probe data files altogether when the runtime build input is empty.
ANALYZE query_offload_parallel_left;
ANALYZE query_offload_parallel_small;

SET max_parallel_workers_per_gather = 0;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*), sum(l.id)
FROM query_offload_parallel_left AS l
JOIN query_offload_parallel_small AS s USING (key)
$$, analyze_plan => true, verbose_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|Table Scan on|Actual Input Rows:|Data Files Pruned:|ExternalTableScanExec:';

SET max_parallel_workers_per_gather = 2;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*), sum(l.id)
FROM query_offload_parallel_left AS l
JOIN query_offload_parallel_small AS s USING (key)
$$, analyze_plan => true, verbose_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|ParallelTableScanExec:|dynamic_filter_(input|output)_rows:';

SELECT count(*) AS rows, sum(l.id) AS id_sum
FROM query_offload_parallel_left AS l
JOIN query_offload_parallel_small AS s USING (key);
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*), sum(l.id)
FROM query_offload_parallel_left AS l
JOIN query_offload_parallel_small AS s ON l.key = s.key
WHERE s.id % 2 = 0
$$, analyze_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|Table Scan on|Actual Input (Batches|Rows):|Scan Tasks:';

SELECT count(*) AS rows
FROM query_offload_parallel_left AS l
JOIN query_offload_parallel_small AS s ON l.key = s.key
WHERE s.id % 2 = 0;

-- Each scan operator shows how its provider takes the scan's filters:
-- pushed_exact conjuncts only the provider evaluates, pushed_conservative
-- ones DataFusion evaluates again. A conjunct lowered only in part shows just
-- the part the provider received. The parallel scan sends the same text to
-- its workers, so every instance reports it. No conjunct prunes a file, so
-- both source work groups remain for the parallel run.
SET max_parallel_workers_per_gather = 0;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT key, count(*)
FROM query_offload_parallel_left
WHERE id >= 1 AND ((key >= 1 AND label LIKE '%-12') OR key <= 0)
GROUP BY key
$$, analyze_plan => true, verbose_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|TableScanExec:';

SET max_parallel_workers_per_gather = 2;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT key, count(*)
FROM query_offload_parallel_left
WHERE id >= 1 AND ((key >= 1 AND label LIKE '%-12') OR key <= 0)
GROUP BY key
$$, analyze_plan => true, verbose_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|TableScanExec:';

SELECT key, count(*) AS rows
FROM query_offload_parallel_left
WHERE id >= 1 AND ((key >= 1 AND label LIKE '%-12') OR key <= 0)
GROUP BY key
ORDER BY key;

DROP TABLE query_offload_parallel_small;
DROP TABLE query_offload_parallel_right;
DROP TABLE query_offload_parallel_left;
DROP FUNCTION pg_temp.explain_text(text, boolean, boolean, boolean, boolean, boolean);

RESET max_parallel_workers_per_gather;
RESET lagodb.query_offload_parallel_min_scan_rows;
RESET lagodb.query_batch_rows;
RESET lagodb.query_offload_mode;
RESET lagodb.customscan_mode;
