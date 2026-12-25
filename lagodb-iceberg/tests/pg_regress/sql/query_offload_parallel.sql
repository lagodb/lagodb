--
-- QUERY_OFFLOAD_PARALLEL
--
-- Leader-owned PostgreSQL-worker execution of query-offload plans on managed
-- Iceberg tables: serial/parallel negotiation, distribution of source work
-- groups, worker plan reconstruction through the physical codec (LagoDB
-- UDFs, UDAFs and the pushed scan filters bound into planned tasks), parallel
-- joins, scan task splitting, hash-join dynamic filters, the scan filters each
-- scan operator negotiates, asserted in serial and parallel mode, limits on a
-- window's rank, running window aggregates, grouping sets computed from each
-- other, and aggregation below a join.
--
-- Scope vs. sibling regression suites:
--   * query_offload_parallel.sql covers parallel admission, worker plan
--     reconstruction, dynamic filters and scan-filter negotiation on managed
--     Iceberg tables.
--   * query_offload_foreign_tables.sql covers parallel execution over foreign
--     Iceberg tables: remote identity, staged creates and schema_id binding.
--   * query_offload_ctes.sql covers parallel CTE pre-stages, and
--     query_offload_spill.sql covers spilling in parallel runs.
--   * parallel_scans.sql covers PostgreSQL-native Gather parallel scans with
--     query offload disabled.
--   * Operator semantics live in the focused aggregate, join and composition
--     suites.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA query_offload_parallel;
SET search_path = query_offload_parallel, public;
\i include/explain_text.sql

SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_mode = 'force';
SET lagodb.query_batch_rows = 2;
SET lagodb.query_offload_parallel_min_scan_rows = 0;
SET max_parallel_workers_per_gather = 2;

CREATE TABLE many_files (
    id integer,
    key integer,
    value integer,
    label text COLLATE "C",
    amount numeric(15,2)
) USING iceberg;

CREATE TABLE one_file (
    id integer,
    key integer,
    value integer
) USING iceberg;

CREATE TABLE one_row (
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
    'INSERT INTO many_files VALUES (%s, %s, %s, %L, %s)',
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

INSERT INTO one_file
SELECT 100 + row_id, row_id % 4, row_id * 100
FROM generate_series(1, 33) AS row_id;

INSERT INTO one_row VALUES (1, 1, 10);

-- ============================================================================
-- Parallel admission: each gate negotiates serial execution before any
-- worker starts.
-- ============================================================================

-- A one-file source has no distributable stage.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT key, count(*) FROM one_row GROUP BY key
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Scan Tasks:';

-- The planner-row threshold is an admission gate, not an execution fallback.
SET lagodb.query_offload_parallel_min_scan_rows = 2147483647;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT key, count(*) FROM many_files GROUP BY key
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Scan Tasks:';
SET lagodb.query_offload_parallel_min_scan_rows = 0;

-- A PostgreSQL worker budget below two producers.
SET max_parallel_workers_per_gather = 0;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT key, count(*) FROM many_files GROUP BY key
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Scan Tasks:';
SET max_parallel_workers_per_gather = 2;

-- ============================================================================
-- Parallel aggregates and worker plan reconstruction: every worker rebuilds
-- its fragment from the physical codec.
-- ============================================================================

-- A filtered grouped aggregate consumes every source work group exactly once;
-- ANALYZE metrics prove that a parallel run was launched and completely
-- reported. The pushed numeric comparison is bound into each planned task, so
-- every worker decodes its decimal literal, and all 33 files still qualify.
-- The cube's type is capped at 38 digits, so its sum runs as LagoDB's checked
-- SUM, which every worker decodes for its partial aggregate.
SELECT pg_temp.explain_text($$
SELECT key,
       count(*) AS rows,
       count(value) AS nonnull_values,
       sum(value) AS total,
       sum(amount * amount * amount) AS cubed
FROM many_files
WHERE amount < 34
GROUP BY key
ORDER BY key
$$, analyze_plan => true, mask_local_memory => true);

SELECT key,
       count(*) AS rows,
       count(value) AS nonnull_values,
       sum(value) AS total,
       sum(amount * amount * amount) AS cubed
FROM many_files
WHERE amount < 34
GROUP BY key
ORDER BY key;

-- With timing, a launched parallel run also reports its startup time.
SELECT ln FROM pg_temp.explain_text($$
SELECT key, count(*) FROM many_files GROUP BY key
$$, analyze_plan => true, timing => true) AS ln
WHERE ln ~ 'Startup Time';

-- Two ordered STRING_AGGs with incompatible input orderings must retain the
-- LagoDB wrapper after the partial aggregate is rebuilt inside each worker.
-- The text sort keys of the ARRAY_AGG and the values of the DISTINCT count
-- reach the final aggregate in lists.
SELECT pg_temp.explain_text($$
SELECT key,
       string_agg(label, ',' ORDER BY id) AS labels_by_id,
       string_agg(label, ',' ORDER BY value DESC NULLS LAST, id)
           AS labels_by_value,
       array_agg(id ORDER BY label) AS ids_by_label,
       count(DISTINCT label) AS labels
FROM many_files
GROUP BY key
ORDER BY key
$$, analyze_plan => true, mask_local_memory => true);

SELECT key,
       string_agg(label, ',' ORDER BY id) AS labels_by_id,
       string_agg(label, ',' ORDER BY value DESC NULLS LAST, id)
           AS labels_by_value,
       array_agg(id ORDER BY label) AS ids_by_label,
       count(DISTINCT label) AS labels
FROM many_files
GROUP BY key
ORDER BY key;

-- The average of products capped at 38 digits is Decimal256, and doubling
-- it computes in 76 digits, so the outer sum and avg run as LagoDB's checked
-- Decimal256 aggregates, which every worker decodes from the physical codec.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT key, sum(average * 2) AS doubled, avg(average * 2) AS doubled_average
FROM (
    SELECT key, id % 3 AS part,
           avg(amount * 10000000000000000000000) AS average
    FROM many_files
    GROUP BY key, part
) AS g
GROUP BY key ORDER BY key
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Launched Workers:';

SELECT key, sum(average * 2) AS doubled, avg(average * 2) AS doubled_average
FROM (
    SELECT key, id % 3 AS part,
           avg(amount * 10000000000000000000000) AS average
    FROM many_files
    GROUP BY key, part
) AS g
GROUP BY key ORDER BY key;

-- Integer, date and NUMERIC arithmetic run as LagoDB UDFs, which every worker
-- decodes in the filter and in the partial aggregates.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT key,
       sum(value * 2 - id % 3) AS adjusted,
       sum((DATE '2000-01-01' + id - key) - DATE '2000-01-01') AS days,
       sum(amount * 0.5 - 0.125 + amount) AS weighted
FROM many_files
WHERE id * 2 >= 2 AND DATE '2000-01-01' + id > DATE '2000-01-05'
GROUP BY key ORDER BY key
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Launched Workers:';

SELECT key,
       sum(value * 2 - id % 3) AS adjusted,
       sum((DATE '2000-01-01' + id - key) - DATE '2000-01-01') AS days,
       sum(amount * 0.5 - 0.125 + amount) AS weighted
FROM many_files
WHERE id * 2 >= 2 AND DATE '2000-01-01' + id > DATE '2000-01-05'
GROUP BY key ORDER BY key;

-- The ranking functions run as LagoDB window UDFs, which every worker resolves
-- by name for the window it computes over its partitions of key. Ordering by
-- id % 3 leaves ties, so the three functions return different counts.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT key, sum(position) AS positions, sum(ranked) AS ranks,
       sum(dense_ranked) AS dense_ranks
FROM (
    SELECT key,
           row_number() OVER (PARTITION BY key ORDER BY id) AS position,
           rank() OVER (PARTITION BY key ORDER BY id % 3) AS ranked,
           dense_rank() OVER (PARTITION BY key ORDER BY id % 3) AS dense_ranked
    FROM many_files
) AS w
GROUP BY key ORDER BY key
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Launched Workers:';

SELECT key, sum(position) AS positions, sum(ranked) AS ranks,
       sum(dense_ranked) AS dense_ranks
FROM (
    SELECT key,
           row_number() OVER (PARTITION BY key ORDER BY id) AS position,
           rank() OVER (PARTITION BY key ORDER BY id % 3) AS ranked,
           dense_rank() OVER (PARTITION BY key ORDER BY id % 3) AS dense_ranked
    FROM many_files
) AS w
GROUP BY key ORDER BY key;

-- Running aggregates: a worker computes DataFusion's maximum and LagoDB's
-- checked sum over its partitions of key.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT key, sum(highest) AS highest, sum(total) AS totals
FROM (
    SELECT key, max(value) OVER w AS highest, sum(id::bigint) OVER w AS total
    FROM many_files
    WINDOW w AS (PARTITION BY key ORDER BY id ROWS UNBOUNDED PRECEDING)
) AS running
GROUP BY key ORDER BY key
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Launched Workers:';

SELECT key, sum(highest) AS highest, sum(total) AS totals
FROM (
    SELECT key, max(value) OVER w AS highest, sum(id::bigint) OVER w AS total
    FROM many_files
    WINDOW w AS (PARTITION BY key ORDER BY id ROWS UNBOUNDED PRECEDING)
) AS running
GROUP BY key ORDER BY key;

-- Grouping sets: each worker computes the sets of its own rows from each other,
-- and the final aggregate merges the workers' groups of every set.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT key, id % 3 AS part, GROUPING(key, id % 3) AS g, count(*) AS n,
       sum(amount) AS amount, max(value) AS high
FROM many_files
GROUP BY ROLLUP (key, id % 3)
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|(AggregateExec|GroupingCascadeExec): mode=';

SELECT key, id % 3 AS part, GROUPING(key, id % 3) AS g, count(*) AS n,
       sum(amount) AS amount, max(value) AS high
FROM many_files
GROUP BY ROLLUP (key, id % 3)
ORDER BY g, key, part;

-- Over no rows, the workers' empty grand totals merge into one row.
SELECT key, count(*) AS n, sum(value) AS total
FROM many_files
WHERE id % 2 = 5
GROUP BY ROLLUP (key);

-- ============================================================================
-- Parallel joins.
-- ============================================================================

-- A limited ordered inner join exercises parallel join distribution and
-- early output termination without routing through an aggregate.
SELECT pg_temp.explain_text($$
SELECT l.id AS left_id, r.id AS right_id, l.key
FROM many_files AS l
JOIN one_file AS r USING (key)
ORDER BY left_id, right_id
LIMIT 8
$$, analyze_plan => true, mask_local_memory => true);

SELECT l.id AS left_id, r.id AS right_id, l.key
FROM many_files AS l
JOIN one_file AS r USING (key)
ORDER BY left_id, right_id
LIMIT 8;

-- An aggregate over the join preserves duplicate fanout, NULL aggregate
-- inputs, FILTER and HAVING.
SELECT pg_temp.explain_text($$
SELECT l.key,
       count(*) AS joined_rows,
       count(l.value) AS nonnull_left,
       sum(r.value) FILTER (WHERE r.id >= 120) AS filtered_total
FROM many_files AS l
JOIN one_file AS r USING (key)
GROUP BY l.key
HAVING count(*) > 60
ORDER BY l.key
$$, analyze_plan => true, mask_local_memory => true);

SELECT l.key,
       count(*) AS joined_rows,
       count(l.value) AS nonnull_left,
       sum(r.value) FILTER (WHERE r.id >= 120) AS filtered_total
FROM many_files AS l
JOIN one_file AS r USING (key)
GROUP BY l.key
HAVING count(*) > 60
ORDER BY l.key;

-- PostgreSQL hashes product, whose keys are unique, rather than the smaller
-- purchase, and the engine builds it too: the inner join broadcasts it. These
-- tables are larger than the others, so they are read in larger batches.
CREATE TABLE purchase (id integer, product_id integer) USING iceberg;
CREATE TABLE product (id integer) USING iceberg;
INSERT INTO purchase SELECT g, g % 10 FROM generate_series(1, 6000) AS g;
INSERT INTO product SELECT g FROM generate_series(1, 40000) AS g;
ALTER TABLE purchase SET (
    "read.split.target-size" = 4096,
    "read.split.open-file-cost" = 0
);
ALTER TABLE product SET (
    "read.split.target-size" = 16384,
    "read.split.open-file-cost" = 0
);
ANALYZE purchase;
ANALYZE product;
SET lagodb.query_batch_rows = 1024;

PREPARE purchased_products AS
SELECT count(*) AS rows, sum(b.id) AS id_sum
FROM purchase AS b JOIN product AS p ON p.id = b.product_id;

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text('EXECUTE purchased_products',
                          analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Details: HashJoinExec';

EXECUTE purchased_products;

-- The cached plan keeps the inputs PostgreSQL hashed when it was planned. Run
-- with a hash_mem that product no longer fits, it builds purchase and does not
-- broadcast product.
SET work_mem = '64kB';
SET hash_mem_multiplier = 1;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text('EXECUTE purchased_products',
                          analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Details: HashJoinExec';

EXECUTE purchased_products;
RESET hash_mem_multiplier;
RESET work_mem;
DEALLOCATE purchased_products;

-- A RIGHT JOIN keeps every product, which each worker would emit again from a
-- broadcast one, so that join partitions both inputs.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*) AS rows, count(b.id) AS purchases, count(p.id) AS products,
       sum(p.id) AS product_id_sum
FROM purchase AS b RIGHT JOIN product AS p ON p.id = b.product_id
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Details: HashJoinExec';

SELECT count(*) AS rows, count(b.id) AS purchases, count(p.id) AS products,
       sum(p.id) AS product_id_sum
FROM purchase AS b RIGHT JOIN product AS p ON p.id = b.product_id;

SET lagodb.query_batch_rows = 2;
DROP TABLE purchase;
DROP TABLE product;

-- ============================================================================
-- Scan task splitting.
-- ============================================================================

-- A smaller split target turns the one-file scan into multiple scan tasks,
-- which a parallel run distributes.
ALTER TABLE one_row SET (
    "read.split.target-size" = 512,
    "read.split.open-file-cost" = 0
);
SELECT pg_temp.explain_text($$
SELECT key, count(*) FROM one_row GROUP BY key
$$, analyze_plan => true, mask_local_memory => true);

SELECT key, count(*) AS rows, sum(value) AS total
FROM one_row
GROUP BY key;

-- ============================================================================
-- Hash-join dynamic filters: the build side prunes probe files in serial
-- execution, pushes scalar bounds and late-materialization membership row
-- filters into the provider in both serial and parallel execution, bypasses
-- narrow key-only probes directly beneath the join, bounds the probe by the
-- join's inequality conditions, and skips opening probe data files altogether
-- when the runtime build input is empty.
-- ============================================================================

ANALYZE many_files;
ANALYZE one_row;

SET max_parallel_workers_per_gather = 0;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*), sum(l.id)
FROM many_files AS l
JOIN one_row AS s USING (key)
$$, analyze_plan => true, verbose_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|Table Scan on|Actual Input Rows:|Data Files Pruned:|ExternalTableScanExec:|(dynamic_filter_(input|output)_rows|row_filter_rows_(evaluated|pruned)):';

SET max_parallel_workers_per_gather = 2;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*), sum(l.id)
FROM many_files AS l
JOIN one_row AS s USING (key)
$$, analyze_plan => true, verbose_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|Table Scan on|Actual Input Rows:|ParallelTableScanExec:|(dynamic_filter_(input|output)_rows|row_filter_rows_(evaluated|pruned)):';

SELECT count(*) AS rows, sum(l.id) AS id_sum
FROM many_files AS l
JOIN one_row AS s USING (key);

-- A build side with a key gap ({0, 2}) bounds probe files to [0, 2] and leaves
-- key = 1 rows for the provider's membership row filter. Projecting l.id and
-- l.amount runs that row filter inside the provider (pruning 9 of 25 rows with
-- zero outer residual filtering and returning Decimal payload values);
-- projecting only l.key directly beneath HashJoinExec bypasses redundant
-- provider probing without fabricating row-filter counts.
CREATE TABLE two_keys (key integer) USING iceberg;
INSERT INTO two_keys VALUES (0), (2);
ANALYZE two_keys;

SET max_parallel_workers_per_gather = 0;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*), sum(l.id), sum(l.amount)
FROM many_files AS l
JOIN two_keys AS s USING (key)
$$, analyze_plan => true, verbose_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|Table Scan on|Actual Input Rows:|Data Files Pruned:|ExternalTableScanExec:|(dynamic_filter_(input|output)_rows|row_filter_rows_(evaluated|pruned)):';

SET max_parallel_workers_per_gather = 2;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*), sum(l.id), sum(l.amount)
FROM many_files AS l
JOIN two_keys AS s USING (key)
$$, analyze_plan => true, verbose_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|Table Scan on|Actual Input Rows:|ParallelTableScanExec:|(dynamic_filter_(input|output)_rows|row_filter_rows_(evaluated|pruned)):';

SELECT count(*) AS rows, sum(l.id) AS id_sum, sum(l.amount) AS amount_sum
FROM many_files AS l
JOIN two_keys AS s USING (key);

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT l.key, count(*)
FROM many_files AS l
JOIN two_keys AS s USING (key)
GROUP BY l.key
ORDER BY l.key
$$, analyze_plan => true, verbose_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|Table Scan on|Actual Input Rows:|ParallelTableScanExec:|(dynamic_filter_(input|output)_rows|row_filter_rows_(evaluated|pruned)):';

SELECT l.key, count(*) AS rows
FROM many_files AS l
JOIN two_keys AS s USING (key)
GROUP BY l.key
ORDER BY l.key;

DROP TABLE two_keys;

-- An inequality between the two sides bounds the scan by the smallest or largest
-- build value. The bands of keys 1 and 2 together leave ids 5 to 21 to read, and
-- those of key 0 are pruned by the key; key 3 has no band.
CREATE TABLE bands (
    key integer,
    low_id integer,
    high_id integer,
    low_amount numeric(15,2),
    high_amount numeric(15,2)
) USING iceberg;
INSERT INTO bands VALUES
    (1, 5, 13, 5.50, 13.50),
    (2, 10, 22, 10.50, 22.50),
    (3, NULL, NULL, NULL, NULL);
ANALYZE bands;

SET max_parallel_workers_per_gather = 0;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT m.key, m.id
FROM many_files AS m
JOIN bands AS b ON b.key = m.key AND m.id >= b.low_id AND m.id < b.high_id
ORDER BY m.key, m.id
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Table Scan on|Actual Input Rows:|Data Files Pruned:|ProbeBoundExec:';

SET max_parallel_workers_per_gather = 2;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT m.key, m.id
FROM many_files AS m
JOIN bands AS b ON b.key = m.key AND m.id >= b.low_id AND m.id < b.high_id
ORDER BY m.key, m.id
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Table Scan on|Actual Input Rows:|ProbeBoundExec:';

SELECT m.key, m.id
FROM many_files AS m
JOIN bands AS b ON b.key = m.key AND m.id >= b.low_id AND m.id < b.high_id
ORDER BY m.key, m.id;

-- The same with the build column written first, the other two comparisons, and
-- numeric values: the amounts are 0.50 above the ids, so ids 6 to 22 are read.
SET max_parallel_workers_per_gather = 0;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT m.key, m.amount
FROM many_files AS m
JOIN bands AS b
  ON b.key = m.key AND b.low_amount < m.amount AND b.high_amount >= m.amount
ORDER BY m.key, m.id
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Table Scan on|Actual Input Rows:|Data Files Pruned:|ProbeBoundExec:';

SELECT m.key, m.amount
FROM many_files AS m
JOIN bands AS b
  ON b.key = m.key AND b.low_amount < m.amount AND b.high_amount >= m.amount
ORDER BY m.key, m.id;

-- A build side without any value to compare with reads no probe row.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*) AS rows
FROM many_files AS m
JOIN bands AS b ON b.key = m.key AND m.id < b.high_id
WHERE b.high_id IS NULL
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Table Scan on|Actual Input Rows:|Data Files Pruned:|ProbeBoundExec:';

SELECT count(*) AS rows
FROM many_files AS m
JOIN bands AS b ON b.key = m.key AND m.id < b.high_id
WHERE b.high_id IS NULL;

-- A LEFT JOIN that builds its preserved side still bounds the other one. One
-- that probes with its preserved side returns every row of it, unbounded.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT b.key, m.id
FROM bands AS b
LEFT JOIN many_files AS m ON m.key = b.key AND m.id < b.high_id
ORDER BY b.key, m.id
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Table Scan on|Actual Input Rows:|Data Files Pruned:|ProbeBoundExec:';

SELECT b.key, m.id
FROM bands AS b
LEFT JOIN many_files AS m ON m.key = b.key AND m.id < b.high_id
ORDER BY b.key, m.id;

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*) AS rows, count(b.key) AS matched
FROM many_files AS m
LEFT JOIN bands AS b ON b.key = m.key AND m.id < b.high_id
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Table Scan on|Actual Input Rows:|Data Files Pruned:|ProbeBoundExec:';

SELECT count(*) AS rows, count(b.key) AS matched
FROM many_files AS m
LEFT JOIN bands AS b ON b.key = m.key AND m.id < b.high_id;

-- In parallel, a join that returns unmatched build rows cannot share its build
-- between workers, so it partitions both sides. The bound stays with the join,
-- above the shuffle of the scan's rows. How many rows the scan reads depends on
-- when the bound reaches it.
SET max_parallel_workers_per_gather = 2;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT b.key, m.id
FROM bands AS b
LEFT JOIN many_files AS m ON m.key = b.key AND m.id < b.high_id
ORDER BY b.key, m.id
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|HashJoinExec:|ProbeBoundExec:|NetworkShuffleExec|Table Scan on';

SELECT b.key, m.id
FROM bands AS b
LEFT JOIN many_files AS m ON m.key = b.key AND m.id < b.high_id
ORDER BY b.key, m.id;

DROP TABLE bands;

-- A hash join gives the probe side's scan one bit per key of the range its
-- build keys span, and the membership row filter tests that bit. The facts
-- repeat 3000 keys, -1500 to 1499, and NULL; the build side holds every fourth
-- key from -1000 to 996, and NULL. key_i8 is a thousand times the key:
-- DataFusion joins key_i4, which fills a quarter of its range, by an array
-- indexed by key, and key_i8, whose 501 rows span two million keys, by a hash
-- table. The bits of both come from the keys the join read, which are fewer
-- than the keys of either range.
CREATE TABLE range_facts (
    id integer,
    key_i4 integer,
    key_i8 bigint
) USING iceberg;
CREATE TABLE range_dim (
    key_i4 integer,
    key_i8 bigint
) USING iceberg;
INSERT INTO range_facts
SELECT g, k, 1000 * k
FROM generate_series(0, 29999) AS g,
     LATERAL (SELECT CASE WHEN g % 7 <> 0 THEN g % 3000 - 1500 END) AS key(k);
INSERT INTO range_dim
SELECT k, 1000 * k
FROM generate_series(-1000, 996, 4) AS k
UNION ALL
SELECT NULL, NULL;
ANALYZE range_facts;
ANALYZE range_dim;

SET max_parallel_workers_per_gather = 0;
SET lagodb.query_batch_rows = 256;

-- How many rows the filter reads depends on where the Parquet reader places
-- it, so only that it prunes is shown.
SELECT 'key_i4' AS key_type,
       max(substring(ln FROM 'array_map_created_count: (\d+)')) AS array_maps,
       bool_or(ln ~ 'row_filter_rows_pruned: [1-9]') AS row_filter_pruned,
       max(substring(ln FROM 'build_key_bitmaps: (\d+)')) AS build_key_bitmaps
FROM pg_temp.explain_text($$
SELECT count(*), sum(f.id)
FROM range_facts AS f JOIN range_dim AS d ON d.key_i4 = f.key_i4
$$, analyze_plan => true, verbose_plan => true) AS ln
UNION ALL
SELECT 'key_i8' AS key_type,
       max(substring(ln FROM 'array_map_created_count: (\d+)')) AS array_maps,
       bool_or(ln ~ 'row_filter_rows_pruned: [1-9]') AS row_filter_pruned,
       max(substring(ln FROM 'build_key_bitmaps: (\d+)')) AS build_key_bitmaps
FROM pg_temp.explain_text($$
SELECT count(*), sum(f.id)
FROM range_facts AS f JOIN range_dim AS d ON d.key_i8 = f.key_i8
$$, analyze_plan => true, verbose_plan => true) AS ln
ORDER BY 1;
SELECT 'key_i4' AS key_type, count(*) AS row_count, sum(f.id) AS id_sum
FROM range_facts AS f JOIN range_dim AS d ON d.key_i4 = f.key_i4
UNION ALL
SELECT 'key_i8' AS key_type, count(*) AS row_count, sum(f.id) AS id_sum
FROM range_facts AS f JOIN range_dim AS d ON d.key_i8 = f.key_i8
ORDER BY 1;

-- DataFusion filters by a list of a build side this small. The scan sets the
-- bits itself once it has tested as many rows as the list's keys span.
SELECT bool_or(ln ~ 'row_filter_rows_pruned: [1-9]') AS row_filter_pruned,
       max(substring(ln FROM 'build_key_bitmaps: (\d+)')) AS build_key_bitmaps
FROM pg_temp.explain_text($$
SELECT count(*), sum(f.id)
FROM range_facts AS f JOIN range_dim AS d ON d.key_i4 = f.key_i4
WHERE d.key_i4 < -600
$$, analyze_plan => true, verbose_plan => true) AS ln;
SELECT count(*) AS row_count, sum(f.id) AS id_sum
FROM range_facts AS f JOIN range_dim AS d ON d.key_i4 = f.key_i4
WHERE d.key_i4 < -600;
SELECT count(*) AS row_count, sum(g) AS id_sum
FROM generate_series(0, 29999) AS g
WHERE g % 7 <> 0
  AND g % 3000 - 1500 BETWEEN -1000 AND -601
  AND g % 4 = 0;

-- A split target below the size of the facts' one file gives the parallel run
-- several scan tasks. A worker's scan filters the rows by its own build side.
-- How many scans get to make a bitmap depends on which worker reads what.
ALTER TABLE range_facts SET (
    "read.split.target-size" = 16384,
    "read.split.open-file-cost" = 0
);
SET max_parallel_workers_per_gather = 2;
SELECT max(substring(ln FROM 'Execution Mode: (\w+)')) AS execution_mode,
       max(substring(ln FROM 'Launched Workers: (\d+)')) AS launched_workers,
       bool_or(ln ~ 'row_filter_rows_pruned: [1-9]') AS row_filter_pruned,
       bool_or(ln ~ 'build_key_bitmaps: [1-9]') AS build_key_bitmap
FROM pg_temp.explain_text($$
SELECT count(*), sum(f.id)
FROM range_facts AS f JOIN range_dim AS d ON d.key_i8 = f.key_i8
$$, analyze_plan => true, verbose_plan => true) AS ln;
SELECT 'key_i4' AS key_type, count(*) AS row_count, sum(f.id) AS id_sum
FROM range_facts AS f JOIN range_dim AS d ON d.key_i4 = f.key_i4
UNION ALL
SELECT 'key_i8' AS key_type, count(*) AS row_count, sum(f.id) AS id_sum
FROM range_facts AS f JOIN range_dim AS d ON d.key_i8 = f.key_i8
ORDER BY 1;

-- The same rows by formula.
SELECT count(*) AS row_count, sum(g) AS id_sum
FROM generate_series(0, 29999) AS g
WHERE g % 7 <> 0
  AND g % 3000 - 1500 BETWEEN -1000 AND 996
  AND g % 4 = 0;

-- A join key computed from the column is evaluated only for keys rows hold:
-- the build side spans 0, which no fact row selected here has.
CREATE TABLE divisor_facts (id integer, key integer) USING iceberg;
CREATE TABLE divisor_dim (key integer, quotient integer) USING iceberg;
INSERT INTO divisor_facts
SELECT g, CASE WHEN g % 200 = 100 THEN 1 ELSE g % 200 - 100 END
FROM generate_series(1, 20000) AS g;
INSERT INTO divisor_dim
SELECT k, 1000 / k FROM generate_series(-90, 90, 4) AS k;
ANALYZE divisor_facts;
ANALYZE divisor_dim;

SET max_parallel_workers_per_gather = 0;
SELECT count(*) AS row_count, sum(f.id) AS id_sum
FROM divisor_facts AS f
JOIN divisor_dim AS d ON d.key = f.key AND d.quotient = 1000 / f.key;
SET max_parallel_workers_per_gather = 2;
SET lagodb.query_batch_rows = 2;

DROP TABLE divisor_facts;
DROP TABLE divisor_dim;
DROP TABLE range_facts;
DROP TABLE range_dim;

-- Single-file multi-row table with a partial static filter and non-filter
-- numeric payloads exercises compact Decimal32/Decimal64 decoding and
-- Decimal128 widening after pre-transform filtering.
CREATE TABLE compact_decimals (
    id integer,
    d32 numeric(9, 2),
    d64 numeric(15, 2)
) USING iceberg;
INSERT INTO compact_decimals
SELECT g,
       (CASE WHEN g = 8 THEN NULL ELSE g + 0.25 END)::numeric(9, 2),
       (CASE WHEN g = 8 THEN NULL ELSE g * 1000000000::bigint + 0.50 END)::numeric(15, 2)
FROM generate_series(1, 10) AS g;
SELECT count(*) AS rows, sum(d32) AS sum_d32, sum(d64) AS sum_d64
FROM compact_decimals
WHERE id > 5;
DROP TABLE compact_decimals;

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*), sum(l.id)
FROM many_files AS l
JOIN one_row AS s ON l.key = s.key
WHERE s.id % 2 = 0
$$, analyze_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|Table Scan on|Actual Input (Batches|Rows):|Scan Tasks:';

SELECT count(*) AS rows
FROM many_files AS l
JOIN one_row AS s ON l.key = s.key
WHERE s.id % 2 = 0;

-- ============================================================================
-- Scan filter negotiation: each scan operator shows how its provider takes
-- the scan's filters, pushed_exact ones evaluated completely and
-- pushed_conservative ones as a safe superset that DataFusion evaluates
-- again. The parallel scan sends the same text to its workers, so every
-- instance reports it.
-- ============================================================================

-- PostgreSQL restriction conjuncts. A conjunct lowered only in part shows
-- just the part the provider received. No conjunct prunes a file, so both
-- source work groups remain for the parallel run.
SET max_parallel_workers_per_gather = 0;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT key, count(*)
FROM many_files
WHERE id >= 1 AND ((key >= 1 AND label LIKE '%-12') OR key <= 0)
GROUP BY key
$$, analyze_plan => true, verbose_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|TableScanExec:';

SET max_parallel_workers_per_gather = 2;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT key, count(*)
FROM many_files
WHERE id >= 1 AND ((key >= 1 AND label LIKE '%-12') OR key <= 0)
GROUP BY key
$$, analyze_plan => true, verbose_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|TableScanExec:';

SELECT key, count(*) AS rows
FROM many_files
WHERE id >= 1 AND ((key >= 1 AND label LIKE '%-12') OR key <= 0)
GROUP BY key
ORDER BY key;

-- The provider takes key = 1 OR value = 20 for the second conjunct, a superset
-- equal to the first one, which it applies exactly. A conjunct lowered only in
-- part is never absorbed, so the Filter keeps the LIKE.
SET max_parallel_workers_per_gather = 0;
SELECT count(*) AS rows
FROM many_files
WHERE (key = 1 OR value = 20)
  AND ((key = 1 AND label LIKE '%-5') OR value = 20);

-- A filter push_down_filter offers stays in TableScan.filters, where later
-- simplification may rewrite it, so the provider takes it only inexactly.
-- PostgreSQL extracts label = ANY (...) OR label = ANY (...) from the join's
-- OR; DataFusion expands each short list into equalities, then merges all
-- four into one IN list, which the scan skips and the Filter above evaluates.
SELECT count(*) AS rows, sum(l.id) AS id_sum
FROM many_files AS l
JOIN one_file AS r ON l.key = r.key
WHERE (l.label IN ('label-1', 'label-2') AND r.value > 0)
   OR (l.label IN ('label-3', 'label-4') AND r.value > 1500);

-- Integer equalities merge into an IN list DataFusion never expands, here a
-- copy of the extracted id = 1 OR id = 2 the scan already applies exactly.
SELECT count(*) AS rows, sum(l.id) AS id_sum
FROM many_files AS l
JOIN one_file AS r ON l.key = r.key
WHERE (l.id = 1 AND r.value > 0) OR (l.id = 2 AND r.value > 1500);

-- Three labels expand back into equalities after the merge. The scan applies
-- that offered filter exactly and absorbs the copy DataFusion kept above it,
-- so no FilterExec remains.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*), sum(l.id)
FROM many_files AS l
JOIN one_file AS r ON l.key = r.key
WHERE (l.label IN ('label-1', 'label-2') AND r.value > 0)
   OR (l.label = 'label-3' AND r.value > 1500)
$$, analyze_plan => true, verbose_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|FilterExec:|TableScanExec:';

SELECT count(*) AS rows, sum(l.id) AS id_sum
FROM many_files AS l
JOIN one_file AS r ON l.key = r.key
WHERE (l.label IN ('label-1', 'label-2') AND r.value > 0)
   OR (l.label = 'label-3' AND r.value > 1500);

-- DataFusion derives key <= 3 for the nullable side from the ON clause and
-- offers it to that scan. It prunes no file, so the run stays parallel, and
-- the parallel scan absorbs the derived filter by matching it against the
-- predicates its tasks were planned with.
SET max_parallel_workers_per_gather = 2;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*), count(l.id), sum(l.id)
FROM one_file AS r
LEFT JOIN many_files AS l ON l.key = r.key AND r.key <= 3
$$, analyze_plan => true, verbose_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|FilterExec:|TableScanExec:';

SELECT count(*) AS rows, count(l.id) AS matched, sum(l.id) AS id_sum
FROM one_file AS r
LEFT JOIN many_files AS l ON l.key = r.key AND r.key <= 3;

-- ============================================================================
-- Limits on a rank: each worker keeps the best rows of its partitions by an
-- operator it decodes from the physical codec. The planner chooses it by the
-- statistics of many_files gathered above.
-- ============================================================================

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT key, id, ranked
FROM (
    SELECT key, id, rank() OVER (PARTITION BY key ORDER BY id % 3, id DESC) AS ranked
    FROM many_files
) AS w
WHERE ranked <= 2
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Launched Workers:|Details: PartitionedTopKExec';

SELECT key, id, ranked
FROM (
    SELECT key, id, rank() OVER (PARTITION BY key ORDER BY id % 3, id DESC) AS ranked
    FROM many_files
) AS w
WHERE ranked <= 2
ORDER BY key, ranked;

-- ============================================================================
-- Aggregation below a join: the first stage is a partial aggregate each
-- partition of many_files runs on its own, so one key leaves it in several
-- rows, which the aggregation above the join combines. Each key of one_file
-- has several rows, so the join repeats those partial results.
-- ============================================================================

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT r.value > 1500 AS large, sum(l.id) AS id_sum, count(l.value) AS n,
       avg(l.value) AS avg_value, max(l.amount) AS high
FROM many_files AS l
JOIN one_file AS r ON r.key = l.key
GROUP BY 1
ORDER BY 1
$$, analyze_plan => true, verbose_plan => true, mask_local_memory => true) AS ln
WHERE ln ~ 'Execution Mode:|AggregateExec: mode=';

SELECT r.value > 1500 AS large, sum(l.id) AS id_sum, count(l.value) AS n,
       avg(l.value) AS avg_value, max(l.amount) AS high
FROM many_files AS l
JOIN one_file AS r ON r.key = l.key
GROUP BY 1
ORDER BY 1;

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET max_parallel_workers_per_gather;
RESET lagodb.query_offload_parallel_min_scan_rows;
RESET lagodb.query_batch_rows;
RESET lagodb.query_offload_mode;
RESET lagodb.customscan_mode;
RESET search_path;
DROP FUNCTION pg_temp.explain_text(text, boolean, boolean, boolean, boolean, boolean);
DROP SCHEMA query_offload_parallel CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
