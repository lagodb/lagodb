--
-- QUERY_OFFLOAD_SPILL
--
-- Memory budgets, disk spilling to PostgreSQL temporary files, and verified
-- non-spilling overdrafts for query-offload operators on managed Iceberg
-- tables: external Sort and TopK admission, decorrelated subquery build
-- sizing, serial and parallel adaptive hash joins (hybrid hash bucket groups,
-- bucket resplitting, hot-key sort-merge fallback, CollectLeft broadcast
-- overflow, runtime bounds of builds that overflow, and batched-hash toggle),
-- admission and overdraft of hash join builds close to hash_mem, materialized
-- CTE spilling, grouped and ungrouped aggregates, long string group and sort
-- keys, cross joins, limits on a window's rank, lagodb.query_offload_spill,
-- and temp_file_limit enforcement with session recovery.
--
-- Scope vs. sibling regression suites:
--   * query_offload_spill.sql covers work_mem/hash_mem spilling, overdrafts,
--     and temp_file_limit behavior on managed Iceberg tables in both serial
--     and parallel execution.
--   * query_offload_joins.sql, query_offload_aggregates.sql,
--     query_offload_ctes.sql, and query_offload_setops.sql cover in-memory
--     join, aggregate, CTE, and set-operation semantics.
--   * query_offload_parallel.sql covers parallel admission, worker codec
--     reconstruction, and scan-filter negotiation without memory pressure.
--   * query_offload_foreign_tables.sql covers query offload on foreign
--     Iceberg tables.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA query_offload_spill;
SET search_path = query_offload_spill, public;

CREATE TABLE fact (
    id integer,
    key integer,
    payload text
) USING iceberg;

CREATE TABLE dim (
    key integer,
    label text
) USING iceberg;

CREATE TABLE skew (
    key integer,
    note text
) USING iceberg;

CREATE TABLE resplit (
    key integer,
    payload text
) USING iceberg;

CREATE TABLE coded (
    id integer,
    a text COLLATE "C",
    b text COLLATE "C",
    c text COLLATE "C",
    d text COLLATE "C"
) USING iceberg;

-- Thirty-three separately written data files form multiple source work groups,
-- so the same table also drives the parallel spill cases. \gexec keeps each
-- INSERT in its own statement/file boundary.
\set ECHO none
SELECT format(
    'INSERT INTO fact '
    'SELECT g, g %% 20000, repeat(''x'', 40) || g '
    'FROM generate_series(%s, %s) AS g',
    part * 1200 + 1, (part + 1) * 1200)
FROM generate_series(0, 32) AS part
\gexec
\set ECHO all

-- Keys 20000 and up have no fact rows.
INSERT INTO dim
SELECT g, 'dim-' || g
FROM generate_series(0, 24999) AS g;

-- One hot key, then ten rows whose key is NULL.
INSERT INTO skew
SELECT CASE WHEN g <= 12000 THEN 7 END,
       CASE WHEN g % 2 = 0 THEN 'even' ELSE 'odd' END
FROM generate_series(1, 12010) AS g;

-- 256 keys of one 42496-byte row each. At a 128kB hash_mem one key's row
-- fits a hash table and two keys' rows do not.
INSERT INTO resplit
SELECT g, repeat(md5(g::text), 1328)
FROM generate_series(1, 256) AS g;

-- Each text column has 36 values of 256 bytes, a dictionary of 9kB that all rows
-- of a batch share. Rows of one a have two values of b, those of one a and b two
-- values of c, and those of one a, b and c two values of d.
INSERT INTO coded
SELECT g,
       repeat(md5('a' || g % 36), 8),
       repeat(md5('b' || (g + g / 36 % 2) % 36), 8),
       repeat(md5('c' || (g + g / 72 % 2) % 36), 8),
       repeat(md5('d' || (g + g / 144 % 2) % 36), 8)
FROM generate_series(1, 12000) AS g;

-- Populate stable row and width statistics so build/probe selection,
-- decorrelated group estimates, and parallel Partitioned vs. CollectLeft
-- choices do not depend on autovacuum timing.
ANALYZE fact;
ANALYZE dim;
ANALYZE skew;
ANALYZE resplit;
ANALYZE coded;

\i include/explain_text.sql

SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_mode = 'force';
SET work_mem = '64kB';

-- ============================================================================
-- Sort and TopK admission, long string sort keys, and decorrelated subquery
-- build sizing.
-- ============================================================================

-- A Sort whose input batch alone exceeds its share spills runs instead of
-- failing. The ORDER BY Sort sits above the offloaded join.
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "SortExec"
                   && exists(@.Plans.** ? (@."Node Type" == "AdaptiveHashJoinExec")))')
           AS sort_over_join,
       jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "SortExec"
                   && exists(@.Plans.** ? (@."Node Type" == "AdaptiveHashJoinExec"))
                   && @."Metric: spill_count" > 0)')
           AS sort_spilled
FROM pg_temp.explain_json($$
SELECT f.id, f.key, f.payload
FROM fact AS f
JOIN dim AS d ON d.key = f.key
ORDER BY f.key DESC, f.id
OFFSET 39595
$$) AS document(plan);

SELECT f.id, f.key, f.payload
FROM fact AS f
JOIN dim AS d ON d.key = f.key
ORDER BY f.key DESC, f.id
OFFSET 39595;

-- Four long string sort keys that repeat. The keys of one batch of rows take
-- more than work_mem, their distinct strings only 36kB, so the sort must count
-- the strings of every row, serially and in every worker.
SET work_mem = '4MB';
SELECT plan #>> '{0,Plan,Execution Mode}' AS execution_mode,
       jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "SortExec"
                   && @."Metric: spill_count" > 0)')
           AS sort_spilled
FROM pg_temp.explain_json($$
SELECT f.id, c.a,
       row_number() OVER (PARTITION BY c.a ORDER BY c.b DESC, c.c, c.d, f.id) AS position
FROM fact AS f
JOIN coded AS c ON c.id = f.key
$$) AS document(plan);

CREATE TEMP TABLE spill_result AS
SELECT f.id, c.a,
       row_number() OVER (PARTITION BY c.a ORDER BY c.b DESC, c.c, c.d, f.id) AS position
FROM fact AS f
JOIN coded AS c ON c.id = f.key;

SET lagodb.query_offload_parallel_min_scan_rows = 0;
SET max_parallel_workers_per_gather = 2;
SELECT plan #>> '{0,Plan,Execution Mode}' AS execution_mode,
       jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "SortExec"
                   && @."Metric: spill_count" > 0)')
           AS sort_spilled
FROM pg_temp.explain_json($$
SELECT f.id, c.a,
       row_number() OVER (PARTITION BY c.a ORDER BY c.b DESC, c.c, c.d, f.id) AS position
FROM fact AS f
JOIN coded AS c ON c.id = f.key
$$) AS document(plan);

CREATE TEMP TABLE parallel_result AS
SELECT f.id, c.a,
       row_number() OVER (PARTITION BY c.a ORDER BY c.b DESC, c.c, c.d, f.id) AS position
FROM fact AS f
JOIN coded AS c ON c.id = f.key;
RESET max_parallel_workers_per_gather;
RESET lagodb.query_offload_parallel_min_scan_rows;
SET work_mem = '64kB';

WITH expected(id, a, "position") AS (
    SELECT g, repeat(md5('a' || key % 36), 8),
           row_number() OVER (
               PARTITION BY key % 36
               ORDER BY md5('b' || (key + key / 36 % 2) % 36) COLLATE "C" DESC,
                        md5('c' || (key + key / 72 % 2) % 36) COLLATE "C",
                        md5('d' || (key + key / 144 % 2) % 36) COLLATE "C",
                        g)
    FROM generate_series(1, 39600) AS g, LATERAL (SELECT g % 20000 AS key) AS k
    WHERE key BETWEEN 1 AND 12000
)
SELECT 'serial extra' AS kind, * FROM (TABLE spill_result EXCEPT ALL TABLE expected) AS e
UNION ALL
SELECT 'serial missing' AS kind, * FROM (TABLE expected EXCEPT ALL TABLE spill_result) AS m
UNION ALL
SELECT 'parallel extra' AS kind, * FROM (TABLE parallel_result EXCEPT ALL TABLE expected) AS e
UNION ALL
SELECT 'parallel missing' AS kind, * FROM (TABLE expected EXCEPT ALL TABLE parallel_result) AS m
ORDER BY 1, 2;
SELECT (SELECT count(*) FROM spill_result) AS serial_rows,
       (SELECT count(*) FROM parallel_result) AS parallel_rows;
DROP TABLE spill_result;
DROP TABLE parallel_result;

-- A bounded ORDER BY ... LIMIT runs as TopK, which cannot spill; it
-- overdrafts work_mem without starving the spilling hash join below it.
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "SortExec(TopK)"
                   && @."Details" like_regex "TopK.*fetch=3000")')
           AS topk_admitted
FROM pg_temp.explain_json($$
SELECT f.id, f.key, f.payload
FROM fact AS f
JOIN dim AS d ON d.key = f.key
ORDER BY f.key DESC, f.id
LIMIT 5 OFFSET 2995
$$) AS document(plan);

SELECT f.id, f.key, f.payload
FROM fact AS f
JOIN dim AS d ON d.key = f.key
ORDER BY f.key DESC, f.id
LIMIT 5 OFFSET 2995;

-- A correlated scalar aggregate subquery estimates its groups from the
-- decorrelated relation's rows (39600 -> 20000 groups) rather than the
-- correlated per-outer-row rows (2), keeping the 10-row outer side as the
-- build input so the join fits in memory without spilling.
SELECT jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: fallback_partitions"')
           AS fallback_partitions,
       jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec").Plans[*] ? (@."Node Type" == "HashJoinExec")."Metric: build_input_rows"')
           AS build_input_rows
FROM pg_temp.explain_json($$
SELECT d.key
FROM dim AS d
WHERE d.key >= 19595 AND d.key < 19605
  AND d.key < (
      SELECT max(f.id)
      FROM fact AS f
      WHERE f.key = d.key
  )
ORDER BY d.key
$$) AS document(plan);

SELECT d.key
FROM dim AS d
WHERE d.key >= 19595 AND d.key < 19605
  AND d.key < (
      SELECT max(f.id)
      FROM fact AS f
      WHERE f.key = d.key
  )
ORDER BY d.key;

-- ============================================================================
-- Serial hash join spilling: hybrid hash, semi/anti/mark/NOT IN, skew and
-- bucket resplitting.
-- ============================================================================

-- A hash join whose build side exceeds hash_mem continues as a hybrid hash
-- join: both inputs are split into spilled bucket runs and joined one group of
-- buckets at a time, keeping the null-extended rows of an outer join.
SELECT jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: fallback_partitions"')
           AS fallback_partitions,
       jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec"
                   && @."Metric: spill_count" > 0)')
           AS spilled,
       jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: sort_merge_fallback_groups"')
           AS sort_merge_groups
FROM pg_temp.explain_json($$
SELECT d.key, d.label, f.id
FROM dim AS d
LEFT JOIN fact AS f ON f.key = d.key
$$) AS document(plan);

CREATE TEMP TABLE spill_result AS
SELECT d.key, d.label, f.id
FROM dim AS d
LEFT JOIN fact AS f ON f.key = d.key;

WITH expected(key, label, id) AS (
    SELECT g % 20000, 'dim-' || (g % 20000), g
    FROM generate_series(1, 39600) AS g
    UNION ALL
    SELECT g, 'dim-' || g, NULL::integer
    FROM generate_series(20000, 24999) AS g
)
SELECT 'extra' AS kind, * FROM (TABLE spill_result EXCEPT ALL TABLE expected) AS e
UNION ALL
SELECT 'missing' AS kind, * FROM (TABLE expected EXCEPT ALL TABLE spill_result) AS m
ORDER BY 1, 2, 4;
SELECT count(*) AS joined_rows FROM spill_result;
DROP TABLE spill_result;

-- dim is stored in key order and overflows before its last key is read. The
-- keys read so far must not bound the ids the scan of fact returns: ids 1 to
-- 19999 equal their key, and all of them match.
SELECT jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "ProbeBoundExec")."Details"')
           AS probe_bound,
       jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: fallback_partitions"')
           AS fallback_partitions
FROM pg_temp.explain_json($$
SELECT count(*), sum(f.id), max(f.id)
FROM fact AS f
JOIN dim AS d ON d.key = f.key AND f.id <= d.key
$$) AS document(plan);

SELECT count(*), sum(f.id), max(f.id)
FROM fact AS f
JOIN dim AS d ON d.key = f.key AND f.id <= d.key;

-- Semi, anti and mark joins over the same overflowing inputs join group by
-- group too.
SELECT count(*), sum(d.key)
FROM dim AS d
WHERE EXISTS (SELECT 1 FROM fact AS f WHERE f.key = d.key);

SELECT count(*), sum(d.key)
FROM dim AS d
WHERE NOT EXISTS (SELECT 1 FROM fact AS f WHERE f.key = d.key);

SELECT count(*), sum(d.key)
FROM dim AS d
WHERE d.key IS NULL OR d.key IN (SELECT f.key FROM fact AS f);

-- NOT IN hashes its subquery, as PostgreSQL's hashed SubPlan does, so the
-- overflowing subquery is the input the join splits.
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "NullSensitiveAntiJoinExec")')
           AS null_sensitive_anti,
       jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "NullSensitiveAntiJoinExec").** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: fallback_partitions"')
           AS fallback_partitions
FROM pg_temp.explain_json($$
SELECT d.key
FROM dim AS d
WHERE d.key NOT IN (SELECT f.key FROM fact AS f)
$$) AS document(plan);

SELECT count(*), sum(d.key)
FROM dim AS d
WHERE d.key NOT IN (SELECT f.key FROM fact AS f);

-- An outer side within work_mem never spills: the groups after the first read
-- its rows from memory, so only the subquery's 39600 rows are written.
SELECT jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: fallback_partitions"')
           AS fallback_partitions,
       jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: spilled_rows"')
           AS spilled_rows
FROM pg_temp.explain_json($$
SELECT d.key
FROM dim AS d
WHERE d.key >= 24900
  AND d.key NOT IN (SELECT f.key FROM fact AS f)
$$) AS document(plan);

SELECT count(*), sum(d.key)
FROM dim AS d
WHERE d.key >= 24900
  AND d.key NOT IN (SELECT f.key FROM fact AS f);

-- x IS NULL OR x NOT IN keeps only the outer rows whose key is NULL when the
-- subquery has a NULL key, and adds them to the unmatched rows when it has none.
SELECT count(*)
FROM skew AS s
WHERE s.key IS NULL
   OR s.key NOT IN (SELECT other.key FROM skew AS other);

SELECT count(*)
FROM skew AS s
WHERE s.key IS NULL
   OR s.key NOT IN (SELECT d.key FROM dim AS d WHERE d.key <> 7);

-- A LIMIT stops reading the join before every group has joined.
SELECT count(*) FROM (
    SELECT f.id
    FROM fact AS f
    JOIN dim AS d ON d.key = f.key
    LIMIT 100
) AS limited;

-- One hot key heavier than hash_mem, which no further split of its bucket
-- separates, joins by sort-merge while the other buckets keep hashing. The
-- FULL JOIN filter and the NULL keys leave rows of both sides unmatched.
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec"
                   && @."Metric: sort_merge_fallback_groups" > 0)')
           AS skew_sort_merged
FROM pg_temp.explain_json($$
SELECT s.key, s.note, d.label
FROM skew AS s
FULL JOIN dim AS d ON d.key = s.key AND s.note = 'even'
$$) AS document(plan);

SELECT count(*) AS joined_rows, count(s.key) AS skew_rows, count(d.key) AS dim_rows
FROM skew AS s
FULL JOIN dim AS d ON d.key = s.key AND s.note = 'even';

-- Two keys whose rows share a bucket only together outgrow hash_mem, so the
-- bucket is split again by the next hash bits and every group still hashes.
-- 256 keys over 4096 buckets leave no bucket with two keys about once in 3000
-- bucket hashes, and a split that leaves two keys together about once in 500;
-- resplit_buckets and sort_merge_fallback_groups tell those apart from a
-- wrong join.
SET work_mem = '128kB';
SET hash_mem_multiplier = 1.0;
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec"
                   && @."Metric: resplit_buckets" > 0)')
           AS resplit,
       jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: sort_merge_fallback_groups"')
           AS sort_merge_groups
FROM pg_temp.explain_json($$
SELECT a.key, length(a.payload) + length(b.payload) AS width
FROM resplit AS a
JOIN resplit AS b ON b.key = a.key
$$) AS document(plan);

CREATE TEMP TABLE spill_result AS
SELECT a.key, length(a.payload) + length(b.payload) AS width
FROM resplit AS a
JOIN resplit AS b ON b.key = a.key;

WITH expected(key, width) AS (
    SELECT g, 84992
    FROM generate_series(1, 256) AS g
)
SELECT 'extra' AS kind, * FROM (TABLE spill_result EXCEPT ALL TABLE expected) AS e
UNION ALL
SELECT 'missing' AS kind, * FROM (TABLE expected EXCEPT ALL TABLE spill_result) AS m
ORDER BY 1, 2;
SELECT count(*) AS joined_rows FROM spill_result;
DROP TABLE spill_result;

RESET hash_mem_multiplier;
SET work_mem = '64kB';

-- With the hybrid join off, the same overflow sorts both inputs into a
-- sort-merge join, NOT IN's included.
SET lagodb.query_offload_batched_hash_join = off;
SELECT jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: fallback_partitions"')
           AS fallback_partitions,
       NOT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec"
                   && exists(@."Metric: sort_merge_fallback_groups"))')
           AS hybrid_disabled
FROM pg_temp.explain_json($$
SELECT d.key, d.label, f.id
FROM dim AS d
LEFT JOIN fact AS f ON f.key = d.key
$$) AS document(plan);

CREATE TEMP TABLE spill_result AS
SELECT d.key, d.label, f.id
FROM dim AS d
LEFT JOIN fact AS f ON f.key = d.key;

WITH expected(key, label, id) AS (
    SELECT g % 20000, 'dim-' || (g % 20000), g
    FROM generate_series(1, 39600) AS g
    UNION ALL
    SELECT g, 'dim-' || g, NULL::integer
    FROM generate_series(20000, 24999) AS g
)
SELECT 'extra' AS kind, * FROM (TABLE spill_result EXCEPT ALL TABLE expected) AS e
UNION ALL
SELECT 'missing' AS kind, * FROM (TABLE expected EXCEPT ALL TABLE spill_result) AS m
ORDER BY 1, 2, 4;
SELECT count(*) AS joined_rows FROM spill_result;
DROP TABLE spill_result;

SELECT count(*), sum(d.key)
FROM dim AS d
WHERE d.key NOT IN (SELECT f.key FROM fact AS f);
RESET lagodb.query_offload_batched_hash_join;

-- ============================================================================
-- Hash join builds close to hash_mem: admission, optional key bitmap, overdraft
-- and an operator that shares the plan's memory.
-- ============================================================================

-- Keys with gaps, so that joins hash them, and one NULL key on each side. A
-- build is admitted by the size of its inputs, their concatenated copy and
-- 17 bytes for each of its 131072 buckets.
CREATE TABLE sparse_dim (key integer, key_f8 float8) USING iceberg;
CREATE TABLE sparse_fact (id integer, key integer, key_f8 float8) USING iceberg;
INSERT INTO sparse_dim
SELECT g * 64, CASE WHEN g = 0 THEN '-0'::float8 ELSE g * 64 END
FROM generate_series(0, 81919) AS g
UNION ALL
SELECT NULL, NULL;
INSERT INTO sparse_fact
SELECT g, g * 32, g * 32 FROM generate_series(0, 199999) AS g
UNION ALL
SELECT 200000, NULL, NULL;
ANALYZE sparse_dim;
ANALYZE sparse_fact;

-- The build takes about 2816kB of 3520kB and joins in memory. A bit per key of
-- the range its keys span takes 640kB, more than is left beside the keys, so
-- the scan makes no bitmap of them and keeps the filter's own test.
SET hash_mem_multiplier = 55;
SELECT jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: fallback_partitions"')
           AS fallback_partitions,
       jsonb_path_query_first(plan, '$.**."Metric: build_key_bitmaps"')
           AS build_key_bitmaps
FROM pg_temp.explain_json($$
SELECT count(*), sum(f.id)
FROM sparse_fact AS f
JOIN sparse_dim AS d ON d.key = f.key
$$) AS document(plan);

SELECT count(*), sum(f.id)
FROM sparse_fact AS f
JOIN sparse_dim AS d ON d.key = f.key;

-- The float keys of the same rows are admitted at about 3456kB. The join then
-- also chains the rows under one hash and copies the keys to rewrite the -0
-- among them; it overdrafts hash_mem for that memory instead of failing.
SELECT jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: fallback_partitions"')
           AS fallback_partitions
FROM pg_temp.explain_json($$
SELECT count(*), sum(f.id)
FROM sparse_fact AS f
JOIN sparse_dim AS d ON d.key_f8 = f.key_f8
$$) AS document(plan);

SELECT count(*), sum(f.id)
FROM sparse_fact AS f
JOIN sparse_dim AS d ON d.key_f8 = f.key_f8;

-- The rows of both joins by formula.
SELECT count(*), sum(g)
FROM generate_series(0, 163839, 2) AS g;

-- INTERSECT joins with equal NULL keys. The NULL of both inputs still matches
-- once the join falls back.
SET hash_mem_multiplier = 40;
SELECT jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: fallback_partitions"')
           AS fallback_partitions
FROM pg_temp.explain_json($$
SELECT count(*) AS rows, count(key) AS keys, sum(key)
FROM (SELECT key FROM sparse_fact INTERSECT SELECT key FROM sparse_dim) AS common
$$) AS document(plan);

SELECT count(*) AS rows, count(key) AS keys, sum(key)
FROM (SELECT key FROM sparse_fact INTERSECT SELECT key FROM sparse_dim) AS common;
SELECT count(*) + 1 AS rows, count(*) AS keys, sum(g)
FROM generate_series(0, 5242816, 64) AS g;

-- The build keys kept for a bitmap take 448kB here while the probe side buffers
-- a CTE of 320kB. They are accounted apart from the memory operators share, so
-- the CTE stays in memory beside a build that nearly fills hash_mem.
CREATE TABLE dense_dim (key integer) USING iceberg;
INSERT INTO dense_dim SELECT g * 6 FROM generate_series(0, 114687) AS g;
ANALYZE dense_dim;
SET hash_mem_multiplier = 57;
SELECT jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: fallback_partitions"')
           AS fallback_partitions,
       jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "SerialCteExec")."Metric: spill_count"')
           AS cte_spill_count
FROM pg_temp.explain_json($$
WITH probe AS MATERIALIZED (
    SELECT id, key FROM sparse_fact WHERE id < 40960
)
SELECT count(*), sum(p.id)
FROM (SELECT id, key FROM probe
      UNION ALL
      SELECT id, key FROM probe
      UNION ALL
      SELECT id, key FROM sparse_fact) AS p
JOIN dense_dim AS d ON d.key = p.key
$$) AS document(plan);

WITH probe AS MATERIALIZED (
    SELECT id, key FROM sparse_fact WHERE id < 40960
)
SELECT count(*), sum(p.id)
FROM (SELECT id, key FROM probe
      UNION ALL
      SELECT id, key FROM probe
      UNION ALL
      SELECT id, key FROM sparse_fact) AS p
JOIN dense_dim AS d ON d.key = p.key;
SELECT 3 * count(*) AS count, 3 * sum(g) AS sum
FROM generate_series(0, 21501, 3) AS g;
DROP TABLE dense_dim;

-- Three references to a materialized CTE read the same 128kB of buffers, and
-- the join concatenates them into three copies. With all three counted the
-- build takes about 2688kB of 2560kB; counted once, about 2432kB.
SET work_mem = '256kB';
SET hash_mem_multiplier = 10;
SELECT jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: fallback_partitions"')
           AS fallback_partitions
FROM pg_temp.explain_json($$
WITH shared AS MATERIALIZED (
    SELECT key FROM sparse_dim WHERE key < 2097152
)
SELECT count(*), sum(f.id)
FROM sparse_fact AS f
JOIN (SELECT key FROM shared
      UNION ALL
      SELECT key FROM shared
      UNION ALL
      SELECT key FROM shared) AS d ON d.key = f.key
$$) AS document(plan);

WITH shared AS MATERIALIZED (
    SELECT key FROM sparse_dim WHERE key < 2097152
)
SELECT count(*), sum(f.id)
FROM sparse_fact AS f
JOIN (SELECT key FROM shared
      UNION ALL
      SELECT key FROM shared
      UNION ALL
      SELECT key FROM shared) AS d ON d.key = f.key;
SELECT 3 * count(*) AS count, 3 * sum(g) AS sum
FROM generate_series(0, 65535, 2) AS g;
RESET hash_mem_multiplier;
SET work_mem = '64kB';
DROP TABLE sparse_dim;
DROP TABLE sparse_fact;

-- ============================================================================
-- Parallel join spilling and distributed join strategies.
-- ============================================================================

-- Parallel execution spills under the same work_mem and merges worker metrics
-- into the reported plan.
SET lagodb.query_offload_parallel_min_scan_rows = 0;
SET max_parallel_workers_per_gather = 2;

SELECT plan #>> '{0,Plan,Execution Mode}' AS execution_mode,
       jsonb_path_exists(plan, '$.** ? (@."Metric: spill_count" > 0)') AS spilled
FROM pg_temp.explain_json($$
SELECT f.key, f.id, d.label
FROM fact AS f
JOIN dim AS d ON d.key = f.key
$$) AS document(plan);

CREATE TEMP TABLE spill_result AS
SELECT f.key, f.id, d.label
FROM fact AS f
JOIN dim AS d ON d.key = f.key;

WITH expected(key, id, label) AS (
    SELECT g % 20000, g, 'dim-' || (g % 20000)
    FROM generate_series(1, 39600) AS g
)
SELECT 'extra' AS kind, * FROM (TABLE spill_result EXCEPT ALL TABLE expected) AS e
UNION ALL
SELECT 'missing' AS kind, * FROM (TABLE expected EXCEPT ALL TABLE spill_result) AS m
ORDER BY 1, 3;
SELECT count(*) AS joined_rows FROM spill_result;
DROP TABLE spill_result;

-- The NOT IN join reads every probe partition as one stream, so no
-- round-robin repartition splits its probe below it.
SELECT plan #>> '{0,Plan,Execution Mode}' AS execution_mode,
       jsonb_path_exists(plan, '$.** ? (@."Node Type" == "NullSensitiveAntiJoinExec")
           .** ? (@."Node Type" == "HashJoinExec")') AS anti_hash_join,
       jsonb_path_exists(plan, '$.** ? (@."Metric: spill_count" > 0)') AS spilled,
       NOT jsonb_path_exists(plan, '$.** ? (@."Node Type" == "NullSensitiveAntiJoinExec")
           .** ? (@."Node Type" == "HashJoinExec").Plans[1]
           .** ? (@."Details" like_regex "RoundRobinBatch")') AS probe_unsplit
FROM pg_temp.explain_json($$
SELECT d.key
FROM dim AS d
WHERE d.key NOT IN (SELECT f.key FROM fact AS f)
$$) AS document(plan);

SELECT count(*), sum(d.key)
FROM dim AS d
WHERE d.key NOT IN (SELECT f.key FROM fact AS f);

-- A skewed Partitioned build overflows the partition holding key 7 while its
-- other partitions fit. Their shared dynamic-filter accumulator must still
-- complete, and the overflowing partition joins through the fallback path. The
-- others hold no key that bounds f.id, and must not bound it without key 7.
SET hash_mem_multiplier = 1.0;
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "HashJoinExec"
                   && @."Details" like_regex "mode=Partitioned")') AS partitioned,
       jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "ProbeBoundExec")."Details"')
           AS probe_bound,
       jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec"
                   && @."Metric: fallback_partitions" > 0)') AS overflowed
FROM pg_temp.explain_json($$
SELECT count(*), count(s.note), count(f.id)
FROM skew AS s
JOIN fact AS f ON f.key = s.key AND f.id >= s.key
$$) AS document(plan);

SELECT count(*) AS joined_rows,
       count(s.note) AS note_rows,
       count(f.id) AS fact_rows
FROM skew AS s
JOIN fact AS f ON f.key = s.key AND f.id >= s.key;
RESET hash_mem_multiplier;

-- Both inputs exceed hash_mem, so the join is Partitioned and its probe scan is
-- across a shuffle boundary. The consumer is attached and the coordinator
-- receives a completed filter update from the remote join stage.
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "HashJoinExec"
                   && @."Details" like_regex "mode=Partitioned")') AS partitioned,
       jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "NetworkShuffleExec")') AS shuffled,
       jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "DistributedLeafExec"
                   && @."Details" like_regex "runtime_filters=1")') AS filter_attached,
       jsonb_path_exists(plan,
           '$.** ? (@."Metric: dynamic_filter_updates_received" > 0)') AS update_received
FROM pg_temp.explain_json($$
SELECT count(*), count(d.label), sum(f.id)
FROM fact AS f
JOIN dim AS d ON d.key = f.key
$$) AS document(plan);

-- PostgreSQL estimates most of dim to pass the filter on key, so the join is
-- Partitioned, but the 800 keys that do fit every partition. The scan is bounded
-- by the largest key of all partitions, 19999, which is also the last match.
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "HashJoinExec"
                   && @."Details" like_regex "mode=Partitioned")') AS partitioned,
       jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "ProbeBoundExec")."Details"')
           AS probe_bound,
       jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: fallback_partitions"')
           AS fallback_partitions
FROM pg_temp.explain_json($$
SELECT count(d.label), sum(f.id), max(f.id)
FROM fact AS f
JOIN dim AS d ON d.key = f.key AND f.id <= d.key
WHERE d.key < 20000 AND d.key % 25 / 24 <> 0
$$) AS document(plan);

SELECT count(d.label), sum(f.id), max(f.id)
FROM fact AS f
JOIN dim AS d ON d.key = f.key AND f.id <= d.key
WHERE d.key < 20000 AND d.key % 25 / 24 <> 0;

-- Once hash_mem fits dim, its join with fact switches to broadcast CollectLeft.
SET work_mem = '4MB';
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "HashJoinExec"
                   && @."Details" like_regex "mode=CollectLeft")') AS collect_left,
       jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "NetworkBroadcastExec")') AS broadcast,
       jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec")."Metric: fallback_partitions"')
           AS fallback_partitions
FROM pg_temp.explain_json($$
SELECT count(*), count(d.label), sum(f.id)
FROM fact AS f
JOIN dim AS d ON d.key = f.key
$$) AS document(plan);

SET work_mem = '64kB';
-- When an underestimated build side chooses broadcast CollectLeft and outgrows
-- hash_mem at run time, AdaptiveHashJoinExec spills it once and completes
-- without starving sibling spillers.
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "HashJoinExec"
                   && @."Details" like_regex "mode=CollectLeft")') AS collect_left,
       jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "NetworkBroadcastExec")') AS broadcast,
       jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec"
                   && @."Metric: fallback_partitions" > 0)') AS overflowed,
       jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AdaptiveHashJoinExec"
                   && @."Metric: spill_count" > 0)') AS spilled
FROM pg_temp.explain_json($$
SELECT count(*), count(d.label), sum(f.id)
FROM fact AS f
JOIN dim AS d ON d.key = f.key
WHERE d.key % 1 = 0
$$) AS document(plan);

SELECT count(*), count(d.label), sum(f.id)
FROM fact AS f
JOIN dim AS d ON d.key = f.key
WHERE d.key % 1 = 0;

RESET max_parallel_workers_per_gather;
RESET lagodb.query_offload_parallel_min_scan_rows;

-- ============================================================================
-- Materialized CTE spilling.
-- ============================================================================

-- A materialized CTE read more than once buffers its body past work_mem into
-- PostgreSQL temporary files and replays those runs for each consumer scan.
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "SerialCteExec"
                   && @."Metric: spill_count" > 0)')
           AS cte_spilled
FROM pg_temp.explain_json($$
WITH wide AS MATERIALIZED (
    SELECT key, label FROM dim
)
SELECT a.key AS low_key,
       b.key AS high_key,
       a.label AS low_label,
       b.label AS high_label
FROM wide AS a
JOIN wide AS b ON b.key = a.key + 24500
WHERE a.key < 500
$$) AS document(plan);

CREATE TEMP TABLE spill_result AS
WITH wide AS MATERIALIZED (
    SELECT key, label FROM dim
)
SELECT a.key AS low_key,
       b.key AS high_key,
       a.label AS low_label,
       b.label AS high_label
FROM wide AS a
JOIN wide AS b ON b.key = a.key + 24500
WHERE a.key < 500;

WITH expected(low_key, high_key, low_label, high_label) AS (
    SELECT g, g + 24500, 'dim-' || g, 'dim-' || (g + 24500)
    FROM generate_series(0, 499) AS g
)
SELECT 'extra' AS kind, * FROM (TABLE spill_result EXCEPT ALL TABLE expected) AS e
UNION ALL
SELECT 'missing' AS kind, * FROM (TABLE expected EXCEPT ALL TABLE spill_result) AS m
ORDER BY 1, 2;
SELECT count(*) AS matched_rows FROM spill_result;
DROP TABLE spill_result;

-- The replay reserves room for one row of 42496 bytes for each of the four
-- references. That is more than the plan's memory, and a row cannot be cut, so
-- the replay exceeds work_mem.
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "SerialCteExec"
                   && @."Metric: spill_count" > 0)')
           AS cte_spilled
FROM pg_temp.explain_json($$
WITH wide AS MATERIALIZED (
    SELECT payload FROM resplit WHERE key <= 8
)
SELECT count(*), sum(length(payload))
FROM (SELECT payload FROM wide
      UNION ALL
      SELECT payload FROM wide
      UNION ALL
      SELECT payload FROM wide
      UNION ALL
      SELECT payload FROM wide) AS replayed
$$) AS document(plan);

WITH wide AS MATERIALIZED (
    SELECT payload FROM resplit WHERE key <= 8
)
SELECT count(*), sum(length(payload))
FROM (SELECT payload FROM wide
      UNION ALL
      SELECT payload FROM wide
      UNION ALL
      SELECT payload FROM wide
      UNION ALL
      SELECT payload FROM wide) AS replayed;

-- The four dictionaries together exceed the 32kB a spilled batch may take with
-- two references. A spilled batch holds only the strings of its rows, about 4MB
-- for the 4000 rows, and not the dictionaries again.
SELECT cte -> 'Metric: spill_count' AS cte_spills,
       round((cte -> 'Metric: spilled_bytes')::numeric / 1048576) AS spilled_mb
FROM pg_temp.explain_json($$
WITH codes AS MATERIALIZED (
    SELECT id, a, b, c, d FROM coded WHERE id <= 4000
)
SELECT count(*), sum(id), count(DISTINCT a || b || c || d) AS codes
FROM (SELECT * FROM codes
      UNION ALL
      SELECT * FROM codes) AS replayed
$$) AS document(plan),
     jsonb_path_query_first(plan,
         '$.** ? (@."Node Type" == "SerialCteExec")') AS cte;

WITH codes AS MATERIALIZED (
    SELECT id, a, b, c, d FROM coded WHERE id <= 4000
)
SELECT count(*), sum(id), count(DISTINCT a || b || c || d) AS codes
FROM (SELECT * FROM codes
      UNION ALL
      SELECT * FROM codes) AS replayed;

-- A grouped aggregate builds its 39600 groups once and emits them as five
-- batch-sized slices of the same buffers, about 0.9 to 1.6MB. Serial
-- execution sizes the pool by node: hash_mem for the aggregate and work_mem
-- each for the CTE and the outer aggregate, 7MB at a work_mem of 1792kB. The
-- aggregate and the CTE buffer can spill, so each may hold half of it. The
-- aggregate's hash table, at most 2.9MB, fits, so the aggregate does not
-- spill. The CTE buffers each shared buffer once and does not spill either;
-- charging every slice for the whole buffers, at least 4.5MB, would spill.
-- The slice count and the sizes follow from the default 8192-row batches.
SET work_mem = '1792kB';
SELECT cte -> 'Metric: buffered_rows' AS buffered_rows,
       cte -> 'Metric: spill_count' AS cte_spills,
       aggregate -> 'Metric: output_rows' AS aggregate_rows,
       aggregate -> 'Metric: output_batches' AS aggregate_batches,
       aggregate -> 'Metric: spill_count' AS aggregate_spills
FROM pg_temp.explain_json($$
WITH totals AS (
    SELECT id, count(*) AS n, sum(key) AS total
    FROM fact
    GROUP BY id
)
SELECT count(*) AS groups, sum(n) AS n, sum(total) AS total
FROM (SELECT n, total FROM totals
      UNION ALL
      SELECT n, total FROM totals WHERE id % 2 = 0) AS t
$$) AS document(plan),
     jsonb_path_query_first(plan,
         '$.** ? (@."Node Type" == "SerialCteExec")') AS cte,
     jsonb_path_query_first(cte,
         '$.Plans[0].** ? (@."Node Type" == "AggregateExec")') AS aggregate;

WITH totals AS (
    SELECT id, count(*) AS n, sum(key) AS total
    FROM fact
    GROUP BY id
)
SELECT count(*) AS groups, sum(n) AS n, sum(total) AS total
FROM (SELECT n, total FROM totals
      UNION ALL
      SELECT n, total FROM totals WHERE id % 2 = 0) AS t;
SET work_mem = '64kB';

-- ============================================================================
-- Aggregate spilling, aggregate, cross join and ranked row overdraft, spill
-- toggle, temp_file_limit and recovery.
-- ============================================================================

-- Groups that collect strings spill their lists and merge them again.
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AggregateExec"
                   && @."Metric: spill_count" > 0)')
           AS aggregate_spilled
FROM pg_temp.explain_json($$
SELECT key,
       array_agg(payload ORDER BY id) AS payloads,
       string_agg(payload, ',' ORDER BY id DESC) AS joined
FROM fact
WHERE key < 4000
GROUP BY key
$$) AS document(plan);

CREATE TEMP TABLE spill_result AS
SELECT key,
       array_agg(payload ORDER BY id) AS payloads,
       string_agg(payload, ',' ORDER BY id DESC) AS joined
FROM fact
WHERE key < 4000
GROUP BY key;

WITH expected(key, payloads, joined) AS (
    SELECT g % 20000,
           array_agg(repeat('x', 40) || g ORDER BY g),
           string_agg(repeat('x', 40) || g, ',' ORDER BY g DESC)
    FROM generate_series(1, 39600) AS g
    WHERE g % 20000 < 4000
    GROUP BY 1
)
SELECT 'extra' AS kind, * FROM (TABLE spill_result EXCEPT ALL TABLE expected) AS e
UNION ALL
SELECT 'missing' AS kind, * FROM (TABLE expected EXCEPT ALL TABLE spill_result) AS m
ORDER BY 1, 2;
SELECT count(*) AS group_count FROM spill_result;
DROP TABLE spill_result;

-- Groups with two long string keys. Merging them again takes more than work_mem
-- for the bytes of the keys, serially and in every worker.
SELECT plan #>> '{0,Plan,Execution Mode}' AS execution_mode,
       jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AggregateExec"
                   && @."Metric: spill_count" > 0)')
           AS aggregate_spilled
FROM pg_temp.explain_json($$
SELECT payload, payload || '-second' AS second_key, count(*) AS n, sum(id) AS total
FROM fact
GROUP BY 1, 2
$$) AS document(plan);

CREATE TEMP TABLE spill_result AS
SELECT payload, payload || '-second' AS second_key, count(*) AS n, sum(id) AS total
FROM fact
GROUP BY 1, 2;

SET lagodb.query_offload_parallel_min_scan_rows = 0;
SET max_parallel_workers_per_gather = 2;
SELECT plan #>> '{0,Plan,Execution Mode}' AS execution_mode,
       jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AggregateExec"
                   && @."Metric: spill_count" > 0)')
           AS aggregate_spilled
FROM pg_temp.explain_json($$
SELECT payload, payload || '-second' AS second_key, count(*) AS n, sum(id) AS total
FROM fact
GROUP BY 1, 2
$$) AS document(plan);

CREATE TEMP TABLE parallel_result AS
SELECT payload, payload || '-second' AS second_key, count(*) AS n, sum(id) AS total
FROM fact
GROUP BY 1, 2;
RESET max_parallel_workers_per_gather;
RESET lagodb.query_offload_parallel_min_scan_rows;

WITH expected(payload, second_key, n, total) AS (
    SELECT repeat('x', 40) || g, repeat('x', 40) || g || '-second',
           1::bigint, g::bigint
    FROM generate_series(1, 39600) AS g
)
SELECT 'serial extra' AS kind, * FROM (TABLE spill_result EXCEPT ALL TABLE expected) AS e
UNION ALL
SELECT 'serial missing' AS kind, * FROM (TABLE expected EXCEPT ALL TABLE spill_result) AS m
UNION ALL
SELECT 'parallel extra' AS kind, * FROM (TABLE parallel_result EXCEPT ALL TABLE expected) AS e
UNION ALL
SELECT 'parallel missing' AS kind, * FROM (TABLE expected EXCEPT ALL TABLE parallel_result) AS m
ORDER BY 1, 5;
SELECT (SELECT count(*) FROM spill_result) AS serial_groups,
       (SELECT count(*) FROM parallel_result) AS parallel_groups;
DROP TABLE spill_result;
DROP TABLE parallel_result;

-- An ungrouped aggregate has no spill path in DataFusion; AggregateStream
-- overdrafts work_mem without failing while reading all 39600 rows.
SELECT length(joined) AS len, md5(joined) AS digest
FROM (
    SELECT string_agg(payload, ',' ORDER BY id) AS joined
    FROM fact
) AS ungrouped;

-- A cross join buffers one whole input and has no spill path either. The eight
-- rows of either side hold 332kB; every pair concatenates to 84992 characters.
SELECT jsonb_path_query_first(plan,
           '$.** ? (@."Node Type" == "CrossJoinExec")."Metric: build_input_rows"')
           AS build_input_rows
FROM pg_temp.explain_json($$
SELECT count(*), sum(length(a.payload || b.payload))
FROM resplit AS a
CROSS JOIN resplit AS b
WHERE a.key <= 8 AND b.key > 248
$$) AS document(plan);

SELECT count(*), sum(length(a.payload || b.payload))
FROM resplit AS a
CROSS JOIN resplit AS b
WHERE a.key <= 8 AND b.key > 248;

-- The rows a rank limit keeps have no spill path either, so they replace the
-- window's sort only when they are estimated to fit in work_mem: 300 rows of
-- each note do, 2500 do not. Holding the 300 takes more than work_mem for the
-- batches they arrive in.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT note, count(*), count(key) AS keys
FROM (SELECT *, row_number() OVER (PARTITION BY note
                                   ORDER BY key NULLS FIRST) AS position
      FROM skew) AS ranked
WHERE position <= 300
GROUP BY note
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: (PartitionedTopKExec|SortExec)';

SELECT note, count(*), count(key) AS keys
FROM (SELECT *, row_number() OVER (PARTITION BY note
                                   ORDER BY key NULLS FIRST) AS position
      FROM skew) AS ranked
WHERE position <= 300
GROUP BY note
ORDER BY note COLLATE "C";

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT note, count(*), count(key) AS keys
FROM (SELECT *, row_number() OVER (PARTITION BY note
                                   ORDER BY key NULLS FIRST) AS position
      FROM skew) AS ranked
WHERE position <= 2500
GROUP BY note
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: (PartitionedTopKExec|SortExec)';

-- Each spill run of this aggregate holds fewer groups than one batch of rows,
-- so its batches are bounded by bytes, and reading them back stays within
-- hash_mem.
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AggregateExec"
                   && @."Metric: spill_count" > 0)')
           AS spilled
FROM pg_temp.explain_json($$
SELECT key, count(*) AS n, sum(id) AS total
FROM fact
GROUP BY key
$$) AS document(plan);

SELECT count(*), sum(n), sum(total) FROM (
    SELECT key, count(*) AS n, sum(id) AS total
    FROM fact
    GROUP BY key
) AS grouped;

-- With spilling off, the same aggregate keeps everything in memory.
SET lagodb.query_offload_spill = off;
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AggregateExec")')
           AS offloaded_agg,
       NOT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AggregateExec"
                   && @."Metric: spill_count" > 0)')
           AS not_spilled
FROM pg_temp.explain_json($$
SELECT key, count(*), sum(id)
FROM fact
GROUP BY key
$$) AS document(plan);
RESET lagodb.query_offload_spill;

-- Spill files are PostgreSQL temporary files, so temp_file_limit bounds them.
-- PostgreSQL 18 quotes the setting name in this error, so only its SQLSTATE
-- is shown.
SET temp_file_limit = '64kB';
\set VERBOSITY sqlstate
SELECT count(*) FROM (
    SELECT key, count(*), sum(id)
    FROM fact
    GROUP BY key
) AS grouped;
\set VERBOSITY terse
RESET temp_file_limit;

-- A grouped aggregate larger than hash_mem spills and reads its runs back.
-- At this work_mem each run holds more groups than one batch of rows, so its
-- batches stay well within hash_mem. The session is still usable after the
-- failed spill above.
SET work_mem = '512kB';
SELECT count(*) FROM (
    SELECT key, count(*), sum(id)
    FROM fact
    GROUP BY key
) AS grouped;

SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "AggregateExec"
                   && @."Metric: spill_count" > 0)')
           AS aggregate_spilled
FROM pg_temp.explain_json($$
SELECT id, count(*), sum(key)
FROM fact
GROUP BY id
$$) AS document(plan);

CREATE TEMP TABLE spill_result AS
SELECT id, count(*) AS n, sum(key) AS total
FROM fact
GROUP BY id;

WITH expected(id, n, total) AS (
    SELECT g, 1::bigint, (g % 20000)::bigint
    FROM generate_series(1, 39600) AS g
)
SELECT 'extra' AS kind, * FROM (TABLE spill_result EXCEPT ALL TABLE expected) AS e
UNION ALL
SELECT 'missing' AS kind, * FROM (TABLE expected EXCEPT ALL TABLE spill_result) AS m
ORDER BY 1, 2;
SELECT count(*) AS groups FROM spill_result;
DROP TABLE spill_result;

-- ROLLUP spills the groups of its finest set and of the sets combining them,
-- and merges each set's own again: a key's total and the grand total keep their
-- GROUPING level.
SELECT jsonb_path_exists(plan,
           '$.** ? (@."Node Type" == "GroupingCascadeExec"
                   && @."Metric: spill_count" > 0)')
           AS rollup_spilled
FROM pg_temp.explain_json($$
SELECT key, id, GROUPING(key, id) AS level, count(*) AS n, sum(id) AS total
FROM fact
GROUP BY ROLLUP (key, id)
$$) AS document(plan);

CREATE TEMP TABLE spill_result AS
SELECT key, id, GROUPING(key, id) AS level, count(*) AS n, sum(id) AS total
FROM fact
GROUP BY ROLLUP (key, id);

WITH expected(key, id, level, n, total) AS (
    SELECT g % 20000, g, 0, 1::bigint, g::bigint
    FROM generate_series(1, 39600) AS g
    UNION ALL
    SELECT g % 20000, NULL, 1, count(*), sum(g)
    FROM generate_series(1, 39600) AS g
    GROUP BY g % 20000
    UNION ALL
    SELECT NULL, NULL, 3, count(*), sum(g)
    FROM generate_series(1, 39600) AS g
)
SELECT 'extra' AS kind, * FROM (TABLE spill_result EXCEPT ALL TABLE expected) AS e
UNION ALL
SELECT 'missing' AS kind, * FROM (TABLE expected EXCEPT ALL TABLE spill_result) AS m
ORDER BY 1, 2, 3;
SELECT level, count(*) AS groups FROM spill_result GROUP BY level ORDER BY level;
DROP TABLE spill_result;

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET work_mem;
RESET lagodb.query_offload_mode;
RESET lagodb.customscan_mode;
RESET search_path;
DROP FUNCTION pg_temp.explain_json(text, text);
DROP FUNCTION pg_temp.explain_text(text, boolean, boolean, boolean, boolean, boolean);
DROP SCHEMA query_offload_spill CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
