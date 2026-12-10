--
-- CUSTOMSCAN_PARAMETERS
--
-- Parameterized joins, runtime parameter binding (PARAM_EXTERN, PARAM_EXEC,
-- InitPlan), manifest pruning with external parameters, nested-loop rescans,
-- and deferred Start for managed Iceberg tables under relation CustomScan.
--
-- Scope vs. sibling regression suites:
--   * customscan_parameters.sql covers managed Iceberg tables with
--     lagodb.query_offload_mode = 'off' (parameterized CustomScan paths,
--     runtime parameter binding, and rescan lifecycles).
--   * customscan_planning.sql and customscan_pushdown.sql cover non-parameterized
--     CustomScan planning gates, projection, RTI remapping, and constant pushdown.
--   * iceberg_fdw_reads.sql and iceberg_fdw_pruning.sql cover foreign-table
--     PARAM_EXTERN and parameterized rescans through the FDW scan path.
--   * parallel_scans.sql covers parallel CustomScan / ForeignScan DSM
--     execution and rescan.
--   * query_offload_*.sql covers DataFusion query-offload parameters and InitPlans.
--
-- PostgreSQL 15 and 16 print InitPlan outputs as $N parameters; _1.out is the
-- PostgreSQL 16 output. PostgreSQL 15 also orients join clauses derived from
-- equivalence classes differently; _2.out is its output.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA customscan_parameters_test;
SET search_path = customscan_parameters_test, public;

\i include/explain_text.sql

SET lagodb.query_offload_mode = 'off';
SET lagodb.customscan_mode = 'force';
SET max_parallel_workers_per_gather = 0;

--
-- Shared three-file Iceberg fixture
--
-- Disjoint ranges across three files expose stale parameter bindings and allow
-- direct verification of manifest pruning. File 2 interleaves NULL ids at
-- g in {102, 119, 136} and uses a distinct tag distribution (g % 2 vs g % 3).
CREATE TABLE lake (
    id integer,
    grp integer,
    tag integer,
    payload text
) USING iceberg;

-- File 1: id in [1, 50], tag = id % 3
INSERT INTO lake
SELECT g, g, g % 3, 'a_' || g
FROM generate_series(1, 50) AS g;

-- File 2: id in [100, 150] with three NULL ids, tag = g % 2
INSERT INTO lake
SELECT CASE WHEN g % 17 = 0 THEN NULL ELSE g END,
       g,
       g % 2,
       'b_' || g
FROM generate_series(100, 150) AS g;

-- File 3: id in [1000, 1050], tag = id % 2
INSERT INTO lake
SELECT g, g, g % 2, 'c_' || g
FROM generate_series(1000, 1050) AS g;

SELECT count(*) AS total_rows,
       count(*) FILTER (WHERE id IS NULL) AS null_rows
FROM lake;

--
-- External parameters (PARAM_EXTERN): generic plans, pruning, NULL 3VL, ANY
--
SET plan_cache_mode = force_generic_plan;

PREPARE lookup_by_id (int) AS
SELECT id, payload
FROM lake
WHERE id = $1
ORDER BY id, payload;

EXPLAIN (COSTS OFF) EXECUTE lookup_by_id(25);

-- Statement-stable PARAM_EXTERN values prune Iceberg data files at Begin.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'EXECUTE lookup_by_id(25)',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Custom Scan|Data Files (Selected|Pruned):|Pushed Filter';

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'EXECUTE lookup_by_id(75)',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Custom Scan|Data Files (Selected|Pruned):|Pushed Filter';

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'EXECUTE lookup_by_id(NULL)',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Custom Scan|Data Files (Selected|Pruned):|Pushed Filter';

-- Exercise all three files, a NULL-id row (119), an inter-file gap (75),
-- a NULL parameter, and reuse of the cached plan with a non-NULL value.
EXECUTE lookup_by_id(25);
EXECUTE lookup_by_id(105);
EXECUTE lookup_by_id(119);
EXECUTE lookup_by_id(75);
EXECUTE lookup_by_id(NULL);
EXECUTE lookup_by_id(1025);

DEALLOCATE lookup_by_id;

-- NULL equality combined with a constant predicate returns no rows.
PREPARE lookup_mixed_null (int) AS
SELECT id, payload
FROM lake
WHERE id = $1 AND grp > 0
ORDER BY id;

EXPLAIN (COSTS OFF) EXECUTE lookup_mixed_null(NULL);
EXECUTE lookup_mixed_null(NULL);
EXECUTE lookup_mixed_null(25);

DEALLOCATE lookup_mixed_null;

-- Strict inequality with NULL evaluates to UNKNOWN (0 rows, not all rows).
PREPARE lookup_not_eq (int) AS
SELECT count(*) AS matching_rows
FROM lake
WHERE id <> $1;

EXPLAIN (COSTS OFF) EXECUTE lookup_not_eq(25);
EXECUTE lookup_not_eq(NULL);
EXECUTE lookup_not_eq(25);

DEALLOCATE lookup_not_eq;

-- Statement-stable array PARAM_EXTERN prunes files conservatively and handles
-- NULL array elements and NULL arrays.
PREPARE lookup_in_set (int[]) AS
SELECT id, payload
FROM lake
WHERE id = ANY ($1)
ORDER BY id;

EXPLAIN (VERBOSE, COSTS OFF) EXECUTE lookup_in_set(ARRAY[25, 1025]);
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'EXECUTE lookup_in_set(ARRAY[25, 1025])',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Custom Scan|Data Files (Selected|Pruned):|Pushed Filter';

EXECUTE lookup_in_set(ARRAY[25, 1025]);
EXECUTE lookup_in_set(ARRAY[25, NULL, 119]);
EXECUTE lookup_in_set(NULL);

DEALLOCATE lookup_in_set;

RESET plan_cache_mode;

--
-- Parameterized joins and nested-loop rescans (PARAM_EXEC)
--
-- Disable competing join methods and Materialize once for the ordinary-join
-- section so PostgreSQL selects parameterized Nested Loop rescans.
SET enable_hashjoin = off;
SET enable_mergejoin = off;
SET enable_material = off;

-- Ordinary equijoin (equivalence-class recovery): cover all three files,
-- consecutive duplicate keys, an inter-file gap, a NULL-id row, and NULL keys.
CREATE TABLE join_outer (
    id integer,
    label text
);
INSERT INTO join_outer VALUES
    (1, 'f1_a'),
    (1, 'f1_dup'),
    (75, 'gap'),
    (105, 'f2'),
    (119, 'null_in_lake'),
    (NULL, 'null_key'),
    (1025, 'f3_a'),
    (1025, 'f3_dup');

EXPLAIN (COSTS OFF)
SELECT o.id, o.label, l.id AS lake_id, l.payload
FROM join_outer AS o
JOIN lake AS l ON l.id = o.id
ORDER BY o.id, o.label, l.id;

SELECT o.id, o.label, l.id AS lake_id, l.payload
FROM join_outer AS o
JOIN lake AS l ON l.id = o.id
ORDER BY o.id, o.label, l.id;

-- Non-equality join clauses stay in rel->joininfo rather than EquivalenceClasses.
CREATE TABLE range_outer (
    min_id integer,
    max_id integer
);
INSERT INTO range_outer VALUES
    (1, 2),
    (104, 106),
    (1049, 1050),
    (2000, 2005),
    (NULL, 10);

EXPLAIN (COSTS OFF)
SELECT o.min_id, o.max_id, l.id, l.payload
FROM range_outer AS o
JOIN lake AS l ON l.id >= o.min_id AND l.id <= o.max_id
ORDER BY o.min_id, l.id;

SELECT o.min_id, o.max_id, l.id, l.payload
FROM range_outer AS o
JOIN lake AS l ON l.id >= o.min_id AND l.id <= o.max_id
ORDER BY o.min_id, l.id;

-- Multiple equivalence classes on the same scan relation: the first EC uses a
-- non-pushable TIME equality; candidate enumeration must continue to the
-- second EC so the pushable integer equality still emits a parameterized path.
CREATE TABLE multi_ec_lake (
    slot_time time,
    k integer,
    payload text
) USING iceberg;
INSERT INTO multi_ec_lake
SELECT TIME '01:00:00' + (g - 1) * interval '1 minute', g, 'm_' || g
FROM generate_series(1, 100) AS g;

CREATE TABLE ec_o1 (
    slot_time time,
    grp text
);
INSERT INTO ec_o1 VALUES
    (TIME '01:00:00', 'A'),
    (TIME '01:01:00', 'A'),
    (TIME '02:39:00', 'B');

CREATE TABLE ec_o2 (
    id integer,
    grp text
);
INSERT INTO ec_o2 VALUES
    (1, 'A'),
    (2, 'A'),
    (999, 'B');

EXPLAIN (COSTS OFF)
SELECT o1.slot_time, o2.id, l.k, l.payload
FROM ec_o1 AS o1
JOIN ec_o2 AS o2 ON o1.grp = o2.grp
JOIN multi_ec_lake AS l ON l.slot_time = o1.slot_time AND l.k = o2.id
ORDER BY o1.slot_time, o2.id, l.k;

SELECT o1.slot_time, o2.id, l.k, l.payload
FROM ec_o1 AS o1
JOIN ec_o2 AS o2 ON o1.grp = o2.grp
JOIN multi_ec_lake AS l ON l.slot_time = o1.slot_time AND l.k = o2.id
ORDER BY o1.slot_time, o2.id, l.k;

-- Conservative dynamic predicate clearing: when a DATE parameter transitions
-- from a finite date to 'infinity' (unrepresentable in Iceberg), ReScan must
-- clear the prior storage filter so the residual still finds marker = 2.
CREATE TABLE date_lake (
    d date,
    marker integer,
    payload text
) USING iceberg;
INSERT INTO date_lake
SELECT DATE '2024-01-01' + (g - 1), g, 'd_' || g
FROM generate_series(1, 100) AS g;

CREATE TABLE date_outer (
    d date,
    marker integer
);
INSERT INTO date_outer VALUES
    (DATE '2024-01-01', 1),
    (DATE 'infinity', 2);

EXPLAIN (VERBOSE, COSTS OFF)
SELECT o.marker AS outer_marker, o.d AS outer_d,
       l.marker AS lake_marker, l.d AS lake_d, l.payload
FROM date_outer AS o
JOIN date_lake AS l ON l.d = o.d OR l.marker = o.marker
ORDER BY o.marker, l.marker;

SELECT o.marker AS outer_marker, o.d AS outer_d,
       l.marker AS lake_marker, l.d AS lake_d, l.payload
FROM date_outer AS o
JOIN date_lake AS l ON l.d = o.d OR l.marker = o.marker
ORDER BY o.marker, l.marker;

-- Independent PARAM_EXTERN and PARAM_EXEC bindings: two outer columns allocate
-- PARAM_EXEC 0 and 1, colliding with PARAM_EXTERN $1 (id 1). Exercise both
-- separate records (AND) and a single mixed planned record (OR).
CREATE TABLE collide_outer (
    sel integer,
    grp integer
);
INSERT INTO collide_outer VALUES
    (1, 1),
    (3, 3),
    (5, 5),
    (105, 105),
    (999, 999);

SET plan_cache_mode = force_generic_plan;

PREPARE mixed_and_param (int) AS
SELECT o.sel, l.id, l.tag, l.payload
FROM collide_outer AS o
CROSS JOIN LATERAL (
    SELECT id, tag, payload
    FROM lake
    WHERE id = o.sel
      AND grp = o.grp
      AND tag = $1
    OFFSET 0
) AS l
ORDER BY o.sel, l.id;

EXPLAIN (COSTS OFF) EXECUTE mixed_and_param(1);
EXECUTE mixed_and_param(1);
EXECUTE mixed_and_param(0);
EXECUTE mixed_and_param(2);
EXECUTE mixed_and_param(NULL);

DEALLOCATE mixed_and_param;

PREPARE mixed_or_param (int) AS
SELECT o.sel, l.id, l.payload
FROM collide_outer AS o
JOIN lake AS l ON l.id = o.sel OR l.id = $1
ORDER BY o.sel, l.id;

EXPLAIN (COSTS OFF) EXECUTE mixed_or_param(1025);
EXECUTE mixed_or_param(1025);
EXECUTE mixed_or_param(NULL);

DEALLOCATE mixed_or_param;

RESET plan_cache_mode;

-- An empty outer initializes and ends the inner CustomScan without starting it.
-- DELETE retains the heap page estimate so the empty table stays on the outer
-- side of the Nested Loop while yielding zero rows at execution time.
CREATE TABLE empty_outer (id integer);
INSERT INTO empty_outer VALUES (1);
DELETE FROM empty_outer;

EXPLAIN (COSTS OFF)
SELECT l.id
FROM empty_outer AS o
JOIN lake AS l ON l.id = o.id;

SELECT l.id
FROM empty_outer AS o
JOIN lake AS l ON l.id = o.id;

RESET enable_hashjoin;
RESET enable_mergejoin;
RESET enable_material;

--
-- Constant pushed filter with correlated residual (filters_changed = false)
--
-- LATERAL with OFFSET 0 keeps the non-pushable correlated predicate as a Filter
-- on the CustomScan itself so Nested Loop signals chgParam on each outer row
-- while the constant pushed filter skips rebinding.
EXPLAIN (COSTS OFF)
SELECT o.delta, l.id, l.payload
FROM (VALUES (-30), (10), (-25), (5)) AS o(delta)
CROSS JOIN LATERAL (
    SELECT id, payload
    FROM lake
    WHERE id = 25
      AND (id + o.delta) > 0
    OFFSET 0
) AS l
ORDER BY o.delta, l.id;

SELECT o.delta, l.id, l.payload
FROM (VALUES (-30), (10), (-25), (5)) AS o(delta)
CROSS JOIN LATERAL (
    SELECT id, payload
    FROM lake
    WHERE id = 25
      AND (id + o.delta) > 0
    OFFSET 0
) AS l
ORDER BY o.delta, l.id;

--
-- Deferred Start for InitPlan parameters (SELECT and ModifyTarget UPDATE)
--
-- InitPlan parameters are not valid during BeginCustomScan; both read and
-- mutation scans must defer binding and cursor opening until Start.
EXPLAIN (COSTS OFF)
SELECT id
FROM lake
WHERE id = (SELECT max(value) FROM (VALUES (2), (3)) AS input(value));

SELECT id
FROM lake
WHERE id = (SELECT max(value) FROM (VALUES (2), (3)) AS input(value));

SELECT count(*) AS null_initplan_rows
FROM lake
WHERE id = (SELECT max(value) FROM (VALUES (NULL::integer)) AS input(value));

EXPLAIN (COSTS OFF)
UPDATE lake
SET payload = 'updated'
WHERE id = (SELECT max(value) FROM (VALUES (2), (3)) AS input(value))
RETURNING id, payload;

UPDATE lake
SET payload = 'updated'
WHERE id = (SELECT max(value) FROM (VALUES (2), (3)) AS input(value))
RETURNING id, payload;

--
-- Cleanup
--
RESET max_parallel_workers_per_gather;
RESET lagodb.customscan_mode;
RESET lagodb.query_offload_mode;
RESET search_path;
DROP SCHEMA customscan_parameters_test CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
