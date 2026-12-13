--
-- CUSTOMSCAN_PUSHDOWN
--
-- Relation-level CustomScan predicate pushdown, exact vs. conservative
-- contracts, physical data-file pruning, partial/OR-widening residual
-- composition, auto mode, and scan-volume cost estimation for managed
-- Iceberg tables.
--
-- Scope vs. sibling regression suites:
--   * customscan_pushdown.sql covers managed Iceberg tables (USING iceberg)
--     with lagodb.query_offload_mode = 'off' (constant/expression pushdown,
--     type semantics, physical pruning, and cost estimation).
--   * customscan_planning.sql covers eligibility gates, RLS/security barriers,
--     join movability, scan-tuple projection layouts, and rtoffset remapping.
--   * customscan_parameters.sql covers parameterized joins, PARAM_EXTERN /
--     PARAM_EXEC / InitPlan binding, and rescan pruning.
--   * iceberg_fdw_pruning.sql covers foreign Iceberg table FDW pruning.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;

CREATE SCHEMA customscan_pushdown_test;
SET search_path = customscan_pushdown_test, public;

\i include/explain_text.sql

SET lagodb.query_offload_mode = 'off';
SET lagodb.customscan_mode = 'force';

--
-- Exact integer pushdown, NULL 3VL, cross-width bounds, IN pruning,
-- and EXPLAIN (VERBOSE)
--

-- Three files with disjoint ranges. File 2 interleaves three NULL rows at
-- g in {102, 119, 136}; File 3 uses int8 values above 2^32.
CREATE TABLE int_lake (
    id integer,
    id2 smallint,
    id8 bigint,
    payload text
) USING iceberg;

INSERT INTO int_lake
SELECT g, g::smallint, g::bigint, 'a_' || g
FROM generate_series(1, 50) AS g;

INSERT INTO int_lake
SELECT CASE WHEN g % 17 = 0 THEN NULL ELSE g END,
       CASE WHEN g % 17 = 0 THEN NULL ELSE g::smallint END,
       CASE WHEN g % 17 = 0 THEN NULL ELSE g::bigint END,
       'b_' || g
FROM generate_series(100, 150) AS g;

INSERT INTO int_lake
SELECT g, g::smallint, (10000000000 + g - 1000)::bigint, 'c_' || g
FROM generate_series(1000, 1050) AS g;

SELECT count(*) AS total_rows,
       count(*) FILTER (WHERE id IS NULL) AS null_rows
FROM int_lake;

-- VERBOSE exposes Scan Purpose, Provider, Pushed Filter Exact, and Recheck;
-- customscan_mode = 'off' falls back to native SeqScan.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT id, payload FROM int_lake WHERE id = 25;

SET lagodb.customscan_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT id, payload FROM int_lake WHERE id = 25;
SET lagodb.customscan_mode = 'force';

-- Physical manifest pruning on File 1 hit (1 selected, 2 pruned).
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id, payload FROM int_lake WHERE id = 25',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Custom Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter|Recheck:';

SELECT id, payload FROM int_lake WHERE id = 25;

-- All six int4 comparison operators, NULL 3VL (<> must exclude NULLs), and
-- exact AND range composition.
EXPLAIN (COSTS OFF)
SELECT id FROM int_lake WHERE id <> 25;
SELECT count(*) AS rows, min(id) AS min_id, max(id) AS max_id
FROM int_lake WHERE id <> 25;

EXPLAIN (COSTS OFF)
SELECT id FROM int_lake WHERE id < 120;
SELECT count(*) AS rows, min(id) AS min_id, max(id) AS max_id
FROM int_lake WHERE id < 120;

EXPLAIN (COSTS OFF)
SELECT id FROM int_lake WHERE id <= 120;
SELECT count(*) AS rows, min(id) AS min_id, max(id) AS max_id
FROM int_lake WHERE id <= 120;

EXPLAIN (COSTS OFF)
SELECT id FROM int_lake WHERE id > 120;
SELECT count(*) AS rows, min(id) AS min_id, max(id) AS max_id
FROM int_lake WHERE id > 120;

EXPLAIN (COSTS OFF)
SELECT id FROM int_lake WHERE id >= 120;
SELECT count(*) AS rows, min(id) AS min_id, max(id) AS max_id
FROM int_lake WHERE id >= 120;

EXPLAIN (COSTS OFF)
SELECT id FROM int_lake WHERE id >= 100 AND id <= 150;
SELECT count(*) AS rows, min(id) AS min_id, max(id) AS max_id
FROM int_lake WHERE id >= 100 AND id <= 150;

-- Exact IS NULL and IS NOT NULL pushdown.
EXPLAIN (COSTS OFF)
SELECT id FROM int_lake WHERE id IS NULL;
SELECT count(*) AS null_rows FROM int_lake WHERE id IS NULL;

EXPLAIN (COSTS OFF)
SELECT id FROM int_lake WHERE id IS NOT NULL;
SELECT count(*) AS non_null_rows FROM int_lake WHERE id IS NOT NULL;

-- smallint (int2) and 64-bit int8 (> 2^32) comparisons.
EXPLAIN (COSTS OFF)
SELECT id2, payload FROM int_lake WHERE id2 = 25::smallint;
SELECT id2, payload FROM int_lake WHERE id2 = 25::smallint;

EXPLAIN (COSTS OFF)
SELECT id8, payload FROM int_lake WHERE id8 = 10000000025;
SELECT id8, payload FROM int_lake WHERE id8 = 10000000025;

EXPLAIN (COSTS OFF)
SELECT id8 FROM int_lake WHERE id8 >= 10000000000::bigint;
SELECT count(*) AS rows, min(id8) AS min_id8, max(id8) AS max_id8
FROM int_lake WHERE id8 >= 10000000000::bigint;

-- Cross-width integer comparisons (Int2ToLong, Int8ToInt on int2/int4):
-- `< 10^10` simplifies to IS NOT NULL (excluding the 3 NULL rows);
-- `= 10^10` simplifies to AlwaysFalse.
EXPLAIN (COSTS OFF)
SELECT id2, payload FROM int_lake WHERE id2 = 25::bigint;
SELECT id2, payload FROM int_lake WHERE id2 = 25::bigint;

EXPLAIN (COSTS OFF)
SELECT id8 FROM int_lake WHERE id8 > 1050::smallint;
SELECT count(*) AS rows, min(id8) AS min_id8, max(id8) AS max_id8
FROM int_lake WHERE id8 > 1050::smallint;

EXPLAIN (COSTS OFF)
SELECT id FROM int_lake WHERE id < 10000000000::bigint;
SELECT count(*) AS rows FROM int_lake WHERE id < 10000000000::bigint;

EXPLAIN (COSTS OFF)
SELECT id FROM int_lake WHERE id = 10000000000::bigint;
SELECT count(*) AS rows FROM int_lake WHERE id = 10000000000::bigint;

-- Conservative IN (= ANY) set pruning skips File 2 while PostgreSQL retains
-- the exact hashed ScalarArrayOp residual.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id, payload FROM int_lake WHERE id IN (25, 1025)',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Custom Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter';

SELECT id, payload FROM int_lake WHERE id IN (25, 1025) ORDER BY id;

-- Combining an IN set (pruning-only) with a per-row predicate inside OR builds
-- a projected Arrow row filter while keeping the original OR in Filter.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id, payload FROM int_lake WHERE (id IN (25, 1025) AND payload = ''a_25'') OR id = 10',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Custom Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter';

SELECT id, payload
FROM int_lake
WHERE (id IN (25, 1025) AND payload = 'a_25') OR id = 10
ORDER BY id;

--
-- Text, prefix (LIKE / starts_with), and character(n) / bpchar
--

CREATE TABLE text_lake (
    id integer,
    label text,
    label_c text COLLATE "C",
    code character(4),
    raw bpchar
) USING iceberg;

INSERT INTO text_lake VALUES
    (1, 'alpha',   'apple',  'ab',   'ab'),
    (2, 'Banana',  'cherry', 'ab  ', 'ab  '),
    (3, 'banana',  'date',   'abc',  'abc');
INSERT INTO text_lake VALUES
    (4, 'alps',    'fig',    NULL,   NULL),
    (5, 'cherry',  'mango',  'xy',   'xy');

-- Default deterministic-collation equality, inequality, and explicit POSIX.
EXPLAIN (COSTS OFF)
SELECT id, label FROM text_lake WHERE label = 'banana' ORDER BY id;
SELECT id, label FROM text_lake WHERE label = 'banana' ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id, label FROM text_lake WHERE label <> 'banana' ORDER BY id;
SELECT id, label FROM text_lake WHERE label <> 'banana' ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id, label FROM text_lake WHERE label COLLATE "POSIX" = 'banana' ORDER BY id;
SELECT id, label FROM text_lake WHERE label COLLATE "POSIX" = 'banana' ORDER BY id;

-- Ordered text comparison under an explicit C collation is exact.
EXPLAIN (COSTS OFF)
SELECT id, label_c FROM text_lake WHERE label_c < 'fig' ORDER BY id;
SELECT id, label_c FROM text_lake WHERE label_c < 'fig' ORDER BY id;

-- Prefix pushdown via LIKE 'pre%' and starts_with() (ExactNoComplement);
-- negating starts_with() stays residual because it has no exact complement.
EXPLAIN (COSTS OFF)
SELECT id, label FROM text_lake WHERE label LIKE 'al%' ORDER BY id;
SELECT id, label FROM text_lake WHERE label LIKE 'al%' ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id, label FROM text_lake WHERE starts_with(label, 'al') ORDER BY id;
SELECT id, label FROM text_lake WHERE starts_with(label, 'al') ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id, label FROM text_lake WHERE NOT starts_with(label, 'al') ORDER BY id;
SELECT id, label FROM text_lake WHERE NOT starts_with(label, 'al') ORDER BY id;

-- character(4) pads comparison values to the declared width so = and <> are
-- exact. Extra trailing blanks are clipped; over-width values match no row
-- under =, every non-NULL row under <>, and are dropped from an IN set.
EXPLAIN (COSTS OFF)
SELECT id FROM text_lake WHERE code = 'ab' ORDER BY id;
SELECT id FROM text_lake WHERE code = 'ab' ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id FROM text_lake WHERE code <> 'ab' ORDER BY id;
SELECT id FROM text_lake WHERE code <> 'ab' ORDER BY id;

SELECT id FROM text_lake WHERE code = 'ab    ' ORDER BY id;
SELECT id FROM text_lake WHERE code = 'abcdef' ORDER BY id;
SELECT id FROM text_lake WHERE code <> 'abcdef' ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id FROM text_lake WHERE code IN ('ab', 'abcdef') ORDER BY id;
SELECT id FROM text_lake WHERE code IN ('ab', 'abcdef') ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id FROM text_lake WHERE code IS NULL ORDER BY id;
SELECT id FROM text_lake WHERE code IS NULL ORDER BY id;

-- Unconstrained bpchar keeps caller-supplied trailing blanks and is not pushed.
EXPLAIN (COSTS OFF)
SELECT id FROM text_lake WHERE raw = 'ab' ORDER BY id;
SELECT id FROM text_lake WHERE raw = 'ab' ORDER BY id;

-- bpchar LIKE matches raw stored bytes without stripping trailing blanks
-- (`bpcharlike` binds to `textlike`). Pure-prefix LIKE pushes down for both
-- character(n) and unconstrained bpchar; a non-wildcard pattern keeps blanks.
EXPLAIN (COSTS OFF)
SELECT id FROM text_lake WHERE code LIKE 'ab%' ORDER BY id;
SELECT id FROM text_lake WHERE code LIKE 'ab%' ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id FROM text_lake WHERE code LIKE 'ab' ORDER BY id;
SELECT id FROM text_lake WHERE code LIKE 'ab' ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id FROM text_lake WHERE raw LIKE 'ab%' ORDER BY id;
SELECT id FROM text_lake WHERE raw LIKE 'ab%' ORDER BY id;

-- varchar columns relabel to text for LIKE and keep pure-prefix pushdown.
CREATE TABLE varchar_lake (
    id integer,
    vlabel varchar(16)
) USING iceberg;
INSERT INTO varchar_lake VALUES (1, 'alpha'), (2, 'banana');
INSERT INTO varchar_lake VALUES (3, 'alps'), (4, NULL);

EXPLAIN (COSTS OFF)
SELECT id, vlabel FROM varchar_lake WHERE vlabel LIKE 'al%' ORDER BY id;
SELECT id, vlabel FROM varchar_lake WHERE vlabel LIKE 'al%' ORDER BY id;

DROP TABLE varchar_lake;

--
-- Numeric, float (-0 / NaN / DoubleOnFloat), boolean, uuid, and bytea
--

-- Fixed-precision numeric comparisons with representable constants (and NaN)
-- push down exactly; out-of-range literals stay residual without error.
CREATE TABLE numeric_lake (
    id integer,
    val numeric(10, 2)
) USING iceberg;
INSERT INTO numeric_lake VALUES (1, 10.50), (2, 50.00), (3, 99.99);
INSERT INTO numeric_lake VALUES (4, 100.50), (5, 200.00), (6, 999.99);

EXPLAIN (COSTS OFF)
SELECT id, val FROM numeric_lake WHERE val < 100.5 ORDER BY id;
SELECT id, val FROM numeric_lake WHERE val < 100.5 ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id, val FROM numeric_lake WHERE val < 'NaN'::numeric ORDER BY id;
SELECT id, val FROM numeric_lake WHERE val < 'NaN'::numeric ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id, val FROM numeric_lake WHERE val < 1e40::numeric ORDER BY id;
SELECT id, val FROM numeric_lake WHERE val < 1e40::numeric ORDER BY id;

-- Float comparisons are exact: -0 equals 0, and every NaN (including -NaN)
-- sorts above every finite number. NaN rows live in their own file so
-- f8 > 0.1 must NOT prune it, while f8 = 'NaN' prunes the finite-only file.
CREATE TABLE float_lake (
    id integer,
    f4 real,
    f8 double precision
) USING iceberg;
INSERT INTO float_lake VALUES
    (1, 1, 1), (3, '-0', '-0'), (4, 0, 0), (6, 0.1, 0.1), (7, NULL, NULL);
INSERT INTO float_lake VALUES
    (2, -'NaN'::real, -'NaN'::float8), (5, 'NaN', 'NaN');

EXPLAIN (COSTS OFF)
SELECT id FROM float_lake WHERE f8 <= 0 ORDER BY id;
SELECT id FROM float_lake WHERE f8 <= 0 ORDER BY id;

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM float_lake WHERE f8 > 0.1',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Custom Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter';
SELECT id FROM float_lake WHERE f8 > 0.1 ORDER BY id;

SELECT id FROM float_lake WHERE f8 <> 0 ORDER BY id;

-- Real column compared with a double constant compares in double precision.
EXPLAIN (COSTS OFF)
SELECT id FROM float_lake WHERE f4 <= 0.1::float8 ORDER BY id;
SELECT id FROM float_lake WHERE f4 <= 0.1::float8 ORDER BY id;

-- NaN literal normalization: IsNan (=), IsNotNan (<> / <), StrictTrue (<=),
-- and StrictFalse (>).
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM float_lake WHERE f8 = ''NaN''::float8',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Custom Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter';
SELECT id FROM float_lake WHERE f8 = 'NaN'::float8 ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id FROM float_lake WHERE f8 <> 'NaN'::float8 ORDER BY id;
SELECT id FROM float_lake WHERE f8 <> 'NaN'::float8 ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id FROM float_lake WHERE f8 <= 'NaN'::float8 ORDER BY id;
SELECT id FROM float_lake WHERE f8 <= 'NaN'::float8 ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id FROM float_lake WHERE f8 > 'NaN'::float8 ORDER BY id;
SELECT id FROM float_lake WHERE f8 > 'NaN'::float8 ORDER BY id;

-- Boolean (bare column, NOT, IS NOT TRUE), uuid, and bytea exact pushdown.
CREATE TABLE scalar_lake (
    id integer,
    flag boolean,
    u uuid,
    b bytea
) USING iceberg;
INSERT INTO scalar_lake VALUES
    (1, true,  '00000000-0000-0000-0000-000000000001', '\x0102'),
    (2, false, '00000000-0000-0000-0000-000000000002', '\x0203');
INSERT INTO scalar_lake VALUES
    (3, NULL,  '80000000-0000-0000-0000-000000000001', '\x8001'),
    (4, true,  NULL,                                   NULL);

EXPLAIN (COSTS OFF)
SELECT id FROM scalar_lake WHERE flag ORDER BY id;
SELECT id FROM scalar_lake WHERE flag ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id FROM scalar_lake WHERE NOT flag ORDER BY id;
SELECT id FROM scalar_lake WHERE NOT flag ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id FROM scalar_lake WHERE flag IS NOT TRUE ORDER BY id;
SELECT id FROM scalar_lake WHERE flag IS NOT TRUE ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id FROM scalar_lake
WHERE u >= '80000000-0000-0000-0000-000000000000'::uuid
ORDER BY id;
SELECT id FROM scalar_lake
WHERE u >= '80000000-0000-0000-0000-000000000000'::uuid
ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id FROM scalar_lake WHERE b < '\x8000'::bytea ORDER BY id;
SELECT id FROM scalar_lake WHERE b < '\x8000'::bytea ORDER BY id;

--
-- Conservative temporal pruning and exact-vs-conservative EXPLAIN split
--

-- Three files with disjoint date/timestamp ranges (2020-2021, 2023, 2024-2025).
CREATE TABLE temporal_lake (
    id integer,
    d date,
    ts timestamp,
    tstz timestamptz
) USING iceberg;

INSERT INTO temporal_lake VALUES
    (1, DATE '2020-03-15', TIMESTAMP '2020-03-15 08:00:00', TIMESTAMPTZ '2020-03-15 08:00:00+00'),
    (2, DATE '2021-07-20', TIMESTAMP '2021-07-20 16:30:00', TIMESTAMPTZ '2021-07-20 16:30:00+00');
INSERT INTO temporal_lake VALUES
    (3, DATE '2023-06-20', TIMESTAMP '2023-06-20 12:00:00', TIMESTAMPTZ '2023-06-20 12:00:00+00'),
    (4, DATE '2023-12-31', TIMESTAMP '2023-12-31 23:59:59', TIMESTAMPTZ '2023-12-31 23:59:59+00');
INSERT INTO temporal_lake VALUES
    (5, DATE '2024-06-15', TIMESTAMP '2024-06-15 12:34:56', TIMESTAMPTZ '2024-06-15 12:34:56+00'),
    (6, DATE '2025-01-10', TIMESTAMP '2025-01-10 23:59:59', TIMESTAMPTZ '2025-01-10 23:59:59+00');

-- Conservative date pruning: File 2 hit (1 selected, 2 pruned) and inter-file
-- gap (0 selected, 3 pruned).
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id, d FROM temporal_lake WHERE d = DATE ''2023-06-20''',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Custom Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter';
SELECT id, d FROM temporal_lake WHERE d = DATE '2023-06-20';

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id, d FROM temporal_lake WHERE d = DATE ''2022-06-01''',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Custom Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter';
SELECT id, d FROM temporal_lake WHERE d = DATE '2022-06-01';

-- VERBOSE separates exact integer pushdown (with Recheck) from conservative
-- date pruning (which stays in Filter).
EXPLAIN (VERBOSE, COSTS OFF)
SELECT id, d FROM temporal_lake
WHERE id = 3 AND d < DATE '2024-01-01';
SELECT id, d FROM temporal_lake
WHERE id = 3 AND d < DATE '2024-01-01'
ORDER BY id;

-- Timestamp and timestamptz pruning across the 2024 boundary.
EXPLAIN (COSTS OFF)
SELECT id, ts FROM temporal_lake
WHERE ts >= TIMESTAMP '2024-01-01 00:00:00'
ORDER BY id;
SELECT id, ts FROM temporal_lake
WHERE ts >= TIMESTAMP '2024-01-01 00:00:00'
ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id, tstz FROM temporal_lake
WHERE tstz >= TIMESTAMPTZ '2024-01-01 00:00:00+00'
ORDER BY id;
SELECT id, tstz FROM temporal_lake
WHERE tstz >= TIMESTAMPTZ '2024-01-01 00:00:00+00'
ORDER BY id;

-- Folded date + interval and mirrored timestamp > date bounds push down;
-- date vs. timestamptz depends on session timezone and stays residual.
EXPLAIN (COSTS OFF)
SELECT id, d FROM temporal_lake
WHERE d >= DATE '2023-01-01' + INTERVAL '1 year'
ORDER BY id;
SELECT id, d FROM temporal_lake
WHERE d >= DATE '2023-01-01' + INTERVAL '1 year'
ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id, d FROM temporal_lake
WHERE TIMESTAMP '2024-06-15 12:00:00' > d
ORDER BY id;
SELECT id, d FROM temporal_lake
WHERE TIMESTAMP '2024-06-15 12:00:00' > d
ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT id, d FROM temporal_lake
WHERE d < TIMESTAMPTZ '2024-01-01 00:00:00+00'
ORDER BY id;
SELECT id, d FROM temporal_lake
WHERE d < TIMESTAMPTZ '2024-01-01 00:00:00+00'
ORDER BY id;

--
-- Partial pushdown, unsupported-only filters, and OR widening gates
--

CREATE TABLE partial_lake (
    a integer,
    b text
) USING iceberg;
INSERT INTO partial_lake VALUES
    (1, 'one'),
    (2, 'two'),
    (3, ''),
    (1, NULL);

-- Partial pushdown: VERBOSE separates exact pushdown + Recheck from residual.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT a, b FROM partial_lake WHERE a = 1 AND length(b) > 0;
SELECT a, b FROM partial_lake WHERE a = 1 AND length(b) > 0 ORDER BY a, b;

-- Unsupported-only filter: CustomScan executes with no Pushed Filter.
EXPLAIN (COSTS OFF)
SELECT a, b FROM partial_lake WHERE length(b) > 0;
SELECT a, b FROM partial_lake WHERE length(b) > 0 ORDER BY a, b;

-- An OR with an unsupported branch stays entirely residual.
EXPLAIN (COSTS OFF)
SELECT a, b FROM partial_lake WHERE a = 1 OR length(b) > 0;
SELECT a, b FROM partial_lake WHERE a = 1 OR length(b) > 0 ORDER BY a, b NULLS LAST;

-- Row-valued IS NULL and IS NOT NULL are not complements. OR widening pushes
-- (a = 1 OR a = 2) while keeping NOT (t IS NULL) in Filter; row (1, NULL)
-- distinguishes the two semantics.
EXPLAIN (COSTS OFF)
SELECT a, b
FROM partial_lake AS t
WHERE (a = 1 AND NOT (t IS NULL)) OR a = 2;
SELECT a, b
FROM partial_lake AS t
WHERE (a = 1 AND NOT (t IS NULL)) OR a = 2
ORDER BY a, b NULLS LAST;

-- Volatile functions and SubPlans block OR widening; the clause stays residual.
EXPLAIN (COSTS OFF)
SELECT a FROM partial_lake
WHERE (a = 1 AND random() < 2.0) OR a = 2;
SELECT a FROM partial_lake
WHERE (a = 1 AND random() < 2.0) OR a = 2
ORDER BY a;

EXPLAIN (COSTS OFF)
SELECT a FROM partial_lake AS t
WHERE (a = 1 AND (SELECT v.x FROM (VALUES (1)) AS v(x) WHERE v.x = t.a) = 1)
   OR a = 2;
SELECT a FROM partial_lake AS t
WHERE (a = 1 AND (SELECT v.x FROM (VALUES (1)) AS v(x) WHERE v.x = t.a) = 1)
   OR a = 2
ORDER BY a;

--
-- Auto mode and scan-volume cost estimation
--

-- Auto mode: the Iceberg provider replaces table AM SeqScan for both
-- unfiltered and filtered reads.
SET lagodb.customscan_mode = 'auto';

EXPLAIN (COSTS OFF)
SELECT id, payload FROM int_lake;

EXPLAIN (COSTS OFF)
SELECT id, payload FROM int_lake WHERE id = 25;
SELECT id, payload FROM int_lake WHERE id = 25;

RESET lagodb.customscan_mode;

-- Pruning cost estimates. With PostgreSQL's CPU costs at zero, the CustomScan
-- costs only seq_page_cost times the pages it expects to read, so the cost of
-- a filtered read over the unfiltered one is the estimated scanned fraction,
-- independent of file sizes. Each data file holds 1000 rows (one pruning unit)
-- and ANALYZE samples these small tables whole and in insertion order.
CREATE FUNCTION pg_temp.scan_cost(query text) RETURNS float8
LANGUAGE plpgsql AS $$
DECLARE
    plan json;
BEGIN
    EXECUTE 'EXPLAIN (FORMAT JSON) ' || query INTO plan;
    RETURN (plan -> 0 -> 'Plan' ->> 'Total Cost')::float8;
END;
$$;

SET cpu_tuple_cost = 0;
SET cpu_operator_cost = 0;

-- Files hold ids 1-1000, 1001-2000, ... in insertion order (correlation 1).
CREATE TABLE pruning_cost_t (id integer) USING iceberg;
INSERT INTO pruning_cost_t SELECT generate_series(1, 1000);
INSERT INTO pruning_cost_t SELECT generate_series(1001, 2000);
INSERT INTO pruning_cost_t SELECT generate_series(2001, 3000);
INSERT INTO pruning_cost_t SELECT generate_series(3001, 4000);
ANALYZE pruning_cost_t;

-- Correlation 1: qualifying rows fill one unit of four, as in brincostestimate.
SELECT round((pg_temp.scan_cost('SELECT id FROM pruning_cost_t WHERE id = 1500')
              / pg_temp.scan_cost('SELECT id FROM pruning_cost_t'))::numeric, 4)
       AS scanned_fraction;

-- lagodb_iceberg.scan_min_fraction floors the estimate.
SET lagodb_iceberg.scan_min_fraction = 0.5;
SELECT round((pg_temp.scan_cost('SELECT id FROM pruning_cost_t WHERE id = 1500')
              / pg_temp.scan_cost('SELECT id FROM pruning_cost_t'))::numeric, 4)
       AS scanned_fraction;
RESET lagodb_iceberg.scan_min_fraction;

-- Files hold parts 2, 4, 1, 3 in that order, so correlation is only 1/16.
CREATE TABLE layout_cost_t (id integer, part integer)
PARTITION BY LIST (part) USING iceberg;
INSERT INTO layout_cost_t SELECT g, 2 FROM generate_series(1001, 2000) AS g;
INSERT INTO layout_cost_t SELECT g, 4 FROM generate_series(3001, 4000) AS g;
INSERT INTO layout_cost_t SELECT g, 1 FROM generate_series(1, 1000) AS g;
INSERT INTO layout_cost_t SELECT g, 3 FROM generate_series(2001, 3000) AS g;
ANALYZE layout_cost_t;

-- Identity partition prunes by layout regardless of physical correlation.
SELECT round((pg_temp.scan_cost('SELECT id FROM layout_cost_t WHERE part = 2')
              / pg_temp.scan_cost('SELECT id FROM layout_cost_t'))::numeric, 4)
       AS scanned_fraction;

-- Min/max statistics at correlation 1/16 spread one qualifying unit over all 4.
SELECT round((pg_temp.scan_cost('SELECT id FROM layout_cost_t WHERE id = 1500')
              / pg_temp.scan_cost('SELECT id FROM layout_cost_t'))::numeric, 4)
       AS scanned_fraction;

-- Eight files: part 1 holds ids 1-4000 in 4 files, part 2 holds 4001-8000 in
-- 4 more, ids in insertion order (correlation 1).
CREATE TABLE combined_cost_t (id integer, part integer)
PARTITION BY LIST (part) USING iceberg;
INSERT INTO combined_cost_t SELECT g, 1 FROM generate_series(1, 1000) AS g;
INSERT INTO combined_cost_t SELECT g, 1 FROM generate_series(1001, 2000) AS g;
INSERT INTO combined_cost_t SELECT g, 1 FROM generate_series(2001, 3000) AS g;
INSERT INTO combined_cost_t SELECT g, 1 FROM generate_series(3001, 4000) AS g;
INSERT INTO combined_cost_t SELECT g, 2 FROM generate_series(4001, 5000) AS g;
INSERT INTO combined_cost_t SELECT g, 2 FROM generate_series(5001, 6000) AS g;
INSERT INTO combined_cost_t SELECT g, 2 FROM generate_series(6001, 7000) AS g;
INSERT INTO combined_cost_t SELECT g, 2 FROM generate_series(7001, 8000) AS g;
ANALYZE combined_cost_t;

-- Statistics prune only the units layout keeps: part = 1 keeps 4 of 8 units,
-- and id <= 2400 (selectivity 0.3) fills ceil(4 * 0.3) = 2 of those 4 -> 0.25.
SELECT round((pg_temp.scan_cost('SELECT id FROM combined_cost_t
                                 WHERE part = 1 AND id <= 2400')
              / pg_temp.scan_cost('SELECT id FROM combined_cost_t'))::numeric, 4)
       AS scanned_fraction;

RESET cpu_tuple_cost;
RESET cpu_operator_cost;
DROP FUNCTION pg_temp.scan_cost(text);

--
-- Cleanup
--

RESET lagodb.query_offload_mode;
RESET search_path;

DROP SCHEMA customscan_pushdown_test CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
