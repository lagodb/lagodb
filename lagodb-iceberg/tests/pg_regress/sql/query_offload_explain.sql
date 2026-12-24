--
-- QUERY_OFFLOAD_EXPLAIN
--
-- What EXPLAIN shows for a query-offload plan on managed Iceberg tables: the
-- text layout and the options that control it, ANALYZE metrics, the
-- structured JSON form, runtime bindings displayed in their PlannerInfo
-- scope, offload plans that never start, the join tree DataFusion keeps, and
-- the labels of window results the engine computes.
--
-- Scope vs. sibling regression suites:
--   * query_offload_explain.sql covers the EXPLAIN contract of offloaded
--     plans across query shapes.
--   * query_offload_parallel.sql covers parallel admission, worker metrics
--     and the scan filters each scan operator negotiates.
--   * query_offload_foreign_tables.sql covers foreign Iceberg tables.
--   * Operator semantics and the plan shapes that guard them live in the
--     focused join, aggregate, window and composition suites.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA query_offload_explain;
SET search_path = query_offload_explain, public;
\i include/explain_text.sql

SET lagodb.query_batch_rows = 2;
SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_mode = 'force';

CREATE TABLE lhs (
    id integer,
    key integer,
    value integer
) USING iceberg;

CREATE TABLE rhs (
    key integer,
    value integer
) USING iceberg;

INSERT INTO lhs VALUES (1, 1, 10), (2, 2, 20), (3, 2, 30);
INSERT INTO rhs VALUES (1, 100), (2, 200);

-- ============================================================================
-- Text layout and EXPLAIN options.
-- ============================================================================

-- Default output is one logical tree without configuration, internal IDs or
-- projection details. COSTS OFF removes every provider estimate.
EXPLAIN (COSTS OFF)
SELECT count(*) FROM lhs WHERE id = 1;

-- Provider estimates are attached to the corresponding scan only when costs
-- are requested. Provider cost components remain VERBOSE diagnostics.
EXPLAIN (COSTS ON)
SELECT count(*) FROM lhs WHERE id = 1;

EXPLAIN (VERBOSE, COSTS ON)
SELECT count(*) FROM lhs WHERE id = 1;

-- VERBOSE may expose stable runtime-binding slots, but never the IR's
-- `$valueN` spelling or `#N` output identities.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT id, count(*)
FROM lhs
GROUP BY id
ORDER BY id
LIMIT 1 OFFSET 1;

-- Join children and their relation aliases occupy one PostgreSQL Plans tree.
EXPLAIN (COSTS OFF)
SELECT l.key, count(*)
FROM lhs AS l
JOIN rhs AS r USING (key)
GROUP BY l.key
ORDER BY l.key;

-- Headings and expressions use PostgreSQL identifier quoting rather than
-- concatenating raw relation aliases.
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM lhs AS "Left Side"
JOIN rhs AS "Right Side" ON "Left Side".key = "Right Side".key;

-- Zero fallback counts stay hidden; a real PostgreSQL evaluator boundary is
-- shown without an aggregate or join summary inventory.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT count(*) FILTER (WHERE random() >= 0) FROM lhs;

-- ============================================================================
-- ANALYZE metrics.
-- ============================================================================

-- Actual metrics survive COSTS OFF, are attached to their scan leaves, and
-- exclude timing when PostgreSQL requests TIMING OFF.
SELECT pg_temp.explain_text($$
SELECT l.key, count(*)
FROM lhs AS l
JOIN rhs AS r USING (key)
GROUP BY l.key
ORDER BY l.key
$$, analyze_plan => true, mask_local_memory => true);

-- Engine physical diagnostics are restricted to ANALYZE VERBOSE.
SELECT pg_temp.explain_text($$
SELECT l.key, count(*)
FROM lhs AS l
JOIN rhs AS r USING (key)
GROUP BY l.key
ORDER BY l.key
$$, analyze_plan => true, verbose_plan => true, mask_local_memory => true);

-- Like JIT timing, engine setup time appears only when EXPLAIN collects
-- timing.
SELECT ln FROM pg_temp.explain_text($$
SELECT key, count(*) FROM lhs GROUP BY key
$$, analyze_plan => true, timing => true) AS ln
WHERE ln ~ 'Setup Time';

-- A metadata COUNT produces its result without opening a data-file reader.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*) FROM lhs
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Actual Input (Batches|Rows):';

-- An uncommitted data-file delta has no exact file total, so the optional
-- pruned-files metric stays absent instead of presenting a misleading zero.
BEGIN;
INSERT INTO lhs VALUES (4, 3, 40);
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*) FROM lhs WHERE id = 1
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Data Files (Selected|Pruned):';
ROLLBACK;

-- The scan's WHERE reaches the provider even under HAVING, which prunes the
-- data file whose bounds exclude it.
CREATE TABLE two_files (id integer, key integer) USING iceberg;
INSERT INTO two_files VALUES (1, 1), (2, 1);
INSERT INTO two_files VALUES (11, 2), (12, 2);
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT key, count(*) FROM two_files WHERE id > 10 GROUP BY key HAVING count(*) > 1
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Data Files (Selected|Pruned):';

-- A serial ungrouped MIN keeps its partial stage, whose dynamic filter reaches
-- the scan. Both files hold the smallest id, so the row group statistics of
-- whichever file the scan reads second prune all of its rows.
CREATE TABLE min_files (id integer, key integer) USING iceberg;
INSERT INTO min_files VALUES (1, 1), (2, 1);
INSERT INTO min_files VALUES (1, 2), (3, 2);
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT min(id) FROM min_files WHERE key > 0
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Actual Input Rows:';

-- A volatile function the engine evaluates turns dynamic filters off:
-- nextval() runs for every row the scan reads.
CREATE SEQUENCE min_draws;
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT min(id) FILTER (WHERE nextval('min_draws') > 0) FROM min_files WHERE key > 0
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Actual Input Rows:';
SELECT currval('min_draws') AS draws;

-- A TopK over a join on one probe-side key sorted NULLS FIRST: once every row
-- it holds is NULL, its dynamic filter is constant false, as no later row can
-- enter it, and the probe scan ends after the batch that filled it, without
-- reading the next batch of the same file.
CREATE TABLE null_first (v integer, k integer) USING iceberg;
CREATE TABLE null_first_key (k integer) USING iceberg;
INSERT INTO null_first VALUES (NULL, 1), (NULL, 1), (1, 1), (2, 1);
INSERT INTO null_first_key VALUES (1);
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT nf.v FROM null_first AS nf JOIN null_first_key AS nk ON nk.k = nf.k
ORDER BY nf.v NULLS FIRST LIMIT 2
$$, analyze_plan => true) AS ln
WHERE ln ~ 'Execution Mode:|Table Scan on|Actual Input Rows:';
SELECT nf.v FROM null_first AS nf JOIN null_first_key AS nk ON nk.k = nf.k
ORDER BY nf.v NULLS FIRST LIMIT 2;

-- ============================================================================
-- Structured output.
-- ============================================================================

-- JSON nests every node in the main Plans tree, with no competing relation
-- tree, and keeps native numeric property types: numbers print unquoted.
-- Strict paths visit each array element once.
SELECT jsonb_path_query_array(plan, 'strict $[0].Plan.Plans.**."Node Type"')
           AS node_types,
       plan #> '{0,Plan,Relation Tree}' AS relation_tree,
       plan #> '{0,Plan,Table Scans}' AS table_scans,
       jsonb_path_query_array(plan, 'strict $.**."Estimated Rows Read"')
           AS estimated_rows_read,
       jsonb_path_query_array(plan, 'strict $.**."Scan ID"')
           AS scan_ids
FROM pg_temp.explain_json($$
SELECT l.key, count(*) FROM lhs AS l JOIN rhs AS r USING (key) GROUP BY l.key
$$, 'VERBOSE, COSTS ON') AS document(plan);

-- A NULL-aware anti join contributes a custom boolean property. COSTS OFF
-- removes estimates from structured output as well as text output.
SELECT jsonb_path_query_first(plan, '$.**."Null Aware"') AS null_aware,
       jsonb_path_query_first(plan, '$.**."Estimated Rows Read"')
           AS estimated_rows_read
FROM pg_temp.explain_json($$
SELECT l.id FROM lhs AS l WHERE l.key NOT IN (SELECT r.key FROM rhs AS r)
$$, 'COSTS OFF') AS document(plan);

-- TIMING controls engine duration metrics independently of actual counters;
-- the timed metric is a number, whose wall-clock value is not shown.
SELECT jsonb_typeof(jsonb_path_query_first(
           timed, '$.**."Metric: elapsed_compute"')) AS timed_elapsed_compute,
       jsonb_path_query_first(untimed, '$.**."Metric: elapsed_compute"')
           AS untimed_elapsed_compute
FROM pg_temp.explain_json(
    'SELECT count(id) FROM lhs',
    'ANALYZE, VERBOSE, COSTS OFF, TIMING ON, SUMMARY OFF'
) AS timed_plan(timed)
CROSS JOIN pg_temp.explain_json(
    'SELECT count(id) FROM lhs',
    'ANALYZE, VERBOSE, COSTS OFF, TIMING OFF, SUMMARY OFF'
) AS untimed_plan(untimed);

-- ============================================================================
-- Runtime bindings in their PlannerInfo scope.
-- ============================================================================

-- varchar -> text is a binary-compatible RelabelType around the generic
-- Param. Both the displayed binding and execution keep that boundary.
CREATE TABLE labels (label text COLLATE "C") USING iceberg;
INSERT INTO labels VALUES ('east'), ('west'), ('east');
SET plan_cache_mode = force_generic_plan;
PREPARE relabel (varchar) AS
SELECT count(*) FROM labels WHERE label = $1;
EXPLAIN (VERBOSE, COSTS OFF) EXECUTE relabel('east');
EXECUTE relabel('east');
EXECUTE relabel(NULL);
DEALLOCATE relabel;

-- Identical PARAM_EXTERN expressions in the main query and a lifted NOT IN
-- SubPlan belong to separate PlannerInfo scopes and binding slots, and each
-- display uses its own slot rather than the first structural match.
PREPARE scoped (int) AS
SELECT l.id FROM lhs AS l
WHERE l.id >= $1 AND l.id NOT IN (
    SELECT scoped.id FROM lhs AS scoped WHERE scoped.id > $1
) ORDER BY l.id;
EXPLAIN (VERBOSE, COSTS OFF) EXECUTE scoped(2);
EXECUTE scoped(2);
EXECUTE scoped(1);
DEALLOCATE scoped;
RESET plan_cache_mode;

-- PostgreSQL pulls up this LATERAL subquery. The unparameterized offload is
-- the inner side of a Nested Loop and restarts its NOT IN join on each
-- rescan; the lifted SubPlan's local column stays a column in its filters,
-- and the scan metrics of every rescan agree.
CREATE TEMP TABLE outer_ids (id integer);
INSERT INTO outer_ids VALUES (1), (2);
SET enable_hashjoin = off;
SET enable_mergejoin = off;
SET enable_material = off;
SELECT scan->>'Filter' AS scoped_filter,
       scan->>'Pushed Filter' AS scoped_pushed_filter,
       scan->'Data Files Pruned' AS scoped_files_pruned,
       jsonb_path_query_first(plan,
           '$[0].Plan.** ? (@."Custom Plan Provider" == "LagoDB Query Offload")')
           ->'Actual Loops' AS offload_loops,
       (SELECT sum((node->>'Metric: planned_files')::int)
        FROM jsonb_path_query(plan,
            'strict $[0].Plan.** ? (@."Node Type" == "ExternalTableScanExec")')
            AS node) AS planned_files,
       (SELECT sum((node->>'Data Files Selected')::int)
        FROM jsonb_path_query(plan,
            'strict $[0].Plan.** ? (@."Node Type" == "Table Scan")') AS node)
           AS selected_files
FROM pg_temp.explain_json($$
SELECT nested.id FROM outer_ids AS o
CROSS JOIN LATERAL (
    SELECT l.id FROM lhs AS l
    JOIN rhs AS r ON l.key = r.key
    WHERE l.id = o.id AND l.id NOT IN (
        SELECT scoped.id FROM lhs AS scoped WHERE scoped.id > 2
    )
) AS nested ORDER BY nested.id
$$, 'ANALYZE, VERBOSE, COSTS OFF, TIMING OFF, SUMMARY OFF') AS document(plan)
CROSS JOIN LATERAL jsonb_path_query_first(plan,
    '$[0].Plan.** ? (@."Node Type" == "Table Scan" && @."Alias" == "scoped")')
    AS scan;

SELECT nested.id FROM outer_ids AS o
CROSS JOIN LATERAL (
    SELECT l.id FROM lhs AS l
    JOIN rhs AS r ON l.key = r.key
    WHERE l.id = o.id AND l.id NOT IN (
        SELECT scoped.id FROM lhs AS scoped WHERE scoped.id > 2
    )
) AS nested ORDER BY nested.id;
RESET enable_hashjoin;
RESET enable_mergejoin;
RESET enable_material;
DROP TABLE outer_ids;

-- ============================================================================
-- Offload plans that never start.
-- ============================================================================

-- Closing or aborting an unfetched cursor releases its Begin-bound sources
-- without preparing a physical plan.
BEGIN;
DECLARE unstarted_offload NO SCROLL CURSOR FOR SELECT id FROM lhs;
CLOSE unstarted_offload;
COMMIT;
BEGIN;
DECLARE aborted_offload NO SCROLL CURSOR FOR SELECT id FROM lhs;
ROLLBACK;

-- The UNION ALL stays in PostgreSQL. LIMIT stops after its first branch, so
-- EXPLAIN describes the offload child that never ran, without an engine plan.
SELECT pg_temp.explain_text($$
SELECT 0::bigint AS id UNION ALL SELECT sum(id) FROM lhs LIMIT 1
$$, analyze_plan => true, verbose_plan => true);

-- ============================================================================
-- Join tree.
-- ============================================================================

-- PostgreSQL joins the two small tables first and the fact table last.
-- DataFusion keeps that join tree rather than rebuilding it left-deep from
-- the first table it reads.
CREATE TABLE fact (id integer, dim_id integer) USING iceberg;
CREATE TABLE dim (id integer, tag_id integer) USING iceberg;
CREATE TABLE tag (id integer, name text) USING iceberg;
INSERT INTO fact SELECT g, g % 20 FROM generate_series(1, 2000) AS g;
INSERT INTO dim SELECT g, g % 10 FROM generate_series(1, 20) AS g;
INSERT INTO tag SELECT g, 'tag-' || g FROM generate_series(0, 9) AS g;
ANALYZE fact;
ANALYZE dim;
ANALYZE tag;
SELECT rtrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*)
FROM fact f
JOIN dim d ON f.dim_id = d.id
JOIN tag t ON d.tag_id = t.id
WHERE t.name = 'tag-3'
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Hash Join|Table Scan on|Details: (HashJoinExec|ExternalTableScanExec)';

SELECT count(*) AS rows
FROM fact f
JOIN dim d ON f.dim_id = d.id
JOIN tag t ON d.tag_id = t.id
WHERE t.name = 'tag-3';

-- Without an aggregate, the join itself is the offloaded relation. It keeps the
-- pair PostgreSQL chose, not the first one PostgreSQL tried.
EXPLAIN (COSTS OFF)
SELECT f.id, d.id, t.name
FROM fact f
JOIN dim d ON f.dim_id = d.id
JOIN tag t ON d.tag_id = t.id
WHERE t.name = 'tag-3';

-- ============================================================================
-- Window results the engine computes.
-- ============================================================================

-- EXPLAIN deparses a window result from the CustomScan's scan tuple, which
-- labels it as a call of the window function without OVER; the engine plan
-- shows the window.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT key, id, rank() OVER (PARTITION BY key ORDER BY value DESC) AS rk
FROM lhs;

-- PostgreSQL divides the aggregate by the window result above the
-- CustomScan, and its Sort orders by that quotient.
EXPLAIN (COSTS OFF)
SELECT key, id,
       sum(value) * 100 / sum(sum(value)) OVER (PARTITION BY key) AS share
FROM lhs
GROUP BY key, id
ORDER BY key, share, id;

-- A UNION ALL branch over a heap table keeps PostgreSQL's Append, so the
-- window branch's CustomScan sits below a SubqueryScan inside it.
CREATE TABLE heap_ranks (key integer, rk bigint);
EXPLAIN (VERBOSE, COSTS OFF)
SELECT key, rank() OVER (ORDER BY value) AS rk FROM lhs
UNION ALL
SELECT key, rk FROM heap_ranks;

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET lagodb.query_offload_mode;
RESET lagodb.customscan_mode;
RESET lagodb.query_batch_rows;
RESET search_path;
DROP FUNCTION pg_temp.explain_json(text, text);
DROP FUNCTION pg_temp.explain_text(text, boolean, boolean, boolean, boolean, boolean);
DROP SCHEMA query_offload_explain CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
