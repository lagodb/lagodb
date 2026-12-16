--
-- CUSTOMSCAN PLANNING
--
-- Managed Iceberg CustomScan path eligibility, security and join-clause
-- movability gates, scan-tuple projection layouts, plan-reference (rtoffset)
-- remapping, and native Table AM SeqScan fallback.
--
-- Scope and boundaries:
--   - Managed tables (USING iceberg) only; foreign Iceberg tables use the
--     FDW planner (iceberg_fdw_*.sql).
--   - Predicate pushdown coverage, conservative pruning, and path costing
--     live in customscan_pushdown.sql.
--   - Parameterized paths, PARAM_EXTERN/PARAM_EXEC binding, and rescan
--     pruning live in customscan_parameters.sql.
--   - Full DML semantics, COPY, and inheritance DDL live in
--     iceberg_writes.sql and table_ddl.sql.
--   - Upper query offload is disabled to isolate relation-level CustomScan
--     planning.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;

CREATE SCHEMA customscan_planning_test;
SET search_path = customscan_planning_test, public;

SET lagodb.query_offload_mode = 'off';
SET lagodb.customscan_mode = 'force';

--
-- Eligibility gates: DML targets, rowmarks, TABLESAMPLE, system columns,
-- and inheritance
--

CREATE TABLE dml_lake (
    k integer,
    v integer
) USING iceberg;
INSERT INTO dml_lake VALUES (1, 100), (2, 200), (3, 300);

CREATE TABLE dml_other (
    k integer,
    v integer
);
INSERT INTO dml_other VALUES (1, 0), (2, 0);

-- Managed DML targets plan ModifyTarget CustomScans under force mode and
-- fall back to native SeqScan when CustomScan is disabled.
EXPLAIN (COSTS OFF)
UPDATE dml_lake SET v = v + 1 WHERE k = 1;

SET lagodb.customscan_mode = 'off';
EXPLAIN (COSTS OFF)
UPDATE dml_lake SET v = v + 1 WHERE k = 1;
SET lagodb.customscan_mode = 'force';

EXPLAIN (COSTS OFF)
DELETE FROM dml_lake WHERE k = 1;

EXPLAIN (COSTS OFF)
MERGE INTO dml_lake AS t
USING (VALUES (1, 999)) AS s(k, v)
ON t.k = s.k
WHEN MATCHED THEN UPDATE SET v = s.v;

-- Rowmarks (UPDATE ... FROM source, FOR UPDATE, FOR SHARE) reject
-- CustomScan even under force mode.
EXPLAIN (COSTS OFF)
UPDATE dml_other AS o
SET v = l.v
FROM dml_lake AS l
WHERE o.k = l.k;

EXPLAIN (COSTS OFF)
SELECT k, v FROM dml_lake WHERE k = 1 FOR UPDATE;

EXPLAIN (COSTS OFF)
SELECT k, v FROM dml_lake WHERE k = 1 FOR SHARE;

-- TABLESAMPLE rejects CustomScan and keeps PostgreSQL's Sample Scan.
EXPLAIN (COSTS OFF)
SELECT k, v FROM dml_lake TABLESAMPLE SYSTEM (50);

-- Heap-specific system columns reject CustomScan (tableoid stays eligible
-- and is covered with projection layouts below).
EXPLAIN (COSTS OFF)
SELECT ctid FROM dml_lake WHERE k = 1;

EXPLAIN (COSTS OFF)
SELECT xmin, xmax FROM dml_lake WHERE k = 1;

-- Inheritance rejects the inh = true parent RTE so PostgreSQL expands the
-- parent into member CustomScans under Append (SELECT) and ModifyTable (DML).
CREATE TABLE inh_parent (k integer, v integer) USING iceberg;
CREATE TABLE inh_child () INHERITS (inh_parent) USING iceberg;
INSERT INTO inh_parent VALUES (1, 10);
INSERT INTO inh_child VALUES (2, 20);

EXPLAIN (COSTS OFF)
SELECT k, v FROM inh_parent ORDER BY k;

EXPLAIN (COSTS OFF)
UPDATE inh_parent SET v = v + 1 WHERE k >= 1;

UPDATE inh_parent SET v = v + 1 WHERE k >= 1;
SELECT k, v FROM inh_parent ORDER BY k;

DELETE FROM inh_parent WHERE k = 1;
SELECT k, v FROM inh_parent ORDER BY k;

--
-- Row-level security, security barriers, and join-clause movability
--

CREATE TABLE sm_lake (
    k integer,
    payload text
) USING iceberg;
INSERT INTO sm_lake VALUES
    (1, 'one'),
    (2, 'two'),
    (3, 'three'),
    (4, 'four'),
    (5, 'five');

CREATE TABLE sm_other (
    k integer,
    v integer
) USING iceberg;
INSERT INTO sm_other VALUES
    (1, 100),
    (3, 3),
    (5, 500);

-- RLS attaches security_level = 0 quals to baserestrictinfo while query
-- WHERE clauses carry security_level = 1. restriction_is_securely_promotable
-- allows leakproof (k <= 4) to push down, blocks non-leakproof OR widening
-- on ((k = 1 AND 1 / (k - 1) = 0) OR k = 4), and preserves RLS-first qual
-- ordering so hidden row k = 1 never triggers division by zero.
CREATE ROLE customscan_planning_rls_user;
GRANT USAGE ON SCHEMA customscan_planning_test TO customscan_planning_rls_user;
GRANT SELECT ON sm_lake TO customscan_planning_rls_user;
ALTER TABLE sm_lake ENABLE ROW LEVEL SECURITY;
CREATE POLICY sm_lake_even ON sm_lake FOR SELECT USING (k % 2 = 0);

SET ROLE customscan_planning_rls_user;
EXPLAIN (COSTS OFF)
SELECT k, payload
FROM sm_lake
WHERE k <= 4
  AND ((k = 1 AND (1 / (k - 1)) = 0) OR k = 4)
ORDER BY k;

SELECT k, payload
FROM sm_lake
WHERE k <= 4
  AND ((k = 1 AND (1 / (k - 1)) = 0) OR k = 4)
ORDER BY k;
RESET ROLE;

ALTER TABLE sm_lake DISABLE ROW LEVEL SECURITY;
DROP POLICY sm_lake_even ON sm_lake;
REVOKE SELECT ON sm_lake FROM customscan_planning_rls_user;
REVOKE USAGE ON SCHEMA customscan_planning_test FROM customscan_planning_rls_user;
DROP ROLE customscan_planning_rls_user;

-- A security_barrier view keeps non-leakproof outer predicates above the
-- Subquery Scan while pushing the inner barrier predicate to CustomScan.
CREATE VIEW sm_secure_view
    WITH (security_barrier = true)
    AS SELECT k, payload FROM sm_lake WHERE k >= 2;

EXPLAIN (COSTS OFF)
SELECT k, payload
FROM sm_secure_view
WHERE (1 / (k - 1)) = 1
ORDER BY k;

SELECT k, payload
FROM sm_secure_view
WHERE (1 / (k - 1)) = 1
ORDER BY k;

-- In a Nested Loop Left Join, join_clause_is_movable_to keeps other.k = lake.k
-- off the non-nullable outer lake scan while allowing parameterization of the
-- nullable inner other scan, preserving NULL-extended rows for keys 2 and 4.
SET enable_hashjoin = off;
SET enable_mergejoin = off;
SET enable_material = off;

EXPLAIN (COSTS OFF)
SELECT lake.k AS lk, lake.payload, other.k AS ok, other.v
FROM sm_lake lake
LEFT JOIN sm_other other ON other.k = lake.k
ORDER BY lake.k, other.k;

SELECT lake.k AS lk, lake.payload, other.k AS ok, other.v
FROM sm_lake lake
LEFT JOIN sm_other other ON other.k = lake.k
ORDER BY lake.k, other.k;

RESET enable_hashjoin;
RESET enable_mergejoin;
RESET enable_material;

-- LATERAL back-reference: sub laterally depends on l (l.lateral_referencers),
-- so join_clause_is_movable_to blocks moving l.k = sub.v onto l.
EXPLAIN (COSTS OFF)
SELECT l.k, l.payload, sub.v
FROM sm_lake l,
LATERAL (
    SELECT v
    FROM sm_other o
    WHERE o.k = l.k
    OFFSET 0
) sub
WHERE l.k >= 0
  AND l.k = sub.v
ORDER BY l.k, sub.v;

SELECT l.k, l.payload, sub.v
FROM sm_lake l,
LATERAL (
    SELECT v
    FROM sm_other o
    WHERE o.k = l.k
    OFFSET 0
) sub
WHERE l.k >= 0
  AND l.k = sub.v
ORDER BY l.k, sub.v;

--
-- Projection layouts, dropped columns, tableoid, and SubPlan Vars
--

-- Drop a middle text column to create an attno gap and test dropped-varlena
-- NULL handling alongside narrow, row-only, and relation-shaped scan slots.
CREATE TABLE proj_lake (
    id integer,
    dropped_note text,
    label text,
    amount integer,
    score integer
) USING iceberg;
INSERT INTO proj_lake VALUES
    (1, 'drop_1', 'alpha', 10, 100),
    (2, 'drop_2', 'beta',  20, 200),
    (3, 'drop_3', 'gamma', 30, 300),
    (4, 'drop_4', 'delta', 40, 400);
ALTER TABLE proj_lake DROP COLUMN dropped_note;

SELECT attname, attnum, attisdropped
FROM pg_attribute
WHERE attrelid = 'proj_lake'::regclass AND attnum > 0
ORDER BY attnum;

-- RowOnly layout: no user column appears in targetlist, qual, or custom_exprs.
EXPLAIN (COSTS OFF)
SELECT count(*) FROM proj_lake;
SELECT count(*) FROM proj_lake;

-- ProjectedBase across the attno gap: reordered projection, SELECT *,
-- residual-only columns, CoalesceExpr targetlist, and CaseExpr residual.
EXPLAIN (COSTS OFF)
SELECT amount, id FROM proj_lake WHERE id <= 3 ORDER BY id;
SELECT amount, id FROM proj_lake WHERE id <= 3 ORDER BY id;

SELECT * FROM proj_lake WHERE id >= 1 ORDER BY id;

SELECT id
FROM proj_lake
WHERE id >= 1 AND lower(label) = 'gamma'
ORDER BY id;

SELECT coalesce(label, '') AS safe_label
FROM proj_lake
WHERE id = 4;

SELECT amount
FROM proj_lake
WHERE id >= 1
  AND CASE WHEN amount >= 0 THEN lower(label) ELSE '' END = 'alpha'
ORDER BY amount;

-- Relation layout (whole-row Var): dropped text column must read as NULL in
-- both CustomScan and Table AM SeqScan slots.
EXPLAIN (COSTS OFF)
SELECT t FROM proj_lake t WHERE id <= 2 ORDER BY id;
SELECT t FROM proj_lake t WHERE id <= 2 ORDER BY id;

SET lagodb.customscan_mode = 'off';
SELECT t FROM proj_lake t WHERE id <= 2 ORDER BY id;
SET lagodb.customscan_mode = 'force';

-- Relation layout with storage-column pruning (tableoid): reads only the
-- referenced user columns in both targetlist and residual quals.
EXPLAIN (COSTS OFF)
SELECT tableoid::regclass AS tbl, id, amount
FROM proj_lake
WHERE id >= 1
ORDER BY id;
SELECT tableoid::regclass AS tbl, id, amount
FROM proj_lake
WHERE id >= 1
ORDER BY id;

SELECT tableoid::regclass AS tbl, id
FROM proj_lake
WHERE id >= 1 AND amount > 25
ORDER BY id;

-- NOT IN retains a SubPlan for NULL semantics; its relation-local Vars must
-- be remapped in both ProjectedBase and tableoid (Relation) layouts.
CREATE TABLE subplan_helper (x integer);
INSERT INTO subplan_helper VALUES (1), (3);

EXPLAIN (COSTS OFF)
SELECT id
FROM proj_lake
WHERE id >= 1
  AND amount NOT IN (SELECT x * 10 FROM subplan_helper)
ORDER BY id;
SELECT id
FROM proj_lake
WHERE id >= 1
  AND amount NOT IN (SELECT x * 10 FROM subplan_helper)
ORDER BY id;

EXPLAIN (COSTS OFF)
SELECT tableoid::regclass AS tbl, id, label
FROM proj_lake
WHERE id >= 1
  AND id NOT IN (SELECT x FROM subplan_helper)
ORDER BY id;
SELECT tableoid::regclass AS tbl, id, label
FROM proj_lake
WHERE id >= 1
  AND id NOT IN (SELECT x FROM subplan_helper)
ORDER BY id;

--
-- Plan-reference remapping (rtoffset) through nested queries
--

-- Two data files exercise predicate binding and pruning after setrefs
-- remaps scan-relation RTIs.
CREATE TABLE rto_lake (
    k integer,
    payload text
) USING iceberg;
INSERT INTO rto_lake SELECT g, 'lake_' || g FROM generate_series(1, 5) AS g;
INSERT INTO rto_lake SELECT g, 'lake_' || g FROM generate_series(100, 105) AS g;

CREATE TABLE rto_outer (id integer);
INSERT INTO rto_outer VALUES (3), (50), (102);

-- OFFSET 0 subquery (rtoffset = 1).
EXPLAIN (COSTS OFF)
SELECT sub.k, sub.payload
FROM (
    SELECT k, payload
    FROM rto_lake
    WHERE k = 102
    OFFSET 0
) sub
ORDER BY sub.k, sub.payload;

SELECT sub.k, sub.payload
FROM (
    SELECT k, payload
    FROM rto_lake
    WHERE k = 102
    OFFSET 0
) sub
ORDER BY sub.k, sub.payload;

-- MATERIALIZED CTE (rtoffset = 1).
EXPLAIN (COSTS OFF)
WITH lake_cte AS MATERIALIZED (
    SELECT k, payload FROM rto_lake WHERE k = 3
)
SELECT k, payload FROM lake_cte ORDER BY k, payload;

WITH lake_cte AS MATERIALIZED (
    SELECT k, payload FROM rto_lake WHERE k = 3
)
SELECT k, payload FROM lake_cte ORDER BY k, payload;

-- MATERIALIZED CTE inside an OFFSET 0 subquery (nested rtoffset = 2).
EXPLAIN (COSTS OFF)
SELECT outer_sub.k, outer_sub.payload
FROM (
    WITH inner_cte AS MATERIALIZED (
        SELECT k, payload FROM rto_lake WHERE k = 102
    )
    SELECT k, payload FROM inner_cte
    OFFSET 0
) outer_sub
ORDER BY outer_sub.k, outer_sub.payload;

SELECT outer_sub.k, outer_sub.payload
FROM (
    WITH inner_cte AS MATERIALIZED (
        SELECT k, payload FROM rto_lake WHERE k = 102
    )
    SELECT k, payload FROM inner_cte
    OFFSET 0
) outer_sub
ORDER BY outer_sub.k, outer_sub.payload;

-- LATERAL OFFSET 0 wrapper: combines rtoffset remapping with PARAM_EXEC
-- rescanning across both files and a missing key (50).
EXPLAIN (COSTS OFF)
SELECT o.id, sub.k, sub.payload
FROM rto_outer o,
LATERAL (
    SELECT k, payload
    FROM rto_lake
    WHERE k = o.id
    OFFSET 0
) sub
ORDER BY o.id, sub.k, sub.payload;

SELECT o.id, sub.k, sub.payload
FROM rto_outer o,
LATERAL (
    SELECT k, payload
    FROM rto_lake
    WHERE k = o.id
    OFFSET 0
) sub
ORDER BY o.id, sub.k, sub.payload;

--
-- Native Table AM SeqScan lifecycle (customscan_mode = 'off')
--

SET lagodb.customscan_mode = 'off';

-- Empty managed table scan (no snapshot / no data files).
CREATE TABLE empty_seqscan_lake (id integer) USING iceberg;
EXPLAIN (COSTS OFF)
SELECT id FROM empty_seqscan_lake;
SELECT id FROM empty_seqscan_lake;

-- Unparameterized Nested Loop Left Join rescans the inner SeqScan directly
-- across every outer row without Materialize shielding scan_rescan.
SET enable_hashjoin = off;
SET enable_mergejoin = off;
SET enable_material = off;

EXPLAIN (COSTS OFF)
SELECT o.id, l.k, l.payload
FROM rto_outer o
LEFT JOIN rto_lake l ON l.k = o.id
ORDER BY o.id, l.k;

SELECT o.id, l.k, l.payload
FROM rto_outer o
LEFT JOIN rto_lake l ON l.k = o.id
ORDER BY o.id, l.k;

RESET enable_material;
RESET enable_mergejoin;
RESET enable_hashjoin;

-- ExecSupportsBackwardScan treats SeqScan as backward-capable, so a SCROLL
-- cursor reaches scan_getnextslot(Backward) directly and must be rejected;
-- ORDER BY inserts Sort above the scan and supports backward fetches.
CREATE TABLE seqscan_cursor_lake (k integer) USING iceberg;
INSERT INTO seqscan_cursor_lake VALUES (1), (2);

BEGIN;
DECLARE seq_scroll SCROLL CURSOR FOR SELECT k FROM seqscan_cursor_lake;
FETCH FORWARD 2 FROM seq_scroll;
FETCH BACKWARD 1 FROM seq_scroll;
ROLLBACK;

BEGIN;
DECLARE sorted_scroll SCROLL CURSOR FOR
SELECT k FROM seqscan_cursor_lake ORDER BY k;
FETCH ALL FROM sorted_scroll;
FETCH BACKWARD ALL FROM sorted_scroll;
CLOSE sorted_scroll;
COMMIT;

--
-- Cleanup
--

RESET lagodb.customscan_mode;
RESET lagodb.query_offload_mode;
RESET search_path;

DROP SCHEMA customscan_planning_test CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
