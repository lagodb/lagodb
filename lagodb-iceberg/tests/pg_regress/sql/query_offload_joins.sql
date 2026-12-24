--
-- QUERY_OFFLOAD_JOINS
--
-- Serial join semantics, key-type admission, parameterized inner-join rescans,
-- correlated scalar subquery decorrelation, grouped FROM subqueries, PostgreSQL
-- physical join normalization, and hash join build sides for managed Iceberg
-- query offload.
--
-- PostgreSQL 18 chooses Hash Right Semi Join and Hash Right Anti Join;
-- _1.out is the PostgreSQL 16-17 output (no right semi join). _2.out is the
-- PostgreSQL 15 output (no right semi or right anti join, and opposite
-- equivalence-class clause orientation on the parameterized nested-loop plan).
--
-- Scope vs. sibling regression suites:
--   * query_offload_joins.sql covers join types, key representations,
--     correlated scalar subqueries, grouped FROM subqueries, physical join
--     normalization, and hash join build sides on managed Iceberg tables.
--   * query_offload_composition.sql covers multi-operator join + aggregate +
--     ORDER BY/LIMIT composition, self joins, and character(n)/name keys.
--   * query_offload_grouping_sets.sql covers ROLLUP/GROUPING, keyless cross
--     joins, and computed derived-subquery exits.
--   * query_offload_ctes.sql covers CTEs, InitPlan handoff, and boolean
--     SubPlan LEFT MARK rewrites.
--   * query_offload_foreign_tables.sql, query_offload_parallel.sql, and
--     query_offload_spill.sql cover foreign tables, parallel execution, and
--     hash/sort-merge join spilling.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA query_offload_joins;
SET search_path = query_offload_joins, public;
\i include/explain_text.sql

SET lagodb.query_batch_rows = 2;
SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_mode = 'force';

CREATE TABLE join_left (
    id integer,
    key_i2 smallint,
    key_i4 integer,
    key_i8 bigint,
    key_bool boolean,
    key_date date,
    key_timestamp timestamp,
    key_timestamptz timestamptz,
    key_uuid uuid,
    key_numeric numeric(12, 2),
    key_text text,
    key_f4 real,
    key_f8 double precision,
    measure integer
) USING iceberg;

CREATE TABLE join_right (
    id integer,
    key_i2 smallint,
    key_i4 integer,
    key_i8 bigint,
    key_bool boolean,
    key_date date,
    key_timestamp timestamp,
    key_timestamptz timestamptz,
    key_uuid uuid,
    key_numeric numeric(12, 2),
    key_text text,
    key_f4 real,
    key_f8 double precision,
    measure integer
) USING iceberg;

INSERT INTO join_left VALUES
    (1, 1, 1, 10, true, DATE '2024-01-01',
     TIMESTAMP '2024-01-01 10:00:00', TIMESTAMPTZ '2024-01-01 10:00:00+00',
     UUID '00000000-0000-0000-0000-000000000001', 1.00, 'alpha',
     1.5, 10.5, 10),
    (2, 2, 2, 20, false, DATE '2024-01-02',
     TIMESTAMP '2024-01-02 10:00:00', TIMESTAMPTZ '2024-01-02 10:00:00+00',
     UUID '00000000-0000-0000-0000-000000000002', 2.00, 'beta',
     2.5, 20.5, 20),
    (3, 2, 2, 20, false, DATE '2024-01-02',
     TIMESTAMP '2024-01-02 10:00:00', TIMESTAMPTZ '2024-01-02 10:00:00+00',
     UUID '00000000-0000-0000-0000-000000000002', 2.00, 'beta',
     2.5, 20.5, 30),
    (4, 3, 3, 30, true, DATE '2024-01-03',
     TIMESTAMP '2024-01-03 10:00:00', TIMESTAMPTZ '2024-01-03 10:00:00+00',
     UUID '00000000-0000-0000-0000-000000000003', 3.00, 'gamma',
     3.5, 30.5, 40),
    (5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
     'NaN'::real, 'NaN'::double precision, 50),
    (6, 6, 6, 60, false, DATE '2024-01-06',
     TIMESTAMP '2024-01-06 10:00:00', TIMESTAMPTZ '2024-01-06 10:00:00+00',
     UUID '00000000-0000-0000-0000-000000000006', 6.00, 'zeta',
     6.5, 60.5, 60);

INSERT INTO join_right VALUES
    (101, 1, 1, 10, true, DATE '2024-01-01',
     TIMESTAMP '2024-01-01 10:00:00', TIMESTAMPTZ '2024-01-01 10:00:00+00',
     UUID '00000000-0000-0000-0000-000000000001', 1.00, 'alpha',
     1.5, 10.5, 100),
    (102, 2, 2, 20, false, DATE '2024-01-02',
     TIMESTAMP '2024-01-02 10:00:00', TIMESTAMPTZ '2024-01-02 10:00:00+00',
     UUID '00000000-0000-0000-0000-000000000002', 2.00, 'beta',
     2.5, 20.5, 200),
    (103, 2, 2, 20, false, DATE '2024-01-02',
     TIMESTAMP '2024-01-02 10:00:00', TIMESTAMPTZ '2024-01-02 10:00:00+00',
     UUID '00000000-0000-0000-0000-000000000002', 2.00, 'beta',
     2.5, 20.5, 300),
    (104, 4, 4, 40, true, DATE '2024-01-04',
     TIMESTAMP '2024-01-04 10:00:00', TIMESTAMPTZ '2024-01-04 10:00:00+00',
     UUID '00000000-0000-0000-0000-000000000004', 4.00, 'delta',
     4.5, 40.5, 400),
    (105, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
     'NaN'::real, 'NaN'::double precision, 500);

CREATE TABLE join_aux (
    key_i4 integer,
    label text COLLATE "C"
) USING iceberg;

INSERT INTO join_aux VALUES
    (1, 'aux-1'),
    (2, 'aux-2'),
    (4, 'aux-4');

-- ============================================================================
-- Inner joins, key representations, and non-equi joins.
-- ============================================================================

-- Multi-key int4/int8 identity, scan-local filter, ON residual, post-join
-- filter, duplicate fanout, and multi-batch VERBOSE EXPLAIN.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT l.id AS left_id, r.id AS right_id
FROM join_left AS l
JOIN join_right AS r
  ON l.key_i4 = r.key_i4
 AND l.key_i8 = r.key_i8
 AND l.measure < r.measure
WHERE l.id >= 2
  AND l.measure + r.measure >= 220
ORDER BY left_id, right_id;

SELECT l.id AS left_id, r.id AS right_id
FROM join_left AS l
JOIN join_right AS r
  ON l.key_i4 = r.key_i4
 AND l.key_i8 = r.key_i8
 AND l.measure < r.measure
WHERE l.id >= 2
  AND l.measure + r.measure >= 220
ORDER BY left_id, right_id;

-- Fixed-width integer, boolean, temporal, and UUID hash keys.
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches
FROM join_left AS l
JOIN join_right AS r
  ON l.key_i2 = r.key_i2
 AND l.key_bool = r.key_bool
 AND l.key_date = r.key_date
 AND l.key_timestamp = r.key_timestamp
 AND l.key_timestamptz = r.key_timestamptz
 AND l.key_uuid = r.key_uuid;

SELECT count(*) AS matches
FROM join_left AS l
JOIN join_right AS r
  ON l.key_i2 = r.key_i2
 AND l.key_bool = r.key_bool
 AND l.key_date = r.key_date
 AND l.key_timestamp = r.key_timestamp
 AND l.key_timestamptz = r.key_timestamptz
 AND l.key_uuid = r.key_uuid;

-- Fixed-scale numeric and deterministic-collation text hash keys.
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches
FROM join_left AS l
JOIN join_right AS r
  ON l.key_numeric = r.key_numeric
 AND l.key_text = r.key_text;

SELECT count(*) AS matches
FROM join_left AS l
JOIN join_right AS r
  ON l.key_numeric = r.key_numeric
 AND l.key_text = r.key_text;

-- Float join keys run in the engine: DataFusion folds -0 into +0 and keeps
-- NaN payloads apart. Both inputs store PostgreSQL's canonical NaN, so NaN
-- matches NaN (6 rows vs. 5 for NULL-excluding keys).
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches
FROM join_left AS l
JOIN join_right AS r
  ON l.key_f4 = r.key_f4
 AND l.key_f8 = r.key_f8;

SELECT count(*) AS matches
FROM join_left AS l
JOIN join_right AS r
  ON l.key_f4 = r.key_f4
 AND l.key_f8 = r.key_f8;

-- A non-equi inner join gets no invented equi key: it compares every pair as
-- a Nested Loop inside DataFusion.
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches
FROM join_left AS l
JOIN join_right AS r
  ON l.key_i4 < r.key_i4;

SELECT count(*) AS matches
FROM join_left AS l
JOIN join_right AS r
  ON l.key_i4 < r.key_i4;

-- An empty build side ends the upper join before it reads its probe side, a
-- join of its own, which must still release its scans.
SET join_collapse_limit = 1;
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows, sum(l.measure + r.measure) AS total
FROM join_left AS l
JOIN join_right AS r ON r.key_i4 = l.key_i4
JOIN join_aux AS a ON a.key_i4 = l.key_i4
WHERE a.label = 'none';

SELECT count(*) AS rows, sum(l.measure + r.measure) AS total
FROM join_left AS l
JOIN join_right AS r ON r.key_i4 = l.key_i4
JOIN join_aux AS a ON a.key_i4 = l.key_i4
WHERE a.label = 'none';
RESET join_collapse_limit;

-- A volatile join condition runs for each of the five pairs with equal keys,
-- whether it reads no column or compares the two sides.
CREATE SEQUENCE draws;
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches
FROM join_left AS l
JOIN join_right AS r ON l.key_i4 = r.key_i4 AND nextval('draws') <= 3;

SELECT count(*) AS matches
FROM join_left AS l
JOIN join_right AS r ON l.key_i4 = r.key_i4 AND nextval('draws') <= 3;
SELECT currval('draws');

EXPLAIN (COSTS OFF)
SELECT count(*) AS matches
FROM join_left AS l
JOIN join_right AS r
  ON l.key_i4 = r.key_i4 AND l.id - l.id + nextval('draws') = r.id - r.id + 8;

SELECT count(*) AS matches
FROM join_left AS l
JOIN join_right AS r
  ON l.key_i4 = r.key_i4 AND l.id - l.id + nextval('draws') = r.id - r.id + 8;
SELECT currval('draws');

-- An equality of expressions beside a volatile condition is still a hash key.
SELECT substring(ln FROM ' (HashJoinExec: .* on=\[[^]]*\])') AS join_keys
FROM pg_temp.explain_text($$
SELECT count(*) AS matches
FROM join_left AS l
JOIN join_right AS r ON l.id + 100 = r.id AND nextval('draws') > 0
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: HashJoinExec';

SELECT count(*) AS matches
FROM join_left AS l
JOIN join_right AS r ON l.id + 100 = r.id AND nextval('draws') > 0;
DROP SEQUENCE draws;

-- ============================================================================
-- Outer, semi, anti, and NULL-aware join semantics.
-- ============================================================================

EXPLAIN (COSTS OFF)
SELECT l.id AS left_id, r.id AS right_id
FROM join_left AS l
LEFT JOIN join_right AS r USING (key_i4)
ORDER BY left_id, right_id NULLS LAST;

SELECT l.id AS left_id, r.id AS right_id
FROM join_left AS l
LEFT JOIN join_right AS r USING (key_i4)
ORDER BY left_id, right_id NULLS LAST;

EXPLAIN (COSTS OFF)
SELECT l.id AS left_id, r.id AS right_id
FROM join_left AS l
RIGHT JOIN join_right AS r USING (key_i4)
ORDER BY right_id, left_id NULLS LAST;

SELECT l.id AS left_id, r.id AS right_id
FROM join_left AS l
RIGHT JOIN join_right AS r USING (key_i4)
ORDER BY right_id, left_id NULLS LAST;

EXPLAIN (COSTS OFF)
SELECT l.id AS left_id, r.id AS right_id
FROM join_left AS l
FULL JOIN join_right AS r USING (key_i4)
ORDER BY left_id NULLS LAST, right_id NULLS LAST;

SELECT l.id AS left_id, r.id AS right_id
FROM join_left AS l
FULL JOIN join_right AS r USING (key_i4)
ORDER BY left_id NULLS LAST, right_id NULLS LAST;

-- An outer join without an equality key declines query offload.
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches
FROM join_left AS l
LEFT JOIN join_right AS r
  ON l.key_i4 < r.key_i4;

EXPLAIN (COSTS OFF)
SELECT l.id
FROM join_left AS l
WHERE EXISTS (
    SELECT 1 FROM join_right AS r
    WHERE r.key_i4 = l.key_i4
)
ORDER BY l.id;

SELECT l.id
FROM join_left AS l
WHERE EXISTS (
    SELECT 1 FROM join_right AS r
    WHERE r.key_i4 = l.key_i4
)
ORDER BY l.id;

EXPLAIN (COSTS OFF)
SELECT l.id
FROM join_left AS l
WHERE NOT EXISTS (
    SELECT 1 FROM join_right AS r
    WHERE r.key_i4 = l.key_i4
)
ORDER BY l.id;

SELECT l.id
FROM join_left AS l
WHERE NOT EXISTS (
    SELECT 1 FROM join_right AS r
    WHERE r.key_i4 = l.key_i4
)
ORDER BY l.id;

-- A WHERE qual that still references the nullable side is pushed down at the
-- anti-join relation after PostgreSQL reduces LEFT JOIN ... IS NULL. Because
-- the anti output no longer contains right-side columns, query offload must
-- decline this shape and leave it with PostgreSQL.
EXPLAIN (COSTS OFF)
SELECT l.id
FROM join_left AS l
LEFT JOIN join_right AS r ON l.key_i4 = r.key_i4
WHERE r.key_i4 IS NULL
  AND (l.measure = r.measure) IS NOT FALSE
ORDER BY l.id;

SELECT l.id
FROM join_left AS l
LEFT JOIN join_right AS r ON l.key_i4 = r.key_i4
WHERE r.key_i4 IS NULL
  AND (l.measure = r.measure) IS NOT FALSE
ORDER BY l.id;

-- NULL-aware anti join: right contains NULL, so NOT IN returns no row.
EXPLAIN (COSTS OFF)
SELECT l.id
FROM join_left AS l
WHERE l.key_i4 NOT IN (
    SELECT r.key_i4 FROM join_right AS r
)
ORDER BY l.id;

SELECT l.id
FROM join_left AS l
WHERE l.key_i4 NOT IN (
    SELECT r.key_i4 FROM join_right AS r
)
ORDER BY l.id;

-- ============================================================================
-- Parameterized inner-join rescans (PARAM_EXEC) and early stream abandonment.
-- ============================================================================

-- OFFSET 0 keeps the LATERAL subquery a separate plan, so PostgreSQL's Nested
-- Loop sets l.key_i8 as a PARAM_EXEC per outer row and the offloaded inner
-- join rebuilds whenever the value changes.
EXPLAIN (COSTS OFF)
SELECT l.id, nested.right_id, nested.label
FROM join_left AS l
LEFT JOIN LATERAL (
    SELECT r.id AS right_id, a.label
    FROM join_right AS r
    JOIN join_aux AS a USING (key_i4)
    WHERE r.key_i8 = l.key_i8
    OFFSET 0
) AS nested ON true
ORDER BY l.id, nested.right_id;

SELECT l.id, nested.right_id, nested.label
FROM join_left AS l
LEFT JOIN LATERAL (
    SELECT r.id AS right_id, a.label
    FROM join_right AS r
    JOIN join_aux AS a USING (key_i4)
    WHERE r.key_i8 = l.key_i8
    OFFSET 0
) AS nested ON true
ORDER BY l.id, nested.right_id;

-- EXISTS stops each rescan after one row, abandoning the running inner stream
-- before the next outer value rebuilds the plan. Uses explain_text to
-- normalize PG15-16 `(SubPlan 1)` vs. PG17-18 `EXISTS(SubPlan 1)`.
SELECT pg_temp.explain_text($$
SELECT l.id
FROM join_left AS l
WHERE EXISTS (
    SELECT 1
    FROM join_right AS r
    JOIN join_aux AS a USING (key_i4)
    WHERE r.key_i8 = l.key_i8
    OFFSET 0
)
ORDER BY l.id
$$);

SELECT l.id
FROM join_left AS l
WHERE EXISTS (
    SELECT 1
    FROM join_right AS r
    JOIN join_aux AS a USING (key_i4)
    WHERE r.key_i8 = l.key_i8
    OFFSET 0
)
ORDER BY l.id;

-- ============================================================================
-- Correlated scalar subqueries: decorrelation and capability boundaries.
-- ============================================================================

CREATE TABLE join_scalar (
    id integer,
    key_i4 integer,
    __lagodb_output_0 numeric(12, 2)
) USING iceberg;

INSERT INTO join_scalar VALUES
    (1, 1, 0.40),
    (2, 2, 2.00),
    (3, 2, 2.50),
    (4, 3, 1.00),
    (5, NULL, 1.00);

-- Single-table correlated scalar subquery: outer rows without a group read
-- NULL, and an outer column named like an engine output stays distinct.
EXPLAIN (COSTS OFF)
SELECT s.id
FROM join_scalar AS s
WHERE s.__lagodb_output_0 <= (
    SELECT 0.5 * sum(r.key_numeric)
    FROM join_right AS r
    WHERE r.key_i4 = s.key_i4
)
ORDER BY s.id;

SELECT s.id
FROM join_scalar AS s
WHERE s.__lagodb_output_0 <= (
    SELECT 0.5 * sum(r.key_numeric)
    FROM join_right AS r
    WHERE r.key_i4 = s.key_i4
)
ORDER BY s.id;

-- Correlated scalar subquery filtering an inner join.
EXPLAIN (COSTS OFF)
SELECT l.id AS left_id, r.id AS right_id
FROM join_left AS l
JOIN join_right AS r ON l.key_i4 = r.key_i4
WHERE l.key_numeric * l.id < (
    SELECT 2.5 * avg(r2.key_numeric)
    FROM join_right AS r2
    WHERE r2.key_i4 = r.key_i4
)
ORDER BY left_id, right_id;

SELECT l.id AS left_id, r.id AS right_id
FROM join_left AS l
JOIN join_right AS r ON l.key_i4 = r.key_i4
WHERE l.key_numeric * l.id < (
    SELECT 2.5 * avg(r2.key_numeric)
    FROM join_right AS r2
    WHERE r2.key_i4 = r.key_i4
)
ORDER BY left_id, right_id;

-- Two correlated scalar subqueries inside one expression, each joined as its
-- own grouped aggregate. For key 2 the average (2.00) and the sum (4.00)
-- differ, so only id 3 passes (7.50 > 7.00); either value read in place of
-- the other would pass no row.
EXPLAIN (COSTS OFF)
SELECT s.id
FROM join_scalar AS s
WHERE s.__lagodb_output_0 * 3 > 1.5 * (
    SELECT avg(r.key_numeric)
    FROM join_right AS r
    WHERE r.key_i4 = s.key_i4
) + (
    SELECT sum(r.key_numeric)
    FROM join_right AS r
    WHERE r.key_i4 = s.key_i4
)
ORDER BY s.id;

SELECT s.id
FROM join_scalar AS s
WHERE s.__lagodb_output_0 * 3 > 1.5 * (
    SELECT avg(r.key_numeric)
    FROM join_right AS r
    WHERE r.key_i4 = s.key_i4
) + (
    SELECT sum(r.key_numeric)
    FROM join_right AS r
    WHERE r.key_i4 = s.key_i4
)
ORDER BY s.id;

-- A correlated scalar subquery scaled by a constant restricts one side of an
-- inner join below a grouped aggregate with HAVING. Id 2 (2.00) is not above
-- 0.9 times its key's average (2.025), so key 2 joins two rows, not four;
-- keys 1 and 3 join one row each and fail HAVING.
EXPLAIN (COSTS OFF)
SELECT s.key_i4, count(*) AS matches
FROM join_scalar AS s
JOIN join_left AS l ON l.key_i4 = s.key_i4
WHERE s.__lagodb_output_0 > 0.9 * (
    SELECT avg(s2.__lagodb_output_0)
    FROM join_scalar AS s2
    WHERE s2.key_i4 = s.key_i4
)
GROUP BY s.key_i4
HAVING count(*) >= 2
ORDER BY s.key_i4;

SELECT s.key_i4, count(*) AS matches
FROM join_scalar AS s
JOIN join_left AS l ON l.key_i4 = s.key_i4
WHERE s.__lagodb_output_0 > 0.9 * (
    SELECT avg(s2.__lagodb_output_0)
    FROM join_scalar AS s2
    WHERE s2.key_i4 = s.key_i4
)
GROUP BY s.key_i4
HAVING count(*) >= 2
ORDER BY s.key_i4;

-- A correlated scalar subquery restricting a grouped subquery in FROM is
-- joined above the subquery, as above a table. Groups 3, 6 and NULL have no
-- matching inner rows and read NULL.
EXPLAIN (COSTS OFF)
SELECT g.key_i4, g.total
FROM (
    SELECT l.key_i4, sum(l.key_numeric) AS total
    FROM join_left AS l
    GROUP BY l.key_i4
) AS g
WHERE g.total > (
    SELECT 0.5 * sum(r.key_numeric)
    FROM join_right AS r
    WHERE r.key_i4 = g.key_i4
)
ORDER BY g.key_i4;

SELECT g.key_i4, g.total
FROM (
    SELECT l.key_i4, sum(l.key_numeric) AS total
    FROM join_left AS l
    GROUP BY l.key_i4
) AS g
WHERE g.total > (
    SELECT 0.5 * sum(r.key_numeric)
    FROM join_right AS r
    WHERE r.key_i4 = g.key_i4
)
ORDER BY g.key_i4;

-- COUNT over no rows is 0 (not NULL), a volatile subquery runs per outer
-- row, and a subquery under CASE runs only for the rows reaching its branch;
-- all stay PostgreSQL SubPlans.
EXPLAIN (COSTS OFF)
SELECT l.id
FROM join_left AS l
WHERE l.measure > (
    SELECT count(*)
    FROM join_right AS r
    WHERE r.key_i4 = l.key_i4
)
ORDER BY l.id;

SELECT l.id
FROM join_left AS l
WHERE l.measure > (
    SELECT count(*)
    FROM join_right AS r
    WHERE r.key_i4 = l.key_i4
)
ORDER BY l.id;

EXPLAIN (COSTS OFF)
SELECT s.id
FROM join_scalar AS s
WHERE s.__lagodb_output_0 <= (
    SELECT 0.5 * sum(r.key_numeric)
    FROM join_right AS r
    WHERE r.key_i4 = s.key_i4 AND random() >= 0
)
ORDER BY s.id;

EXPLAIN (COSTS OFF)
SELECT s.id
FROM join_scalar AS s
WHERE s.__lagodb_output_0 <= CASE WHEN s.id > 2 THEN (
    SELECT sum(r.key_numeric)
    FROM join_right AS r
    WHERE r.key_i4 = s.key_i4
) END
ORDER BY s.id;

-- Multi-table inner join inside a correlated scalar subquery.
EXPLAIN (COSTS OFF)
SELECT l.id
FROM join_left AS l
WHERE l.measure * 10 = (
    SELECT min(r.measure)
    FROM join_right AS r
    JOIN join_aux AS a ON a.key_i4 = r.key_i4
    WHERE r.key_i8 = l.key_i8
)
ORDER BY l.id;

SELECT l.id
FROM join_left AS l
WHERE l.measure * 10 = (
    SELECT min(r.measure)
    FROM join_right AS r
    JOIN join_aux AS a ON a.key_i4 = r.key_i4
    WHERE r.key_i8 = l.key_i8
)
ORDER BY l.id;

-- PostgreSQL derives g.key_i8 = $n and pushes it into the nested grouped
-- subquery, where the decorrelated SubPlan no longer sets $n; it must stay a
-- PostgreSQL SubPlan rather than failing to plan.
EXPLAIN (COSTS OFF)
SELECT l.id
FROM join_left AS l
WHERE l.measure * 10 = (
    SELECT min(r.measure)
    FROM join_right AS r
    JOIN (
        SELECT x.key_i4, x.key_i8
        FROM join_left AS x
        GROUP BY x.key_i4, x.key_i8
    ) AS g ON g.key_i4 = r.key_i4 AND g.key_i8 = r.key_i8
    WHERE r.key_i8 = l.key_i8
)
ORDER BY l.id;

SELECT l.id
FROM join_left AS l
WHERE l.measure * 10 = (
    SELECT min(r.measure)
    FROM join_right AS r
    JOIN (
        SELECT x.key_i4, x.key_i8
        FROM join_left AS x
        GROUP BY x.key_i4, x.key_i8
    ) AS g ON g.key_i4 = r.key_i4 AND g.key_i8 = r.key_i8
    WHERE r.key_i8 = l.key_i8
)
ORDER BY l.id;

-- A correlation in the ON clause of an outer join restricts only the
-- NULL-extended side; grouping by it would drop preserved rows, so it stays a
-- PostgreSQL SubPlan.
EXPLAIN (COSTS OFF)
SELECT l.id
FROM join_left AS l
WHERE l.measure * 10 = (
    SELECT min(r.measure)
    FROM join_aux AS a
    LEFT JOIN join_right AS r
      ON r.key_i4 = a.key_i4 AND r.key_i8 = l.key_i8
)
ORDER BY l.id;

SELECT l.id
FROM join_left AS l
WHERE l.measure * 10 = (
    SELECT min(r.measure)
    FROM join_aux AS a
    LEFT JOIN join_right AS r
      ON r.key_i4 = a.key_i4 AND r.key_i8 = l.key_i8
)
ORDER BY l.id;

-- ============================================================================
-- Grouped subqueries in FROM.
-- ============================================================================

-- Grouped subquery with HAVING inside an IN join; the NULL group passes
-- HAVING (sum 500 > 250) but joins no row.
EXPLAIN (COSTS OFF)
SELECT l.key_i4, sum(l.measure) AS total
FROM join_left AS l
WHERE l.key_i4 IN (
    SELECT r.key_i4
    FROM join_right AS r
    GROUP BY r.key_i4
    HAVING sum(r.measure) > 250
)
GROUP BY l.key_i4
ORDER BY l.key_i4;

SELECT l.key_i4, sum(l.measure) AS total
FROM join_left AS l
WHERE l.key_i4 IN (
    SELECT r.key_i4
    FROM join_right AS r
    GROUP BY r.key_i4
    HAVING sum(r.measure) > 250
)
GROUP BY l.key_i4
ORDER BY l.key_i4;

-- g.key_i4 equals l.key_i4, so PostgreSQL 16+ drops g.key_i4 from
-- processed_groupClause; HAVING must still read g.key_i4 as the outer
-- query's grouping key rather than the subquery output of the same number.
EXPLAIN (COSTS OFF)
SELECT l.id, l.key_i4, max(g.top) AS top
FROM join_left AS l
JOIN (
    SELECT r.key_i4, max(r.measure) AS top
    FROM join_right AS r
    GROUP BY r.key_i4
) AS g ON g.key_i4 = l.key_i4
GROUP BY l.id, l.key_i4, g.key_i4
HAVING max(g.top) > g.key_i4 * 100
ORDER BY l.id;

SELECT l.id, l.key_i4, max(g.top) AS top
FROM join_left AS l
JOIN (
    SELECT r.key_i4, max(r.measure) AS top
    FROM join_right AS r
    GROUP BY r.key_i4
) AS g ON g.key_i4 = l.key_i4
GROUP BY l.id, l.key_i4, g.key_i4
HAVING max(g.top) > g.key_i4 * 100
ORDER BY l.id;

-- Two-level nested grouped subquery with HAVING.
EXPLAIN (COSTS OFF)
SELECT a.label, s.groups
FROM join_aux AS a
JOIN (
    SELECT n.key_i4, count(*) AS groups
    FROM (
        SELECT r.key_i4, r.key_i8
        FROM join_right AS r
        GROUP BY r.key_i4, r.key_i8
        HAVING sum(r.measure) > 150
    ) AS n
    GROUP BY n.key_i4
) AS s ON s.key_i4 = a.key_i4
ORDER BY a.label;

SELECT a.label, s.groups
FROM join_aux AS a
JOIN (
    SELECT n.key_i4, count(*) AS groups
    FROM (
        SELECT r.key_i4, r.key_i8
        FROM join_right AS r
        GROUP BY r.key_i4, r.key_i8
        HAVING sum(r.measure) > 150
    ) AS n
    GROUP BY n.key_i4
) AS s ON s.key_i4 = a.key_i4
ORDER BY a.label;

-- A subquery's column-free HAVING must stay above its ungrouped aggregate
-- (has_having_filter disables DataFusion's push_down_filter): random() < 0
-- drops the single group so the outer aggregate sees zero rows (0, NULL),
-- whereas pushing it below the aggregate would leave one group counting 0.
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows, max(s.n) AS max_n
FROM (
    SELECT count(*) AS n
    FROM join_right AS r
    HAVING random() < 0
) AS s;

SELECT count(*) AS rows, max(s.n) AS max_n
FROM (
    SELECT count(*) AS n
    FROM join_right AS r
    HAVING random() < 0
) AS s;

-- ============================================================================
-- Physical join normalization and planner rewrites.
-- Each case first inspects the native EXPLAIN (query_offload_mode = 'off') to
-- guard the PostgreSQL physical plan shape that SelectedJoinPath / equivalence
-- rewriting must handle.
-- ============================================================================

-- Hidden semijoin output EC rewrite: the native upper join hashes on g.key_i4,
-- which the semijoin hides, and the offloaded plan substitutes l.key_i4.
SET join_collapse_limit = 1;
SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT s.id, a.label
FROM (
    SELECT l.*
    FROM join_left AS l
    WHERE EXISTS (
        SELECT 1
        FROM (
            SELECT r.key_i4, r.key_i8
            FROM join_right AS r
            GROUP BY r.key_i4, r.key_i8
        ) AS g
        WHERE g.key_i4 = l.key_i4
    )
) AS s
JOIN join_aux AS a ON a.key_i4 = s.key_i4
ORDER BY s.id;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT s.id, a.label
FROM (
    SELECT l.*
    FROM join_left AS l
    WHERE EXISTS (
        SELECT 1
        FROM (
            SELECT r.key_i4, r.key_i8
            FROM join_right AS r
            GROUP BY r.key_i4, r.key_i8
        ) AS g
        WHERE g.key_i4 = l.key_i4
    )
) AS s
JOIN join_aux AS a ON a.key_i4 = s.key_i4
ORDER BY s.id;

SELECT s.id, a.label
FROM (
    SELECT l.*
    FROM join_left AS l
    WHERE EXISTS (
        SELECT 1
        FROM (
            SELECT r.key_i4, r.key_i8
            FROM join_right AS r
            GROUP BY r.key_i4, r.key_i8
        ) AS g
        WHERE g.key_i4 = l.key_i4
    )
) AS s
JOIN join_aux AS a ON a.key_i4 = s.key_i4
ORDER BY s.id;
RESET join_collapse_limit;

-- Expand join_left so PostgreSQL hashes the much smaller join_right for
-- right-oriented semi/anti joins and unique-ifies join_right for nested-loop
-- semijoins. Values 10..109 leave join_right row 104 (key_i4 = 4) unmatched.
INSERT INTO join_left (id, key_i4)
SELECT 1000 + value, value
FROM generate_series(10, 109) AS value;
ANALYZE join_left;
ANALYZE join_right;

-- Right-oriented semi and anti join normalization through SelectedJoinPath:
-- the offloaded join is reconstructed from PostgreSQL's cheapest HashPath. On
-- PG18 the native plan chooses Hash Right Semi Join; on PG16-18 it chooses Hash
-- Right Anti Join.
SET enable_nestloop = off;
SET enable_mergejoin = off;
SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches, sum(r.id) AS id_sum
FROM join_right AS r
WHERE EXISTS (
    SELECT 1
    FROM join_left AS l
    WHERE l.key_i4 = r.key_i4
);

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches, sum(r.id) AS id_sum
FROM join_right AS r
WHERE EXISTS (
    SELECT 1
    FROM join_left AS l
    WHERE l.key_i4 = r.key_i4
);

SELECT count(*) AS matches, sum(r.id) AS id_sum
FROM join_right AS r
WHERE EXISTS (
    SELECT 1
    FROM join_left AS l
    WHERE l.key_i4 = r.key_i4
);

SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches, sum(r.id) AS id_sum
FROM join_right AS r
WHERE NOT EXISTS (
    SELECT 1
    FROM join_left AS l
    WHERE l.key_i4 = r.key_i4
);

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches, sum(r.id) AS id_sum
FROM join_right AS r
WHERE NOT EXISTS (
    SELECT 1
    FROM join_left AS l
    WHERE l.key_i4 = r.key_i4
);

SELECT count(*) AS matches, sum(r.id) AS id_sum
FROM join_right AS r
WHERE NOT EXISTS (
    SELECT 1
    FROM join_left AS l
    WHERE l.key_i4 = r.key_i4
);
RESET enable_nestloop;
RESET enable_mergejoin;

-- Parameterized inner scan restriction recovery (SelectedJoinPath::parameterized):
-- enabling relation CustomScan with only nested loops lets PostgreSQL push
-- join clauses into a parameterized inner Custom Scan and strip them from the
-- JoinPath's own restrictions. The upper GROUP BY routes every join level
-- through SelectedJoinPath so those ppi_clauses must be recovered; (1, 102)
-- matches each relation alone but not the pair.
CREATE TABLE join_pair (
    left_id integer,
    right_id integer
) USING iceberg;

INSERT INTO join_pair VALUES
    (1, 101),
    (2, 103),
    (1, 102);
ANALYZE join_pair;

SET enable_hashjoin = off;
SET enable_mergejoin = off;
SET enable_material = off;
SET lagodb.customscan_mode = 'force';
SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT p.left_id, p.right_id, count(*) AS matches
FROM join_left AS l
JOIN join_right AS r ON r.key_i4 = l.key_i4
JOIN join_pair AS p ON p.left_id = l.id AND p.right_id = r.id
GROUP BY p.left_id, p.right_id
ORDER BY p.left_id, p.right_id;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT p.left_id, p.right_id, count(*) AS matches
FROM join_left AS l
JOIN join_right AS r ON r.key_i4 = l.key_i4
JOIN join_pair AS p ON p.left_id = l.id AND p.right_id = r.id
GROUP BY p.left_id, p.right_id
ORDER BY p.left_id, p.right_id;

SELECT p.left_id, p.right_id, count(*) AS matches
FROM join_left AS l
JOIN join_right AS r ON r.key_i4 = l.key_i4
JOIN join_pair AS p ON p.left_id = l.id AND p.right_id = r.id
GROUP BY p.left_id, p.right_id
ORDER BY p.left_id, p.right_id;
SET lagodb.customscan_mode = 'off';
RESET enable_material;

-- Unique-ified semijoin normalization through SelectedJoinPath: PostgreSQL
-- implements the semijoin as a Nested Loop over a unique-ified HashAggregate
-- on join_right; the upper aggregate forces SelectedJoinPath::is_unique to
-- normalize it back to Left Semi so duplicate key 2 matches each outer row
-- once.
SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches, sum(l.id) AS id_sum
FROM join_left AS l
WHERE l.key_i4 IN (SELECT r.key_i4 FROM join_right AS r);

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches, sum(l.id) AS id_sum
FROM join_left AS l
WHERE l.key_i4 IN (SELECT r.key_i4 FROM join_right AS r);

SELECT count(*) AS matches, sum(l.id) AS id_sum
FROM join_left AS l
WHERE l.key_i4 IN (SELECT r.key_i4 FROM join_right AS r);

RESET enable_hashjoin;
RESET enable_mergejoin;

-- ============================================================================
-- Hash join build sides: the engine builds the input PostgreSQL hashes when it
-- fits hash_mem and is at most eight times the other one by PostgreSQL's
-- estimated bytes, and otherwise the smaller input.
-- ============================================================================

-- purchase has nine product_id values on 50 rows each and 50 rows without one;
-- the keys of the two product tables are unique, so PostgreSQL hashes them
-- although they are larger.
CREATE TABLE purchase (id integer, product_id integer) USING iceberg;
CREATE TABLE product (id integer, price integer) USING iceberg;
CREATE TABLE large_product (id integer) USING iceberg;
INSERT INTO purchase
SELECT g, nullif(g % 10, 0) FROM generate_series(1, 500) AS g;
INSERT INTO product SELECT g, g * 2 FROM generate_series(1, 1000) AS g;
INSERT INTO large_product SELECT g FROM generate_series(1, 20000) AS g;
ANALYZE purchase;
ANALYZE product;
ANALYZE large_product;

SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT b.id, b.product_id, p.id AS matched_id, p.price
FROM purchase AS b LEFT JOIN product AS p ON p.id = b.product_id;
EXPLAIN (COSTS OFF)
SELECT count(*), count(b.id), count(p.id), sum(p.id)
FROM purchase AS b JOIN large_product AS p ON p.id = b.product_id;
SET lagodb.query_offload_mode = 'force';

-- product is twice as large as purchase, so the engine builds it too. The first
-- key of each pair is the build side's.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT 'left' AS join_type, count(*) AS n, count(b.id) AS purchases,
       count(p.id) AS products, sum(p.price) AS price
FROM purchase AS b LEFT JOIN product AS p ON p.id = b.product_id
UNION ALL
SELECT 'right', count(*), count(b.id), count(p.id), sum(p.price)
FROM purchase AS b RIGHT JOIN product AS p ON p.id = b.product_id
UNION ALL
SELECT 'full', count(*), count(b.id), count(p.id), sum(p.price)
FROM purchase AS b FULL JOIN product AS p ON p.id = b.product_id
ORDER BY 1
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: HashJoinExec';

-- The purchases without a product and the 991 products without a purchase stay
-- where the join preserves their side.
SELECT 'left' AS join_type, count(*) AS n, count(b.id) AS purchases,
       count(p.id) AS products, sum(p.price) AS price
FROM purchase AS b LEFT JOIN product AS p ON p.id = b.product_id
UNION ALL
SELECT 'right', count(*), count(b.id), count(p.id), sum(p.price)
FROM purchase AS b RIGHT JOIN product AS p ON p.id = b.product_id
UNION ALL
SELECT 'full', count(*), count(b.id), count(p.id), sum(p.price)
FROM purchase AS b FULL JOIN product AS p ON p.id = b.product_id
ORDER BY 1;

-- The joined columns keep their order.
SELECT b.id, b.product_id, p.id AS matched_id, p.price
FROM purchase AS b LEFT JOIN product AS p ON p.id = b.product_id
ORDER BY b.id
LIMIT 12;

-- large_product is 20 times as large as purchase, so the engine builds
-- purchase.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*), count(b.id), count(p.id), sum(p.id)
FROM purchase AS b JOIN large_product AS p ON p.id = b.product_id
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: HashJoinExec';

-- medium_product is three times as large as purchase, so the engine builds it
-- as PostgreSQL does. With a hash_mem that only purchase fits, PostgreSQL still
-- hashes medium_product, in batches, and the engine builds purchase.
CREATE TABLE medium_product (id integer) USING iceberg;
INSERT INTO medium_product SELECT g FROM generate_series(1, 3000) AS g;
ANALYZE medium_product;

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*), sum(b.id), sum(p.id)
FROM purchase AS b JOIN medium_product AS p ON p.id = b.product_id
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: HashJoinExec';

SET work_mem = '64kB';
SET hash_mem_multiplier = 1;
SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT count(*), sum(b.id), sum(p.id)
FROM purchase AS b JOIN medium_product AS p ON p.id = b.product_id;
SET lagodb.query_offload_mode = 'force';

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(*), sum(b.id) AS purchase_ids, sum(p.id) AS product_ids
FROM purchase AS b JOIN medium_product AS p ON p.id = b.product_id
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: HashJoinExec';

SELECT count(*), sum(b.id) AS purchase_ids, sum(p.id) AS product_ids
FROM purchase AS b JOIN medium_product AS p ON p.id = b.product_id;
RESET hash_mem_multiplier;
RESET work_mem;

DROP TABLE purchase;
DROP TABLE product;
DROP TABLE medium_product;
DROP TABLE large_product;

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET lagodb.query_batch_rows;
RESET lagodb.query_offload_mode;
RESET lagodb.customscan_mode;
RESET search_path;
DROP FUNCTION pg_temp.explain_text(text, boolean, boolean, boolean, boolean, boolean);
DROP SCHEMA query_offload_joins CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
