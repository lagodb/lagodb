-- query_offload_joins.sql
-- Integrated serial join semantics and capability-boundary coverage.
-- _1.out is the PostgreSQL 17 output: it prints the sublink kind but has no
-- right semi join. _3.out is the PostgreSQL 16 output: it also uses the older
-- generic SubPlan rendering. _2.out is the PostgreSQL 15 output: it also keeps
-- a GROUP BY key that an equivalence class makes redundant.

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;

SET lagodb.query_batch_rows = 2;

CREATE TABLE query_offload_join_left (
    id integer,
    key_i2 smallint,
    key_i4 integer,
    key_i8 bigint,
    key_bool boolean,
    key_date date,
    key_uuid uuid,
    key_numeric numeric(12, 2),
    key_text text,
    key_f4 real,
    key_f8 double precision,
    key_timestamp timestamp,
    measure integer,
    payload text
) USING iceberg;

CREATE TABLE query_offload_join_right (
    id integer,
    key_i2 smallint,
    key_i4 integer,
    key_i8 bigint,
    key_bool boolean,
    key_date date,
    key_uuid uuid,
    key_numeric numeric(12, 2),
    key_text text,
    key_f4 real,
    key_f8 double precision,
    key_timestamp timestamp,
    measure integer,
    payload text
) USING iceberg;

INSERT INTO query_offload_join_left VALUES
    (1, 1, 1, 10, true, DATE '2024-01-01',
     UUID '00000000-0000-0000-0000-000000000001', 1.00, 'alpha',
     1.5, 10.5, TIMESTAMP '2024-01-01 10:00:00', 10, 'left-1'),
    (2, 2, 2, 20, false, DATE '2024-01-02',
     UUID '00000000-0000-0000-0000-000000000002', 2.00, 'beta',
     2.5, 20.5, TIMESTAMP '2024-01-02 10:00:00', 20, 'left-2'),
    (3, 2, 2, 20, false, DATE '2024-01-02',
     UUID '00000000-0000-0000-0000-000000000002', 2.00, 'beta',
     2.5, 20.5, TIMESTAMP '2024-01-02 10:00:00', 30, 'left-3'),
    (4, 3, 3, 30, true, DATE '2024-01-03',
     UUID '00000000-0000-0000-0000-000000000003', 3.00, 'gamma',
     3.5, 30.5, TIMESTAMP '2024-01-03 10:00:00', 40, 'left-4'),
    (5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
     'NaN'::real, 'NaN'::double precision, NULL, 50, 'left-null'),
    (6, 6, 6, 60, false, DATE '2024-01-06',
     UUID '00000000-0000-0000-0000-000000000006', 6.00, 'zeta',
     6.5, 60.5, TIMESTAMP '2024-01-06 10:00:00', 60, 'left-6');

INSERT INTO query_offload_join_right VALUES
    (101, 1, 1, 10, true, DATE '2024-01-01',
     UUID '00000000-0000-0000-0000-000000000001', 1.00, 'alpha',
     1.5, 10.5, TIMESTAMP '2024-01-01 10:00:00', 100, 'right-1'),
    (102, 2, 2, 20, false, DATE '2024-01-02',
     UUID '00000000-0000-0000-0000-000000000002', 2.00, 'beta',
     2.5, 20.5, TIMESTAMP '2024-01-02 10:00:00', 200, 'right-2'),
    (103, 2, 2, 20, false, DATE '2024-01-02',
     UUID '00000000-0000-0000-0000-000000000002', 2.00, 'beta',
     2.5, 20.5, TIMESTAMP '2024-01-02 10:00:00', 300, 'right-3'),
    (104, 4, 4, 40, true, DATE '2024-01-04',
     UUID '00000000-0000-0000-0000-000000000004', 4.00, 'delta',
     4.5, 40.5, TIMESTAMP '2024-01-04 10:00:00', 400, 'right-4'),
    (105, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
     'NaN'::real, 'NaN'::double precision, NULL, 500, 'right-null');

CREATE TABLE query_offload_join_aux (
    key_i4 integer,
    label text COLLATE "C"
) USING iceberg;

INSERT INTO query_offload_join_aux VALUES
    (1, 'aux-1'),
    (2, 'aux-2'),
    (4, 'aux-4');

-- ============================================================================
-- Exact inner joins across the implemented key representations. The first
-- case also protects multi-key identity, scan-local filters, ON residuals,
-- post-join filters, duplicates, and multi-batch execution.
-- ============================================================================

SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_mode = 'force';
EXPLAIN (VERBOSE, COSTS OFF)
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_i4 = r.key_i4
 AND l.key_i8 = r.key_i8
 AND l.measure < r.measure
WHERE l.id >= 2
  AND l.measure + r.measure >= 220
ORDER BY left_id, right_id;

SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_i4 = r.key_i4
 AND l.key_i8 = r.key_i8
 AND l.measure < r.measure
WHERE l.id >= 2
  AND l.measure + r.measure >= 220
ORDER BY left_id, right_id;

SET lagodb.query_offload_mode = 'off';
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_i4 = r.key_i4
 AND l.key_i8 = r.key_i8
 AND l.measure < r.measure
WHERE l.id >= 2
  AND l.measure + r.measure >= 220
ORDER BY left_id, right_id;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_i2 = r.key_i2
 AND l.key_i4 = r.key_i4
 AND l.key_i8 = r.key_i8;

SELECT count(*) AS matches
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_i2 = r.key_i2
 AND l.key_i4 = r.key_i4
 AND l.key_i8 = r.key_i8;

SET lagodb.query_offload_mode = 'off';
SELECT count(*) AS matches
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_i2 = r.key_i2
 AND l.key_i4 = r.key_i4
 AND l.key_i8 = r.key_i8;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_bool = r.key_bool
 AND l.key_date = r.key_date
 AND l.key_uuid = r.key_uuid;

SELECT count(*) AS matches
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_bool = r.key_bool
 AND l.key_date = r.key_date
 AND l.key_uuid = r.key_uuid;

SET lagodb.query_offload_mode = 'off';
SELECT count(*) AS matches
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_bool = r.key_bool
 AND l.key_date = r.key_date
 AND l.key_uuid = r.key_uuid;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_numeric = r.key_numeric
 AND l.key_text = r.key_text;

SELECT count(*) AS matches
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_numeric = r.key_numeric
 AND l.key_text = r.key_text;

SET lagodb.query_offload_mode = 'off';
SELECT count(*) AS matches
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_numeric = r.key_numeric
 AND l.key_text = r.key_text;

-- Float join keys run in the engine: DataFusion folds -0 into +0 and keeps
-- NaN payloads apart. Both inputs store PostgreSQL's canonical NaN, so the
-- offload result matches PostgreSQL; see docs/query-offload-semantics.md.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_f4 = r.key_f4
 AND l.key_f8 = r.key_f8;

SELECT count(*) AS matches
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_f4 = r.key_f4
 AND l.key_f8 = r.key_f8;

SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT count(*) AS matches
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_f4 = r.key_f4
 AND l.key_f8 = r.key_f8;

SELECT count(*) AS matches
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_f4 = r.key_f4
 AND l.key_f8 = r.key_f8;

-- ============================================================================
-- Outer, semi, anti, and NULL-aware join semantics.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
LEFT JOIN query_offload_join_right AS r USING (key_i4)
ORDER BY left_id, right_id NULLS LAST;
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
LEFT JOIN query_offload_join_right AS r USING (key_i4)
ORDER BY left_id, right_id NULLS LAST;
SET lagodb.query_offload_mode = 'off';
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
LEFT JOIN query_offload_join_right AS r USING (key_i4)
ORDER BY left_id, right_id NULLS LAST;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
RIGHT JOIN query_offload_join_right AS r USING (key_i4)
ORDER BY right_id, left_id NULLS LAST;
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
RIGHT JOIN query_offload_join_right AS r USING (key_i4)
ORDER BY right_id, left_id NULLS LAST;
SET lagodb.query_offload_mode = 'off';
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
RIGHT JOIN query_offload_join_right AS r USING (key_i4)
ORDER BY right_id, left_id NULLS LAST;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
FULL JOIN query_offload_join_right AS r USING (key_i4)
ORDER BY left_id NULLS LAST, right_id NULLS LAST;
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
FULL JOIN query_offload_join_right AS r USING (key_i4)
ORDER BY left_id NULLS LAST, right_id NULLS LAST;
SET lagodb.query_offload_mode = 'off';
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
FULL JOIN query_offload_join_right AS r USING (key_i4)
ORDER BY left_id NULLS LAST, right_id NULLS LAST;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id
FROM query_offload_join_left AS l
WHERE EXISTS (
    SELECT 1 FROM query_offload_join_right AS r
    WHERE r.key_i4 = l.key_i4
)
ORDER BY l.id;
SELECT l.id
FROM query_offload_join_left AS l
WHERE EXISTS (
    SELECT 1 FROM query_offload_join_right AS r
    WHERE r.key_i4 = l.key_i4
)
ORDER BY l.id;
SET lagodb.query_offload_mode = 'off';
SELECT l.id
FROM query_offload_join_left AS l
WHERE EXISTS (
    SELECT 1 FROM query_offload_join_right AS r
    WHERE r.key_i4 = l.key_i4
)
ORDER BY l.id;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id
FROM query_offload_join_left AS l
WHERE NOT EXISTS (
    SELECT 1 FROM query_offload_join_right AS r
    WHERE r.key_i4 = l.key_i4
)
ORDER BY l.id;
SELECT l.id
FROM query_offload_join_left AS l
WHERE NOT EXISTS (
    SELECT 1 FROM query_offload_join_right AS r
    WHERE r.key_i4 = l.key_i4
)
ORDER BY l.id;
SET lagodb.query_offload_mode = 'off';
SELECT l.id
FROM query_offload_join_left AS l
WHERE NOT EXISTS (
    SELECT 1 FROM query_offload_join_right AS r
    WHERE r.key_i4 = l.key_i4
)
ORDER BY l.id;

-- A WHERE qual that still references the nullable side is pushed down at the
-- anti-join relation after PostgreSQL reduces LEFT JOIN ... IS NULL. It must
-- remain a post-join filter rather than participate in anti-match identity.
-- Because the anti output no longer contains right-side columns, query offload
-- must decline this complete shape and leave it with the PostgreSQL executor.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id
FROM query_offload_join_left AS l
LEFT JOIN query_offload_join_right AS r ON l.key_i4 = r.key_i4
WHERE r.key_i4 IS NULL
  AND (l.measure = r.measure) IS NOT FALSE
ORDER BY l.id;
SELECT l.id
FROM query_offload_join_left AS l
LEFT JOIN query_offload_join_right AS r ON l.key_i4 = r.key_i4
WHERE r.key_i4 IS NULL
  AND (l.measure = r.measure) IS NOT FALSE
ORDER BY l.id;
SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT l.id
FROM query_offload_join_left AS l
LEFT JOIN query_offload_join_right AS r ON l.key_i4 = r.key_i4
WHERE r.key_i4 IS NULL
  AND (l.measure = r.measure) IS NOT FALSE
ORDER BY l.id;
SELECT l.id
FROM query_offload_join_left AS l
LEFT JOIN query_offload_join_right AS r ON l.key_i4 = r.key_i4
WHERE r.key_i4 IS NULL
  AND (l.measure = r.measure) IS NOT FALSE
ORDER BY l.id;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id
FROM query_offload_join_left AS l
WHERE l.key_i4 NOT IN (
    SELECT r.key_i4 FROM query_offload_join_right AS r
)
ORDER BY l.id;
SELECT l.id
FROM query_offload_join_left AS l
WHERE l.key_i4 NOT IN (
    SELECT r.key_i4 FROM query_offload_join_right AS r
)
ORDER BY l.id;
SET lagodb.query_offload_mode = 'off';
SELECT l.id
FROM query_offload_join_left AS l
WHERE l.key_i4 NOT IN (
    SELECT r.key_i4 FROM query_offload_join_right AS r
)
ORDER BY l.id;

-- OFFSET 0 keeps the LATERAL subquery a separate plan, so PostgreSQL's
-- Nested Loop sets l.key_i8 as a PARAM_EXEC for every outer row, and the
-- offloaded inner join rebuilds whenever the value changes. Repeated, NULL
-- and unmatched outer values each read their own rows.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id, nested.right_id, nested.label
FROM query_offload_join_left AS l
LEFT JOIN LATERAL (
    SELECT r.id AS right_id, a.label
    FROM query_offload_join_right AS r
    JOIN query_offload_join_aux AS a USING (key_i4)
    WHERE r.key_i8 = l.key_i8
    OFFSET 0
) AS nested ON true
ORDER BY l.id, nested.right_id;
SELECT l.id, nested.right_id, nested.label
FROM query_offload_join_left AS l
LEFT JOIN LATERAL (
    SELECT r.id AS right_id, a.label
    FROM query_offload_join_right AS r
    JOIN query_offload_join_aux AS a USING (key_i4)
    WHERE r.key_i8 = l.key_i8
    OFFSET 0
) AS nested ON true
ORDER BY l.id, nested.right_id;
SET lagodb.query_offload_mode = 'off';
SELECT l.id, nested.right_id, nested.label
FROM query_offload_join_left AS l
LEFT JOIN LATERAL (
    SELECT r.id AS right_id, a.label
    FROM query_offload_join_right AS r
    JOIN query_offload_join_aux AS a USING (key_i4)
    WHERE r.key_i8 = l.key_i8
    OFFSET 0
) AS nested ON true
ORDER BY l.id, nested.right_id;

-- EXISTS stops each rescan after one row, abandoning the running inner
-- stream before the next outer value rebuilds the plan.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id
FROM query_offload_join_left AS l
WHERE EXISTS (
    SELECT 1
    FROM query_offload_join_right AS r
    JOIN query_offload_join_aux AS a USING (key_i4)
    WHERE r.key_i8 = l.key_i8
    OFFSET 0
)
ORDER BY l.id;
SELECT l.id
FROM query_offload_join_left AS l
WHERE EXISTS (
    SELECT 1
    FROM query_offload_join_right AS r
    JOIN query_offload_join_aux AS a USING (key_i4)
    WHERE r.key_i8 = l.key_i8
    OFFSET 0
)
ORDER BY l.id;

-- ============================================================================
-- Correlated scalar subqueries: the aggregate grouped by the correlation
-- column is LEFT joined to the outer rows, which read NULL without a group,
-- the subquery's value over no rows. The outer column named like an engine
-- output must stay distinct from the joined aggregate's outputs.
-- ============================================================================

CREATE TABLE query_offload_join_scalar (
    id integer,
    key_i4 integer,
    __lagodb_output_0 numeric(12, 2)
) USING iceberg;

INSERT INTO query_offload_join_scalar VALUES
    (1, 1, 0.40),
    (2, 2, 2.00),
    (3, 2, 2.50),
    (4, 3, 1.00),
    (5, NULL, 1.00);

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT s.id
FROM query_offload_join_scalar AS s
WHERE s.__lagodb_output_0 <= (
    SELECT 0.5 * sum(r.key_numeric)
    FROM query_offload_join_right AS r
    WHERE r.key_i4 = s.key_i4
)
ORDER BY s.id;
SELECT s.id
FROM query_offload_join_scalar AS s
WHERE s.__lagodb_output_0 <= (
    SELECT 0.5 * sum(r.key_numeric)
    FROM query_offload_join_right AS r
    WHERE r.key_i4 = s.key_i4
)
ORDER BY s.id;
SET lagodb.query_offload_mode = 'off';
SELECT s.id
FROM query_offload_join_scalar AS s
WHERE s.__lagodb_output_0 <= (
    SELECT 0.5 * sum(r.key_numeric)
    FROM query_offload_join_right AS r
    WHERE r.key_i4 = s.key_i4
)
ORDER BY s.id;

-- The comparison reads both join inputs, so it filters the inner join.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r ON l.key_i4 = r.key_i4
WHERE l.key_numeric * l.id < (
    SELECT 2.5 * avg(r2.key_numeric)
    FROM query_offload_join_right AS r2
    WHERE r2.key_i4 = r.key_i4
)
ORDER BY left_id, right_id;
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r ON l.key_i4 = r.key_i4
WHERE l.key_numeric * l.id < (
    SELECT 2.5 * avg(r2.key_numeric)
    FROM query_offload_join_right AS r2
    WHERE r2.key_i4 = r.key_i4
)
ORDER BY left_id, right_id;
SET lagodb.query_offload_mode = 'off';
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r ON l.key_i4 = r.key_i4
WHERE l.key_numeric * l.id < (
    SELECT 2.5 * avg(r2.key_numeric)
    FROM query_offload_join_right AS r2
    WHERE r2.key_i4 = r.key_i4
)
ORDER BY left_id, right_id;

-- COUNT over no rows is 0, not NULL, and a volatile subquery is evaluated
-- per outer row; both stay PostgreSQL SubPlans.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id
FROM query_offload_join_left AS l
WHERE l.measure > (
    SELECT count(*)
    FROM query_offload_join_right AS r
    WHERE r.key_i4 = l.key_i4
)
ORDER BY l.id;
SELECT l.id
FROM query_offload_join_left AS l
WHERE l.measure > (
    SELECT count(*)
    FROM query_offload_join_right AS r
    WHERE r.key_i4 = l.key_i4
)
ORDER BY l.id;
EXPLAIN (COSTS OFF)
SELECT s.id
FROM query_offload_join_scalar AS s
WHERE s.__lagodb_output_0 <= (
    SELECT 0.5 * sum(r.key_numeric)
    FROM query_offload_join_right AS r
    WHERE r.key_i4 = s.key_i4 AND random() >= 0
)
ORDER BY s.id;

-- The subquery's relations join among themselves; the correlation reaches
-- one of them, and the minimum is compared by equality.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id
FROM query_offload_join_left AS l
WHERE l.measure * 10 = (
    SELECT min(r.measure)
    FROM query_offload_join_right AS r
    JOIN query_offload_join_aux AS a ON a.key_i4 = r.key_i4
    WHERE r.key_i8 = l.key_i8
)
ORDER BY l.id;
SELECT l.id
FROM query_offload_join_left AS l
WHERE l.measure * 10 = (
    SELECT min(r.measure)
    FROM query_offload_join_right AS r
    JOIN query_offload_join_aux AS a ON a.key_i4 = r.key_i4
    WHERE r.key_i8 = l.key_i8
)
ORDER BY l.id;
SET lagodb.query_offload_mode = 'off';
SELECT l.id
FROM query_offload_join_left AS l
WHERE l.measure * 10 = (
    SELECT min(r.measure)
    FROM query_offload_join_right AS r
    JOIN query_offload_join_aux AS a ON a.key_i4 = r.key_i4
    WHERE r.key_i8 = l.key_i8
)
ORDER BY l.id;

-- PostgreSQL derives g.key_i8 = $n from the correlation and pushes it into
-- the grouped subquery, where the decorrelated SubPlan no longer sets $n;
-- the subquery stays a PostgreSQL SubPlan rather than failing to plan.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id
FROM query_offload_join_left AS l
WHERE l.measure * 10 = (
    SELECT min(r.measure)
    FROM query_offload_join_right AS r
    JOIN (
        SELECT x.key_i4, x.key_i8
        FROM query_offload_join_left AS x
        GROUP BY x.key_i4, x.key_i8
    ) AS g ON g.key_i4 = r.key_i4 AND g.key_i8 = r.key_i8
    WHERE r.key_i8 = l.key_i8
)
ORDER BY l.id;
SELECT l.id
FROM query_offload_join_left AS l
WHERE l.measure * 10 = (
    SELECT min(r.measure)
    FROM query_offload_join_right AS r
    JOIN (
        SELECT x.key_i4, x.key_i8
        FROM query_offload_join_left AS x
        GROUP BY x.key_i4, x.key_i8
    ) AS g ON g.key_i4 = r.key_i4 AND g.key_i8 = r.key_i8
    WHERE r.key_i8 = l.key_i8
)
ORDER BY l.id;

-- A correlation in the ON clause of an outer join restricts only the
-- NULL-extended side; grouping by it would drop the preserved rows. The
-- subquery stays a PostgreSQL SubPlan.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id
FROM query_offload_join_left AS l
WHERE l.measure * 10 = (
    SELECT min(r.measure)
    FROM query_offload_join_aux AS a
    LEFT JOIN query_offload_join_right AS r
      ON r.key_i4 = a.key_i4 AND r.key_i8 = l.key_i8
)
ORDER BY l.id;
SELECT l.id
FROM query_offload_join_left AS l
WHERE l.measure * 10 = (
    SELECT min(r.measure)
    FROM query_offload_join_aux AS a
    LEFT JOIN query_offload_join_right AS r
      ON r.key_i4 = a.key_i4 AND r.key_i8 = l.key_i8
)
ORDER BY l.id;

DROP TABLE query_offload_join_scalar;

-- ============================================================================
-- Grouped subqueries in FROM, which PostgreSQL never pulls up, are read as an
-- aggregate and its HAVING filter inside the join tree, below the query's own
-- aggregate. The NULL group passes HAVING but joins no row.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.key_i4, sum(l.measure) AS total
FROM query_offload_join_left AS l
WHERE l.key_i4 IN (
    SELECT r.key_i4
    FROM query_offload_join_right AS r
    GROUP BY r.key_i4
    HAVING sum(r.measure) > 250
)
GROUP BY l.key_i4
ORDER BY l.key_i4;
SELECT l.key_i4, sum(l.measure) AS total
FROM query_offload_join_left AS l
WHERE l.key_i4 IN (
    SELECT r.key_i4
    FROM query_offload_join_right AS r
    GROUP BY r.key_i4
    HAVING sum(r.measure) > 250
)
GROUP BY l.key_i4
ORDER BY l.key_i4;
SET lagodb.query_offload_mode = 'off';
SELECT l.key_i4, sum(l.measure) AS total
FROM query_offload_join_left AS l
WHERE l.key_i4 IN (
    SELECT r.key_i4
    FROM query_offload_join_right AS r
    GROUP BY r.key_i4
    HAVING sum(r.measure) > 250
)
GROUP BY l.key_i4
ORDER BY l.key_i4;

-- g.key_i4 equals l.key_i4, so PostgreSQL 16 and later group by l.id and
-- l.key_i4 alone. HAVING still reads g.key_i4 as the query's own grouping
-- key, not as the subquery's output of the same number.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id, l.key_i4, max(g.top) AS top
FROM query_offload_join_left AS l
JOIN (
    SELECT r.key_i4, max(r.measure) AS top
    FROM query_offload_join_right AS r
    GROUP BY r.key_i4
) AS g ON g.key_i4 = l.key_i4
GROUP BY l.id, l.key_i4, g.key_i4
HAVING max(g.top) > g.key_i4 * 100
ORDER BY l.id;
SELECT l.id, l.key_i4, max(g.top) AS top
FROM query_offload_join_left AS l
JOIN (
    SELECT r.key_i4, max(r.measure) AS top
    FROM query_offload_join_right AS r
    GROUP BY r.key_i4
) AS g ON g.key_i4 = l.key_i4
GROUP BY l.id, l.key_i4, g.key_i4
HAVING max(g.top) > g.key_i4 * 100
ORDER BY l.id;
SET lagodb.query_offload_mode = 'off';
SELECT l.id, l.key_i4, max(g.top) AS top
FROM query_offload_join_left AS l
JOIN (
    SELECT r.key_i4, max(r.measure) AS top
    FROM query_offload_join_right AS r
    GROUP BY r.key_i4
) AS g ON g.key_i4 = l.key_i4
GROUP BY l.id, l.key_i4, g.key_i4
HAVING max(g.top) > g.key_i4 * 100
ORDER BY l.id;

-- A grouped subquery nested in another one is imported the same way.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT a.label, s.groups
FROM query_offload_join_aux AS a
JOIN (
    SELECT n.key_i4, count(*) AS groups
    FROM (
        SELECT r.key_i4, r.key_i8
        FROM query_offload_join_right AS r
        GROUP BY r.key_i4, r.key_i8
        HAVING sum(r.measure) > 150
    ) AS n
    GROUP BY n.key_i4
) AS s ON s.key_i4 = a.key_i4
ORDER BY a.label;
SELECT a.label, s.groups
FROM query_offload_join_aux AS a
JOIN (
    SELECT n.key_i4, count(*) AS groups
    FROM (
        SELECT r.key_i4, r.key_i8
        FROM query_offload_join_right AS r
        GROUP BY r.key_i4, r.key_i8
        HAVING sum(r.measure) > 150
    ) AS n
    GROUP BY n.key_i4
) AS s ON s.key_i4 = a.key_i4
ORDER BY a.label;
SET lagodb.query_offload_mode = 'off';
SELECT a.label, s.groups
FROM query_offload_join_aux AS a
JOIN (
    SELECT n.key_i4, count(*) AS groups
    FROM (
        SELECT r.key_i4, r.key_i8
        FROM query_offload_join_right AS r
        GROUP BY r.key_i4, r.key_i8
        HAVING sum(r.measure) > 150
    ) AS n
    GROUP BY n.key_i4
) AS s ON s.key_i4 = a.key_i4
ORDER BY a.label;

-- A subquery's HAVING stays above its aggregate: random() < 0 passes no
-- group, so the outer count is zero, where filtering the aggregated rows
-- instead would leave one group counting zero.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows
FROM (
    SELECT count(*) AS n
    FROM query_offload_join_right AS r
    HAVING random() < 0
) AS s;
SELECT count(*) AS rows
FROM (
    SELECT count(*) AS n
    FROM query_offload_join_right AS r
    HAVING random() < 0
) AS s;

-- Grouping by two columns leaves the subquery not unique on its EXISTS
-- column, so the semijoin stays. Its clause comes first in the equivalence
-- class, so PostgreSQL writes the join above with the subquery's column,
-- which the semijoin hides: the native join condition must read g.key_i4,
-- and the offloaded plan reads its equivalent l.key_i4 instead.
-- join_collapse_limit keeps the semijoin below the join with aux.
SET join_collapse_limit = 1;
SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT s.id, a.label
FROM (
    SELECT l.*
    FROM query_offload_join_left AS l
    WHERE EXISTS (
        SELECT 1
        FROM (
            SELECT r.key_i4, r.key_i8
            FROM query_offload_join_right AS r
            GROUP BY r.key_i4, r.key_i8
        ) AS g
        WHERE g.key_i4 = l.key_i4
    )
) AS s
JOIN query_offload_join_aux AS a ON a.key_i4 = s.key_i4
ORDER BY s.id;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT s.id, a.label
FROM (
    SELECT l.*
    FROM query_offload_join_left AS l
    WHERE EXISTS (
        SELECT 1
        FROM (
            SELECT r.key_i4, r.key_i8
            FROM query_offload_join_right AS r
            GROUP BY r.key_i4, r.key_i8
        ) AS g
        WHERE g.key_i4 = l.key_i4
    )
) AS s
JOIN query_offload_join_aux AS a ON a.key_i4 = s.key_i4
ORDER BY s.id;
SELECT s.id, a.label
FROM (
    SELECT l.*
    FROM query_offload_join_left AS l
    WHERE EXISTS (
        SELECT 1
        FROM (
            SELECT r.key_i4, r.key_i8
            FROM query_offload_join_right AS r
            GROUP BY r.key_i4, r.key_i8
        ) AS g
        WHERE g.key_i4 = l.key_i4
    )
) AS s
JOIN query_offload_join_aux AS a ON a.key_i4 = s.key_i4
ORDER BY s.id;
RESET join_collapse_limit;

-- ============================================================================
-- Join keys and pairs: forcing query offload hash joins a timestamp equality
-- key, whose microseconds the engine compares exactly. A non-equi join gets
-- no invented equi key: it compares every pair, as PostgreSQL's nested loop
-- does.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_timestamp = r.key_timestamp
ORDER BY left_id, right_id;
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_timestamp = r.key_timestamp
ORDER BY left_id, right_id;
SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_timestamp = r.key_timestamp
ORDER BY left_id, right_id;
SELECT l.id AS left_id, r.id AS right_id
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_timestamp = r.key_timestamp
ORDER BY left_id, right_id;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_i4 < r.key_i4;
SELECT count(*)
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_i4 < r.key_i4;
SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_i4 < r.key_i4;
SELECT count(*)
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r
  ON l.key_i4 < r.key_i4;

-- PostgreSQL 18 can implement a semi join by hashing the smaller preserved
-- side and scanning the larger non-preserved side. The resulting physical
-- JOIN_RIGHT_SEMI must be normalized back to a logical left semi join before
-- constructing the DataFusion plan.
INSERT INTO query_offload_join_left (id, key_i4)
SELECT 1000 + value, value
FROM generate_series(1, 100) AS value;
ANALYZE query_offload_join_left;
ANALYZE query_offload_join_right;

SET enable_nestloop = off;
SET enable_mergejoin = off;
SET lagodb.query_offload_mode = 'off';
-- PostgreSQL 15 to 17 have no JOIN_RIGHT_SEMI; their alternate outputs use a
-- hash semi join. On PostgreSQL 18 the native plan must choose a right semi
-- join, or the offloaded plan below no longer covers the normalization.
EXPLAIN (COSTS OFF)
SELECT r.id
FROM query_offload_join_right AS r
WHERE EXISTS (
    SELECT 1
    FROM query_offload_join_left AS l
    WHERE l.key_i4 = r.key_i4
)
ORDER BY r.id;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT r.id
FROM query_offload_join_right AS r
WHERE EXISTS (
    SELECT 1
    FROM query_offload_join_left AS l
    WHERE l.key_i4 = r.key_i4
)
ORDER BY r.id;

SELECT r.id
FROM query_offload_join_right AS r
WHERE EXISTS (
    SELECT 1
    FROM query_offload_join_left AS l
    WHERE l.key_i4 = r.key_i4
)
ORDER BY r.id;

RESET enable_nestloop;
RESET enable_mergejoin;

-- With only nested loops, PostgreSQL scans an inner relation parameterized
-- by part of the outer side and drops the join clauses that scan enforces
-- from the join's own restrictions. The native plan must keep such a scan
-- below a join that still has a clause of its own, or the offloaded plan no
-- longer covers recovering them. Every pair row must name a joined pair:
-- (1, 102) matches each relation alone but not the pair.
CREATE TABLE query_offload_join_pair (
    left_id integer,
    right_id integer
) USING iceberg;

INSERT INTO query_offload_join_pair VALUES
    (1, 101),
    (2, 103),
    (1, 102);

SET enable_hashjoin = off;
SET enable_mergejoin = off;
SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT p.left_id, p.right_id
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r ON r.key_i4 = l.key_i4
JOIN query_offload_join_pair AS p ON p.left_id = l.id AND p.right_id = r.id
ORDER BY p.left_id, p.right_id;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT p.left_id, p.right_id
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r ON r.key_i4 = l.key_i4
JOIN query_offload_join_pair AS p ON p.left_id = l.id AND p.right_id = r.id
ORDER BY p.left_id, p.right_id;
SELECT p.left_id, p.right_id
FROM query_offload_join_left AS l
JOIN query_offload_join_right AS r ON r.key_i4 = l.key_i4
JOIN query_offload_join_pair AS p ON p.left_id = l.id AND p.right_id = r.id
ORDER BY p.left_id, p.right_id;

-- PostgreSQL also implements a semijoin as an inner join over its
-- unique-ified subquery input, which the native plan must show. The
-- duplicate inner key 2 must still match each outer row once.
SET lagodb.query_offload_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT l.id
FROM query_offload_join_left AS l
WHERE l.key_i4 IN (SELECT r.key_i4 FROM query_offload_join_right AS r)
ORDER BY l.id;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT l.id
FROM query_offload_join_left AS l
WHERE l.key_i4 IN (SELECT r.key_i4 FROM query_offload_join_right AS r)
ORDER BY l.id;
SELECT l.id
FROM query_offload_join_left AS l
WHERE l.key_i4 IN (SELECT r.key_i4 FROM query_offload_join_right AS r)
ORDER BY l.id;

RESET enable_hashjoin;
RESET enable_mergejoin;

-- ============================================================================
-- Cleanup
-- ============================================================================

DROP TABLE query_offload_join_pair;
DROP TABLE query_offload_join_aux;
DROP TABLE query_offload_join_right;
DROP TABLE query_offload_join_left;

RESET lagodb.query_batch_rows;
RESET lagodb.query_offload_mode;
RESET lagodb.customscan_mode;
