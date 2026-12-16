--
-- QUERY_OFFLOAD_WINDOWS
--
-- Window aggregates, frames, window run conditions, bigint ranking functions
-- (row_number, rank, dense_rank), ordering by NUMERIC aggregates, and DISTINCT
-- over windows for managed Iceberg query offload.
--
-- Scope vs. sibling regression suites:
--   * query_offload_windows.sql covers window functions, frames, run
--     conditions, and DISTINCT-over-window on managed Iceberg tables.
--   * query_offload_grouping_sets.sql covers ROLLUP/GROUPING and derived
--     grouped subqueries.
--   * query_offload_setops.sql covers UNION/INTERSECT/EXCEPT.
--   * query_offload_ctes.sql covers CTEs, InitPlans, and mark joins.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA query_offload_windows;
SET search_path = query_offload_windows, public;
\i include/explain_text.sql

CREATE TABLE inventory (
    item_id integer,
    warehouse text COLLATE "C",
    stock_date date,
    quantity integer
) USING iceberg;

INSERT INTO inventory VALUES
    (1, 'east', DATE '2000-02-15', 10),
    (1, 'east', DATE '2000-03-20', 20),
    (2, 'east', DATE '2000-02-15', 10),
    (2, 'east', DATE '2000-03-20', 12),
    (1, 'west', DATE '2000-02-20', 8),
    (1, 'west', DATE '2000-03-15', 8),
    (2, 'west', DATE '2000-03-01', 0),
    (2, 'west', DATE '2000-03-25', 5),
    (3, 'east', DATE '2000-02-11', NULL);

SET lagodb.query_offload_mode = 'force';

-- ============================================================================
-- Window run conditions over ranked grouped subqueries.
-- ============================================================================

-- PostgreSQL turns `rk <= 1` into the window's run condition and removes it
-- above the subquery.
EXPLAIN (COSTS OFF)
SELECT *
FROM (
    SELECT warehouse, item_id, sum(quantity) AS total,
           rank() OVER (PARTITION BY warehouse ORDER BY sum(quantity) DESC) AS rk
    FROM inventory
    GROUP BY warehouse, item_id
) AS ranked
WHERE rk <= 1
ORDER BY warehouse, item_id;

SELECT *
FROM (
    SELECT warehouse, item_id, sum(quantity) AS total,
           rank() OVER (PARTITION BY warehouse ORDER BY sum(quantity) DESC) AS rk
    FROM inventory
    GROUP BY warehouse, item_id
) AS ranked
WHERE rk <= 1
ORDER BY warehouse, item_id;

-- An equality on the rank stays above the subquery as well as becoming its
-- run condition, and reads the rank the outer query does not select.
EXPLAIN (COSTS OFF)
SELECT warehouse, item_id
FROM (
    SELECT warehouse, item_id, sum(quantity) AS total,
           rank() OVER (PARTITION BY warehouse ORDER BY sum(quantity) DESC) AS rk
    FROM inventory
    GROUP BY warehouse, item_id
) AS ranked
WHERE rk = 1
ORDER BY warehouse, item_id;

SELECT warehouse, item_id
FROM (
    SELECT warehouse, item_id, sum(quantity) AS total,
           rank() OVER (PARTITION BY warehouse ORDER BY sum(quantity) DESC) AS rk
    FROM inventory
    GROUP BY warehouse, item_id
) AS ranked
WHERE rk = 1
ORDER BY warehouse, item_id;

-- ============================================================================
-- Top-level, ungrouped-subquery, and non-run-condition window queries.
-- ============================================================================

-- Window aggregates over grouped rows at the top level: a partition total
-- of each group's sum and a row number over all groups.
EXPLAIN (COSTS OFF)
SELECT warehouse, item_id, sum(quantity) AS total,
       sum(sum(quantity)) OVER (PARTITION BY warehouse) AS warehouse_total,
       row_number() OVER (ORDER BY warehouse, item_id) AS position
FROM inventory
GROUP BY warehouse, item_id
ORDER BY warehouse, item_id;

SELECT warehouse, item_id, sum(quantity) AS total,
       sum(sum(quantity)) OVER (PARTITION BY warehouse) AS warehouse_total,
       row_number() OVER (ORDER BY warehouse, item_id) AS position
FROM inventory
GROUP BY warehouse, item_id
ORDER BY warehouse, item_id;

-- Windows over the rows of an ungrouped subquery: a running sum, a
-- partition count and maximum, and a dense rank without partitions.
EXPLAIN (COSTS OFF)
SELECT *
FROM (
    SELECT item_id, stock_date, quantity,
           sum(quantity) OVER (PARTITION BY item_id ORDER BY stock_date
                               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
               AS running,
           count(*) OVER (PARTITION BY item_id) AS n,
           max(quantity) OVER (PARTITION BY item_id) AS top,
           dense_rank() OVER (ORDER BY item_id) AS item_rank
    FROM inventory
    WHERE warehouse = 'east'
) AS w
ORDER BY item_id, stock_date;

SELECT *
FROM (
    SELECT item_id, stock_date, quantity,
           sum(quantity) OVER (PARTITION BY item_id ORDER BY stock_date
                               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
               AS running,
           count(*) OVER (PARTITION BY item_id) AS n,
           max(quantity) OVER (PARTITION BY item_id) AS top,
           dense_rank() OVER (ORDER BY item_id) AS item_rank
    FROM inventory
    WHERE warehouse = 'east'
) AS w
ORDER BY item_id, stock_date;

-- A window over a subquery read with a qual on a window output that is no
-- run condition: it stays on the subquery relation.
EXPLAIN (COSTS OFF)
SELECT warehouse, item_id, share
FROM (
    SELECT warehouse, item_id,
           sum(quantity) AS total,
           sum(sum(quantity)) OVER (PARTITION BY warehouse) AS share
    FROM inventory
    GROUP BY warehouse, item_id
) AS s
WHERE total * 2 > share
ORDER BY warehouse, item_id;

SELECT warehouse, item_id, share
FROM (
    SELECT warehouse, item_id,
           sum(quantity) AS total,
           sum(sum(quantity)) OVER (PARTITION BY warehouse) AS share
    FROM inventory
    GROUP BY warehouse, item_id
) AS s
WHERE total * 2 > share
ORDER BY warehouse, item_id;

-- DISTINCT over a window: one row per warehouse total.
EXPLAIN (COSTS OFF)
SELECT DISTINCT warehouse, sum(quantity) OVER (PARTITION BY warehouse) AS total
FROM inventory
ORDER BY warehouse;

SELECT DISTINCT warehouse, sum(quantity) OVER (PARTITION BY warehouse) AS total
FROM inventory
ORDER BY warehouse;

-- ============================================================================
-- Ordering by a NUMERIC aggregate.
-- ============================================================================

-- sum(numeric) has no typmod in PostgreSQL; the engine orders its
-- decimal(27, 2) values by coefficient, which is PostgreSQL's order by value,
-- peers included. Both the window's ORDER BY and the query's run in the
-- engine.
CREATE TABLE sale (
    warehouse text COLLATE "C",
    item_id integer,
    amount numeric(7, 2)
) USING iceberg;
INSERT INTO sale VALUES
    ('east', 1, 10.50), ('east', 1, 0.25), ('east', 2, 10.75),
    ('west', 1, 3.00), ('west', 2, 2.99), ('west', 2, 0.02), ('west', 3, NULL);

EXPLAIN (COSTS OFF)
SELECT warehouse, item_id, sum(amount) AS total,
       rank() OVER (PARTITION BY warehouse ORDER BY sum(amount) DESC) AS rk
FROM sale
GROUP BY warehouse, item_id
ORDER BY total DESC, warehouse, item_id;

SELECT warehouse, item_id, sum(amount) AS total,
       rank() OVER (PARTITION BY warehouse ORDER BY sum(amount) DESC) AS rk
FROM sale
GROUP BY warehouse, item_id
ORDER BY total DESC, warehouse, item_id;
DROP TABLE sale;

-- ============================================================================
-- character(n) CASE and UNION width propagation in window PARTITION BY.
-- ============================================================================

CREATE TABLE bpchar_win (
    cat character(4),
    sub character(4) COLLATE "C",
    cat_c character(4) COLLATE "C",
    wide character(8),
    amount numeric(7, 2)
) USING iceberg;

INSERT INTO bpchar_win VALUES
    ('c1',   's1', 'c1',   'c1',   10.00),
    ('c1  ', 's2', 'c1  ', 'c1  ', 20.00),
    ('c2',   's1', 'c2',   'c2',   15.00),
    ('c2',   's2', 'c2',   'c2',    5.00);

-- Window over ROLLUP partitioned by CASE WHEN ... THEN character(4) END (where
-- PG erases typmod to -1), under both default and explicit C collations.
EXPLAIN (COSTS OFF)
SELECT cat, sub, sum(amount) AS total,
       GROUPING(cat) + GROUPING(sub) AS lvl,
       rank() OVER (
           PARTITION BY GROUPING(cat) + GROUPING(sub),
                        CASE WHEN GROUPING(sub) = 0 THEN cat END
           ORDER BY sum(amount) DESC
       ) AS rk
FROM bpchar_win
GROUP BY ROLLUP (cat, sub)
ORDER BY lvl DESC, cat COLLATE "C" NULLS LAST, rk, sub NULLS LAST;

SELECT cat, sub, sum(amount) AS total,
       GROUPING(cat) + GROUPING(sub) AS lvl,
       rank() OVER (
           PARTITION BY GROUPING(cat) + GROUPING(sub),
                        CASE WHEN GROUPING(sub) = 0 THEN cat END
           ORDER BY sum(amount) DESC
       ) AS rk
FROM bpchar_win
GROUP BY ROLLUP (cat, sub)
ORDER BY lvl DESC, cat COLLATE "C" NULLS LAST, rk, sub NULLS LAST;

EXPLAIN (COSTS OFF)
SELECT cat_c, sub, sum(amount) AS total,
       rank() OVER (
           PARTITION BY CASE WHEN GROUPING(sub) = 0 THEN cat_c END
           ORDER BY sum(amount) DESC
       ) AS rk
FROM bpchar_win
GROUP BY ROLLUP (cat_c, sub)
ORDER BY cat_c NULLS LAST, rk, sub NULLS LAST;

SELECT cat_c, sub, sum(amount) AS total,
       rank() OVER (
           PARTITION BY CASE WHEN GROUPING(sub) = 0 THEN cat_c END
           ORDER BY sum(amount) DESC
       ) AS rk
FROM bpchar_win
GROUP BY ROLLUP (cat_c, sub)
ORDER BY cat_c NULLS LAST, rk, sub NULLS LAST;

-- Distinct UNION merging character(4) and NULL::bpchar feeds an outer WindowAgg
-- partitioned by CASE over the derived bpchar(-1) output.
EXPLAIN (COSTS OFF)
SELECT cat, sub, total, lvl,
       rank() OVER (
           PARTITION BY lvl, CASE WHEN lvl = 0 THEN cat END
           ORDER BY total DESC
       ) AS rk
FROM (
    SELECT cat, sub, sum(amount) AS total, 0 AS lvl
    FROM bpchar_win
    GROUP BY cat, sub
    UNION
    SELECT cat, NULL::bpchar AS sub, sum(amount) AS total, 1 AS lvl
    FROM bpchar_win
    GROUP BY cat
    UNION
    SELECT NULL::bpchar AS cat, NULL::bpchar AS sub, sum(amount) AS total, 2 AS lvl
    FROM bpchar_win
) AS u
ORDER BY lvl DESC, cat COLLATE "C" NULLS LAST, rk, sub NULLS LAST;

SELECT cat, sub, total, lvl,
       rank() OVER (
           PARTITION BY lvl, CASE WHEN lvl = 0 THEN cat END
           ORDER BY total DESC
       ) AS rk
FROM (
    SELECT cat, sub, sum(amount) AS total, 0 AS lvl
    FROM bpchar_win
    GROUP BY cat, sub
    UNION
    SELECT cat, NULL::bpchar AS sub, sum(amount) AS total, 1 AS lvl
    FROM bpchar_win
    GROUP BY cat
    UNION
    SELECT NULL::bpchar AS cat, NULL::bpchar AS sub, sum(amount) AS total, 2 AS lvl
    FROM bpchar_win
) AS u
ORDER BY lvl DESC, cat COLLATE "C" NULLS LAST, rk, sub NULLS LAST;

-- Mixed-width CASE (character(4) vs. character(8)) has Unknown execution width
-- and stays in PostgreSQL's WindowAgg.
SELECT pg_temp.explain_text($$
SELECT cat, amount,
       rank() OVER (
           PARTITION BY CASE WHEN amount >= 15 THEN cat ELSE wide END
           ORDER BY amount DESC
       ) AS rk
FROM bpchar_win
ORDER BY cat, amount DESC
$$);

SELECT cat, amount,
       rank() OVER (
           PARTITION BY CASE WHEN amount >= 15 THEN cat ELSE wide END
           ORDER BY amount DESC
       ) AS rk
FROM bpchar_win
ORDER BY cat, amount DESC;

DROP TABLE bpchar_win;

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET lagodb.query_offload_mode;
RESET search_path;
DROP FUNCTION pg_temp.explain_text(text, boolean, boolean, boolean, boolean, boolean);
DROP SCHEMA query_offload_windows CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
