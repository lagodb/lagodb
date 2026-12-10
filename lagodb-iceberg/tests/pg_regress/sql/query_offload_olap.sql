-- query_offload_olap.sql
-- Query offload of the analytic query shapes of a decision-support workload.
-- PostgreSQL 18 prints named WindowAgg clauses (`Window: w1 AS (...)` and
-- `rank() OVER w1`); _1.out is PG 17 (`rank() OVER (?)`), _2.out is PG 16
-- (also `InitPlan N (returns $M)`), and _3.out is PG 15 (no zero-cost
-- trivial SubqueryScan, so forced DerivedRelationCandidate absorbs outer Sort/Limit).

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;

CREATE TABLE olap_item (
    item_id integer,
    price numeric(7, 2)
) USING iceberg;

CREATE TABLE olap_inventory (
    item_id integer,
    warehouse text COLLATE "C",
    stock_date date,
    quantity integer
) USING iceberg;

CREATE TABLE olap_customer (
    customer_id integer NOT NULL,
    region text COLLATE "C" NOT NULL
) USING iceberg;

CREATE TABLE olap_sale (
    customer_id integer NOT NULL,
    channel text COLLATE "C",
    amount numeric(7, 2)
) USING iceberg;

INSERT INTO olap_item VALUES
    (1, 10.00),
    (2, 20.00),
    (3, 30.00),
    (4, 40.00);

INSERT INTO olap_inventory VALUES
    (1, 'east', DATE '2000-02-15', 10),
    (1, 'east', DATE '2000-03-20', 20),
    (2, 'east', DATE '2000-02-15', 10),
    (2, 'east', DATE '2000-03-20', 12),
    (1, 'west', DATE '2000-02-20', 8),
    (1, 'west', DATE '2000-03-15', 8),
    (2, 'west', DATE '2000-03-01', 0),
    (2, 'west', DATE '2000-03-25', 5),
    (3, 'east', DATE '2000-02-11', NULL);

INSERT INTO olap_customer VALUES
    (1, 'north'),
    (2, 'south'),
    (3, 'east'),
    (4, 'north'),
    (5, 'east');

INSERT INTO olap_sale VALUES
    (1, 'web', 10.00),
    (1, 'store', 5.00),
    (2, 'store', 20.00),
    (3, 'catalog', 30.00),
    (5, 'web', NULL);

-- ============================================================================
-- A query reading one grouped subquery: PostgreSQL pushes the outer WHERE
-- into the subquery's HAVING, and nothing joins or groups above it.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT *
FROM (
    SELECT warehouse, item_id,
           sum(CASE WHEN stock_date < DATE '2000-03-11'
                    THEN quantity ELSE 0 END) AS before_qty,
           sum(CASE WHEN stock_date >= DATE '2000-03-11'
                    THEN quantity ELSE 0 END) AS after_qty
    FROM olap_inventory
    GROUP BY warehouse, item_id
) AS x
WHERE CASE WHEN before_qty > 0 THEN (after_qty * 1.000) / before_qty
           ELSE NULL END BETWEEN 2.000 / 3.000 AND 3.000 / 2.000
ORDER BY warehouse, item_id
LIMIT 100;
SELECT *
FROM (
    SELECT warehouse, item_id,
           sum(CASE WHEN stock_date < DATE '2000-03-11'
                    THEN quantity ELSE 0 END) AS before_qty,
           sum(CASE WHEN stock_date >= DATE '2000-03-11'
                    THEN quantity ELSE 0 END) AS after_qty
    FROM olap_inventory
    GROUP BY warehouse, item_id
) AS x
WHERE CASE WHEN before_qty > 0 THEN (after_qty * 1.000) / before_qty
           ELSE NULL END BETWEEN 2.000 / 3.000 AND 3.000 / 2.000
ORDER BY warehouse, item_id
LIMIT 100;
SET lagodb.query_offload_mode = 'off';
SELECT *
FROM (
    SELECT warehouse, item_id,
           sum(CASE WHEN stock_date < DATE '2000-03-11'
                    THEN quantity ELSE 0 END) AS before_qty,
           sum(CASE WHEN stock_date >= DATE '2000-03-11'
                    THEN quantity ELSE 0 END) AS after_qty
    FROM olap_inventory
    GROUP BY warehouse, item_id
) AS x
WHERE CASE WHEN before_qty > 0 THEN (after_qty * 1.000) / before_qty
           ELSE NULL END BETWEEN 2.000 / 3.000 AND 3.000 / 2.000
ORDER BY warehouse, item_id
LIMIT 100;

-- ============================================================================
-- A grouped subquery's computed column is evaluated at the subquery's exit,
-- below the outer join: item 4 has no inventory and reads NULL, not the 0
-- that COALESCE gives item 3, whose quantities are all NULL.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT i.item_id, s.top
FROM olap_item AS i
LEFT JOIN (
    SELECT item_id, coalesce(max(quantity), 0) AS top
    FROM olap_inventory
    GROUP BY item_id
) AS s ON s.item_id = i.item_id
ORDER BY i.item_id;
SELECT i.item_id, s.top
FROM olap_item AS i
LEFT JOIN (
    SELECT item_id, coalesce(max(quantity), 0) AS top
    FROM olap_inventory
    GROUP BY item_id
) AS s ON s.item_id = i.item_id
ORDER BY i.item_id;
SET lagodb.query_offload_mode = 'off';
SELECT i.item_id, s.top
FROM olap_item AS i
LEFT JOIN (
    SELECT item_id, coalesce(max(quantity), 0) AS top
    FROM olap_inventory
    GROUP BY item_id
) AS s ON s.item_id = i.item_id
ORDER BY i.item_id;

-- ============================================================================
-- Keyless joins, NUMERIC rounding and casts, and text functions: the cross
-- join keeps every pair, round and the numeric typmod cast round half away
-- from zero, upper/lower map ASCII letters under a C collation, and
-- substring counts characters from 1.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT i.item_id, v.warehouse,
       round(i.price * 1.15, 1) AS rounded,
       (i.price / 3)::numeric(9, 3) AS typed,
       abs(i.price - 25.00) AS distance,
       round(i.price)::integer AS whole,
       concat(upper(v.warehouse), '/', lower(upper(v.warehouse))) AS label,
       substring(v.warehouse, 1, 2) AS prefix
FROM olap_item AS i
CROSS JOIN olap_inventory AS v
WHERE v.stock_date = DATE '2000-02-15' AND v.item_id = 1
ORDER BY i.item_id, v.warehouse;
SELECT i.item_id, v.warehouse,
       round(i.price * 1.15, 1) AS rounded,
       (i.price / 3)::numeric(9, 3) AS typed,
       abs(i.price - 25.00) AS distance,
       round(i.price)::integer AS whole,
       concat(upper(v.warehouse), '/', lower(upper(v.warehouse))) AS label,
       substring(v.warehouse, 1, 2) AS prefix
FROM olap_item AS i
CROSS JOIN olap_inventory AS v
WHERE v.stock_date = DATE '2000-02-15' AND v.item_id = 1
ORDER BY i.item_id, v.warehouse;
SET lagodb.query_offload_mode = 'off';
SELECT i.item_id, v.warehouse,
       round(i.price * 1.15, 1) AS rounded,
       (i.price / 3)::numeric(9, 3) AS typed,
       abs(i.price - 25.00) AS distance,
       round(i.price)::integer AS whole,
       concat(upper(v.warehouse), '/', lower(upper(v.warehouse))) AS label,
       substring(v.warehouse, 1, 2) AS prefix
FROM olap_item AS i
CROSS JOIN olap_inventory AS v
WHERE v.stock_date = DATE '2000-02-15' AND v.item_id = 1
ORDER BY i.item_id, v.warehouse;

-- ============================================================================
-- A join filter comparing one relation's date with another's date plus a
-- number of days: only the first east stock of items 1 and 2 has a west
-- stock more than 20 days later.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT e.item_id, e.stock_date AS east_date, w.stock_date AS west_date
FROM olap_inventory AS e
JOIN olap_inventory AS w ON w.item_id = e.item_id
WHERE e.warehouse = 'east' AND w.warehouse = 'west'
  AND w.stock_date > e.stock_date + 20
ORDER BY 1, 2, 3;
SELECT e.item_id, e.stock_date AS east_date, w.stock_date AS west_date
FROM olap_inventory AS e
JOIN olap_inventory AS w ON w.item_id = e.item_id
WHERE e.warehouse = 'east' AND w.warehouse = 'west'
  AND w.stock_date > e.stock_date + 20
ORDER BY 1, 2, 3;
SET lagodb.query_offload_mode = 'off';
SELECT e.item_id, e.stock_date AS east_date, w.stock_date AS west_date
FROM olap_inventory AS e
JOIN olap_inventory AS w ON w.item_id = e.item_id
WHERE e.warehouse = 'east' AND w.warehouse = 'west'
  AND w.stock_date > e.stock_date + 20
ORDER BY 1, 2, 3;

-- ============================================================================
-- A UNION ALL in FROM flattened into an appendrel of single-table leaves:
-- each leaf scans with its own filter and computes its columns, a constant
-- among them, and the outer query groups the combined rows.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT channel, item_id, sum(quantity) AS quantity, count(*) AS n
FROM (
    SELECT 'stock'::text COLLATE "C" AS channel, item_id, quantity
    FROM olap_inventory
    WHERE warehouse = 'east'
    UNION ALL
    SELECT 'catalog'::text COLLATE "C", item_id, item_id * 2
    FROM olap_item
    WHERE price > 15
) AS s
GROUP BY channel, item_id
ORDER BY channel, item_id;
SELECT channel, item_id, sum(quantity) AS quantity, count(*) AS n
FROM (
    SELECT 'stock'::text COLLATE "C" AS channel, item_id, quantity
    FROM olap_inventory
    WHERE warehouse = 'east'
    UNION ALL
    SELECT 'catalog'::text COLLATE "C", item_id, item_id * 2
    FROM olap_item
    WHERE price > 15
) AS s
GROUP BY channel, item_id
ORDER BY channel, item_id;
SET lagodb.query_offload_mode = 'off';
SELECT channel, item_id, sum(quantity) AS quantity, count(*) AS n
FROM (
    SELECT 'stock'::text COLLATE "C" AS channel, item_id, quantity
    FROM olap_inventory
    WHERE warehouse = 'east'
    UNION ALL
    SELECT 'catalog'::text COLLATE "C", item_id, item_id * 2
    FROM olap_item
    WHERE price > 15
) AS s
GROUP BY channel, item_id
ORDER BY channel, item_id;

-- ============================================================================
-- A UNION ALL member that joins stays a subquery planned on its own; the
-- combined rows join an outer relation.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT s.item_id, s.amount, i.price
FROM (
    SELECT v.item_id, v.quantity * it.price AS amount
    FROM olap_inventory AS v
    JOIN olap_item AS it ON it.item_id = v.item_id
    WHERE v.warehouse = 'west'
    UNION ALL
    SELECT item_id, item_id * price
    FROM olap_item
) AS s
JOIN olap_item AS i ON i.item_id = s.item_id
ORDER BY s.item_id, s.amount;
SELECT s.item_id, s.amount, i.price
FROM (
    SELECT v.item_id, v.quantity * it.price AS amount
    FROM olap_inventory AS v
    JOIN olap_item AS it ON it.item_id = v.item_id
    WHERE v.warehouse = 'west'
    UNION ALL
    SELECT item_id, item_id * price
    FROM olap_item
) AS s
JOIN olap_item AS i ON i.item_id = s.item_id
ORDER BY s.item_id, s.amount;
SET lagodb.query_offload_mode = 'off';
SELECT s.item_id, s.amount, i.price
FROM (
    SELECT v.item_id, v.quantity * it.price AS amount
    FROM olap_inventory AS v
    JOIN olap_item AS it ON it.item_id = v.item_id
    WHERE v.warehouse = 'west'
    UNION ALL
    SELECT item_id, item_id * price
    FROM olap_item
) AS s
JOIN olap_item AS i ON i.item_id = s.item_id
ORDER BY s.item_id, s.amount;

-- ============================================================================
-- A distinct UNION in FROM joined to an outer relation.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT i.item_id, i.price
FROM olap_item AS i
JOIN (
    SELECT item_id FROM olap_inventory WHERE warehouse = 'east'
    UNION
    SELECT item_id FROM olap_item WHERE price > 35
) AS u ON u.item_id = i.item_id
ORDER BY i.item_id;
SELECT i.item_id, i.price
FROM olap_item AS i
JOIN (
    SELECT item_id FROM olap_inventory WHERE warehouse = 'east'
    UNION
    SELECT item_id FROM olap_item WHERE price > 35
) AS u ON u.item_id = i.item_id
ORDER BY i.item_id;
SET lagodb.query_offload_mode = 'off';
SELECT i.item_id, i.price
FROM olap_item AS i
JOIN (
    SELECT item_id FROM olap_inventory WHERE warehouse = 'east'
    UNION
    SELECT item_id FROM olap_item WHERE price > 35
) AS u ON u.item_id = i.item_id
ORDER BY i.item_id;

-- ============================================================================
-- INTERSECT and EXCEPT of DISTINCT leaves, counted above. EXCEPT compares
-- NULLs as equal: the NULL quantity of item 3 is removed.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM (
    SELECT DISTINCT item_id, warehouse
    FROM olap_inventory
    WHERE stock_date < DATE '2000-03-01'
    INTERSECT
    SELECT DISTINCT item_id, warehouse
    FROM olap_inventory
    WHERE stock_date >= DATE '2000-03-01'
) AS both_periods;
SELECT count(*)
FROM (
    SELECT DISTINCT item_id, warehouse
    FROM olap_inventory
    WHERE stock_date < DATE '2000-03-01'
    INTERSECT
    SELECT DISTINCT item_id, warehouse
    FROM olap_inventory
    WHERE stock_date >= DATE '2000-03-01'
) AS both_periods;
SET lagodb.query_offload_mode = 'off';
SELECT count(*)
FROM (
    SELECT DISTINCT item_id, warehouse
    FROM olap_inventory
    WHERE stock_date < DATE '2000-03-01'
    INTERSECT
    SELECT DISTINCT item_id, warehouse
    FROM olap_inventory
    WHERE stock_date >= DATE '2000-03-01'
) AS both_periods;

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT warehouse, quantity
FROM (
    SELECT warehouse, quantity FROM olap_inventory
    EXCEPT
    SELECT warehouse, quantity FROM olap_inventory WHERE item_id = 3
) AS rest
ORDER BY warehouse, quantity;
SELECT warehouse, quantity
FROM (
    SELECT warehouse, quantity FROM olap_inventory
    EXCEPT
    SELECT warehouse, quantity FROM olap_inventory WHERE item_id = 3
) AS rest
ORDER BY warehouse, quantity;
SET lagodb.query_offload_mode = 'off';
SELECT warehouse, quantity
FROM (
    SELECT warehouse, quantity FROM olap_inventory
    EXCEPT
    SELECT warehouse, quantity FROM olap_inventory WHERE item_id = 3
) AS rest
ORDER BY warehouse, quantity;

-- ============================================================================
-- ROLLUP with GROUPING: each grouping set's rows, the keys outside the set
-- NULL, and GROUPING's bit set for each argument the set lacks.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT warehouse, item_id, sum(quantity) AS quantity,
       GROUPING(warehouse, item_id) AS level,
       GROUPING(item_id) AS item_level
FROM olap_inventory
GROUP BY ROLLUP (warehouse, item_id)
ORDER BY level, warehouse, item_id;
SELECT warehouse, item_id, sum(quantity) AS quantity,
       GROUPING(warehouse, item_id) AS level,
       GROUPING(item_id) AS item_level
FROM olap_inventory
GROUP BY ROLLUP (warehouse, item_id)
ORDER BY level, warehouse, item_id;
SET lagodb.query_offload_mode = 'off';
SELECT warehouse, item_id, sum(quantity) AS quantity,
       GROUPING(warehouse, item_id) AS level,
       GROUPING(item_id) AS item_level
FROM olap_inventory
GROUP BY ROLLUP (warehouse, item_id)
ORDER BY level, warehouse, item_id;

-- ============================================================================
-- A ROLLUP in a subquery in FROM, read with a value computed over GROUPING.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT *
FROM (
    SELECT CASE WHEN GROUPING(warehouse) = 0 THEN warehouse END AS place,
           count(*) AS n,
           max(quantity) AS top
    FROM olap_inventory
    GROUP BY ROLLUP (warehouse)
) AS r
ORDER BY place;
SELECT *
FROM (
    SELECT CASE WHEN GROUPING(warehouse) = 0 THEN warehouse END AS place,
           count(*) AS n,
           max(quantity) AS top
    FROM olap_inventory
    GROUP BY ROLLUP (warehouse)
) AS r
ORDER BY place;
SET lagodb.query_offload_mode = 'off';
SELECT *
FROM (
    SELECT CASE WHEN GROUPING(warehouse) = 0 THEN warehouse END AS place,
           count(*) AS n,
           max(quantity) AS top
    FROM olap_inventory
    GROUP BY ROLLUP (warehouse)
) AS r
ORDER BY place;

-- ============================================================================
-- A ranked grouped subquery filtered by its rank: PostgreSQL turns the outer
-- qual into the window's run condition and removes it above the subquery.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT *
FROM (
    SELECT warehouse, item_id, sum(quantity) AS total,
           rank() OVER (PARTITION BY warehouse ORDER BY sum(quantity) DESC) AS rk
    FROM olap_inventory
    GROUP BY warehouse, item_id
) AS ranked
WHERE rk <= 1
ORDER BY warehouse, item_id;
SELECT *
FROM (
    SELECT warehouse, item_id, sum(quantity) AS total,
           rank() OVER (PARTITION BY warehouse ORDER BY sum(quantity) DESC) AS rk
    FROM olap_inventory
    GROUP BY warehouse, item_id
) AS ranked
WHERE rk <= 1
ORDER BY warehouse, item_id;
SET lagodb.query_offload_mode = 'off';
SELECT *
FROM (
    SELECT warehouse, item_id, sum(quantity) AS total,
           rank() OVER (PARTITION BY warehouse ORDER BY sum(quantity) DESC) AS rk
    FROM olap_inventory
    GROUP BY warehouse, item_id
) AS ranked
WHERE rk <= 1
ORDER BY warehouse, item_id;

-- An equality on the rank stays above the subquery as well as becoming its
-- run condition, and reads the rank the outer query does not select.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT warehouse, item_id
FROM (
    SELECT warehouse, item_id, sum(quantity) AS total,
           rank() OVER (PARTITION BY warehouse ORDER BY sum(quantity) DESC) AS rk
    FROM olap_inventory
    GROUP BY warehouse, item_id
) AS ranked
WHERE rk = 1
ORDER BY warehouse, item_id;
SELECT warehouse, item_id
FROM (
    SELECT warehouse, item_id, sum(quantity) AS total,
           rank() OVER (PARTITION BY warehouse ORDER BY sum(quantity) DESC) AS rk
    FROM olap_inventory
    GROUP BY warehouse, item_id
) AS ranked
WHERE rk = 1
ORDER BY warehouse, item_id;
SET lagodb.query_offload_mode = 'off';
SELECT warehouse, item_id
FROM (
    SELECT warehouse, item_id, sum(quantity) AS total,
           rank() OVER (PARTITION BY warehouse ORDER BY sum(quantity) DESC) AS rk
    FROM olap_inventory
    GROUP BY warehouse, item_id
) AS ranked
WHERE rk = 1
ORDER BY warehouse, item_id;

-- ============================================================================
-- Window aggregates over grouped rows at the top level: a partition total
-- of each group's sum and a row number over all groups.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT warehouse, item_id, sum(quantity) AS total,
       sum(sum(quantity)) OVER (PARTITION BY warehouse) AS warehouse_total,
       row_number() OVER (ORDER BY warehouse, item_id) AS position
FROM olap_inventory
GROUP BY warehouse, item_id
ORDER BY warehouse, item_id;
SELECT warehouse, item_id, sum(quantity) AS total,
       sum(sum(quantity)) OVER (PARTITION BY warehouse) AS warehouse_total,
       row_number() OVER (ORDER BY warehouse, item_id) AS position
FROM olap_inventory
GROUP BY warehouse, item_id
ORDER BY warehouse, item_id;
SET lagodb.query_offload_mode = 'off';
SELECT warehouse, item_id, sum(quantity) AS total,
       sum(sum(quantity)) OVER (PARTITION BY warehouse) AS warehouse_total,
       row_number() OVER (ORDER BY warehouse, item_id) AS position
FROM olap_inventory
GROUP BY warehouse, item_id
ORDER BY warehouse, item_id;

-- ============================================================================
-- Windows over the rows of an ungrouped subquery: a running sum, a
-- partition count and maximum, and a dense rank without partitions.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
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
    FROM olap_inventory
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
    FROM olap_inventory
    WHERE warehouse = 'east'
) AS w
ORDER BY item_id, stock_date;
SET lagodb.query_offload_mode = 'off';
SELECT *
FROM (
    SELECT item_id, stock_date, quantity,
           sum(quantity) OVER (PARTITION BY item_id ORDER BY stock_date
                               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
               AS running,
           count(*) OVER (PARTITION BY item_id) AS n,
           max(quantity) OVER (PARTITION BY item_id) AS top,
           dense_rank() OVER (ORDER BY item_id) AS item_rank
    FROM olap_inventory
    WHERE warehouse = 'east'
) AS w
ORDER BY item_id, stock_date;

-- ============================================================================
-- A window over a subquery read with a qual on a window output that is no
-- run condition: it stays on the subquery relation.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT warehouse, item_id, share
FROM (
    SELECT warehouse, item_id,
           sum(quantity) AS total,
           sum(sum(quantity)) OVER (PARTITION BY warehouse) AS share
    FROM olap_inventory
    GROUP BY warehouse, item_id
) AS s
WHERE total * 2 > share
ORDER BY warehouse, item_id;
SELECT warehouse, item_id, share
FROM (
    SELECT warehouse, item_id,
           sum(quantity) AS total,
           sum(sum(quantity)) OVER (PARTITION BY warehouse) AS share
    FROM olap_inventory
    GROUP BY warehouse, item_id
) AS s
WHERE total * 2 > share
ORDER BY warehouse, item_id;
SET lagodb.query_offload_mode = 'off';
SELECT warehouse, item_id, share
FROM (
    SELECT warehouse, item_id,
           sum(quantity) AS total,
           sum(sum(quantity)) OVER (PARTITION BY warehouse) AS share
    FROM olap_inventory
    GROUP BY warehouse, item_id
) AS s
WHERE total * 2 > share
ORDER BY warehouse, item_id;

-- ============================================================================
-- A window over ROLLUP partitioned by the grouping level and by a key each
-- grouping set nulls: each level ranks its own rows, the NULL sum of item 3
-- first.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT warehouse, item_id, sum(quantity) AS quantity,
       GROUPING(warehouse) + GROUPING(item_id) AS level,
       rank() OVER (PARTITION BY GROUPING(warehouse) + GROUPING(item_id),
                    CASE WHEN GROUPING(item_id) = 0 THEN warehouse END
                    ORDER BY sum(quantity) DESC) AS rk
FROM olap_inventory
GROUP BY ROLLUP (warehouse, item_id)
ORDER BY level DESC, warehouse, rk, item_id;
SELECT warehouse, item_id, sum(quantity) AS quantity,
       GROUPING(warehouse) + GROUPING(item_id) AS level,
       rank() OVER (PARTITION BY GROUPING(warehouse) + GROUPING(item_id),
                    CASE WHEN GROUPING(item_id) = 0 THEN warehouse END
                    ORDER BY sum(quantity) DESC) AS rk
FROM olap_inventory
GROUP BY ROLLUP (warehouse, item_id)
ORDER BY level DESC, warehouse, rk, item_id;
SET lagodb.query_offload_mode = 'off';
SELECT warehouse, item_id, sum(quantity) AS quantity,
       GROUPING(warehouse) + GROUPING(item_id) AS level,
       rank() OVER (PARTITION BY GROUPING(warehouse) + GROUPING(item_id),
                    CASE WHEN GROUPING(item_id) = 0 THEN warehouse END
                    ORDER BY sum(quantity) DESC) AS rk
FROM olap_inventory
GROUP BY ROLLUP (warehouse, item_id)
ORDER BY level DESC, warehouse, rk, item_id;

-- ============================================================================
-- A grouped CTE read twice, each reference with its own restriction: the
-- engine computes it once, and PostgreSQL's plan of it is dropped.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
WITH monthly AS (
    SELECT warehouse, item_id,
           CASE WHEN stock_date < DATE '2000-03-01' THEN 2 ELSE 3 END AS month,
           sum(quantity) AS total
    FROM olap_inventory
    GROUP BY 1, 2, 3
)
SELECT feb.warehouse, feb.item_id, feb.total AS feb_total,
       mar.total AS mar_total
FROM monthly AS feb
JOIN monthly AS mar
  ON mar.warehouse = feb.warehouse AND mar.item_id = feb.item_id
WHERE feb.month = 2 AND mar.month = 3
ORDER BY 1, 2;
WITH monthly AS (
    SELECT warehouse, item_id,
           CASE WHEN stock_date < DATE '2000-03-01' THEN 2 ELSE 3 END AS month,
           sum(quantity) AS total
    FROM olap_inventory
    GROUP BY 1, 2, 3
)
SELECT feb.warehouse, feb.item_id, feb.total AS feb_total,
       mar.total AS mar_total
FROM monthly AS feb
JOIN monthly AS mar
  ON mar.warehouse = feb.warehouse AND mar.item_id = feb.item_id
WHERE feb.month = 2 AND mar.month = 3
ORDER BY 1, 2;
SET lagodb.query_offload_mode = 'off';
WITH monthly AS (
    SELECT warehouse, item_id,
           CASE WHEN stock_date < DATE '2000-03-01' THEN 2 ELSE 3 END AS month,
           sum(quantity) AS total
    FROM olap_inventory
    GROUP BY 1, 2, 3
)
SELECT feb.warehouse, feb.item_id, feb.total AS feb_total,
       mar.total AS mar_total
FROM monthly AS feb
JOIN monthly AS mar
  ON mar.warehouse = feb.warehouse AND mar.item_id = feb.item_id
WHERE feb.month = 2 AND mar.month = 3
ORDER BY 1, 2;

-- ============================================================================
-- A materialized CTE read by the query and by an inlined CTE joined to it.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
WITH stocked AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity
    FROM olap_inventory
    GROUP BY item_id
), priced AS (
    SELECT s.item_id, s.quantity * i.price AS stock_value
    FROM stocked AS s
    JOIN olap_item AS i ON i.item_id = s.item_id
)
SELECT p.item_id, p.stock_value, s.quantity
FROM priced AS p
JOIN stocked AS s ON s.item_id = p.item_id
ORDER BY 1;
WITH stocked AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity
    FROM olap_inventory
    GROUP BY item_id
), priced AS (
    SELECT s.item_id, s.quantity * i.price AS stock_value
    FROM stocked AS s
    JOIN olap_item AS i ON i.item_id = s.item_id
)
SELECT p.item_id, p.stock_value, s.quantity
FROM priced AS p
JOIN stocked AS s ON s.item_id = p.item_id
ORDER BY 1;
SET lagodb.query_offload_mode = 'off';
WITH stocked AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity
    FROM olap_inventory
    GROUP BY item_id
), priced AS (
    SELECT s.item_id, s.quantity * i.price AS stock_value
    FROM stocked AS s
    JOIN olap_item AS i ON i.item_id = s.item_id
)
SELECT p.item_id, p.stock_value, s.quantity
FROM priced AS p
JOIN stocked AS s ON s.item_id = p.item_id
ORDER BY 1;

-- ============================================================================
-- A NOT MATERIALIZED CTE inlined at two references, each copy reading a
-- materialized CTE its text reads once: PostgreSQL's reference count no
-- longer covers the copies, so PostgreSQL's plan of the materialized CTE
-- stays.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
WITH stocked AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity
    FROM olap_inventory
    GROUP BY item_id
), doubled AS NOT MATERIALIZED (
    SELECT item_id, quantity * 2 AS twice
    FROM stocked
)
SELECT a.item_id, a.twice, b.twice AS next_twice
FROM doubled AS a
JOIN doubled AS b ON b.item_id = a.item_id + 1
ORDER BY 1;
WITH stocked AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity
    FROM olap_inventory
    GROUP BY item_id
), doubled AS NOT MATERIALIZED (
    SELECT item_id, quantity * 2 AS twice
    FROM stocked
)
SELECT a.item_id, a.twice, b.twice AS next_twice
FROM doubled AS a
JOIN doubled AS b ON b.item_id = a.item_id + 1
ORDER BY 1;
SET lagodb.query_offload_mode = 'off';
WITH stocked AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity
    FROM olap_inventory
    GROUP BY item_id
), doubled AS NOT MATERIALIZED (
    SELECT item_id, quantity * 2 AS twice
    FROM stocked
)
SELECT a.item_id, a.twice, b.twice AS next_twice
FROM doubled AS a
JOIN doubled AS b ON b.item_id = a.item_id + 1
ORDER BY 1;

-- ============================================================================
-- A CTE whose query is a UNION ALL of grouped leaves, read twice: only
-- customer 1 has both a store and a web total.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
WITH channel_total AS (
    SELECT customer_id, 'store' AS kind, sum(amount) AS total
    FROM olap_sale
    WHERE channel = 'store'
    GROUP BY customer_id
    UNION ALL
    SELECT customer_id, 'web', sum(amount)
    FROM olap_sale
    WHERE channel = 'web'
    GROUP BY customer_id
)
SELECT s.customer_id, s.total AS store_total, w.total AS web_total
FROM channel_total AS s
JOIN channel_total AS w ON w.customer_id = s.customer_id
WHERE s.kind = 'store' AND w.kind = 'web'
ORDER BY 1;
WITH channel_total AS (
    SELECT customer_id, 'store' AS kind, sum(amount) AS total
    FROM olap_sale
    WHERE channel = 'store'
    GROUP BY customer_id
    UNION ALL
    SELECT customer_id, 'web', sum(amount)
    FROM olap_sale
    WHERE channel = 'web'
    GROUP BY customer_id
)
SELECT s.customer_id, s.total AS store_total, w.total AS web_total
FROM channel_total AS s
JOIN channel_total AS w ON w.customer_id = s.customer_id
WHERE s.kind = 'store' AND w.kind = 'web'
ORDER BY 1;
SET lagodb.query_offload_mode = 'off';
WITH channel_total AS (
    SELECT customer_id, 'store' AS kind, sum(amount) AS total
    FROM olap_sale
    WHERE channel = 'store'
    GROUP BY customer_id
    UNION ALL
    SELECT customer_id, 'web', sum(amount)
    FROM olap_sale
    WHERE channel = 'web'
    GROUP BY customer_id
)
SELECT s.customer_id, s.total AS store_total, w.total AS web_total
FROM channel_total AS s
JOIN channel_total AS w ON w.customer_id = s.customer_id
WHERE s.kind = 'store' AND w.kind = 'web'
ORDER BY 1;

-- ============================================================================
-- A CTE read by the query and by a correlated scalar subquery the restriction
-- of a CTE reference compares with: the restriction stays with PostgreSQL, so
-- PostgreSQL's plan of the CTE stays and only the CTE's body offloads.
-- Customer 2 alone exceeds 1.2 times its channel's average.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
WITH customer_total AS (
    SELECT customer_id, channel, sum(amount) AS total
    FROM olap_sale
    GROUP BY customer_id, channel
)
SELECT t.customer_id, c.region, t.total
FROM customer_total AS t
JOIN olap_customer AS c ON c.customer_id = t.customer_id
WHERE t.total > (SELECT avg(t2.total) * 1.2
                 FROM customer_total AS t2
                 WHERE t2.channel = t.channel)
ORDER BY 1;
WITH customer_total AS (
    SELECT customer_id, channel, sum(amount) AS total
    FROM olap_sale
    GROUP BY customer_id, channel
)
SELECT t.customer_id, c.region, t.total
FROM customer_total AS t
JOIN olap_customer AS c ON c.customer_id = t.customer_id
WHERE t.total > (SELECT avg(t2.total) * 1.2
                 FROM customer_total AS t2
                 WHERE t2.channel = t.channel)
ORDER BY 1;
SET lagodb.query_offload_mode = 'off';
WITH customer_total AS (
    SELECT customer_id, channel, sum(amount) AS total
    FROM olap_sale
    GROUP BY customer_id, channel
)
SELECT t.customer_id, c.region, t.total
FROM customer_total AS t
JOIN olap_customer AS c ON c.customer_id = t.customer_id
WHERE t.total > (SELECT avg(t2.total) * 1.2
                 FROM customer_total AS t2
                 WHERE t2.channel = t.channel)
ORDER BY 1;

-- ============================================================================
-- A CTE read by the query and by a correlated scalar subquery on a table:
-- PostgreSQL may also evaluate the SubPlan the engine joins, so its
-- reference is not the engine's, and the query does not offload rather than
-- compute the CTE twice. Customer 1 alone sells over 10 times its id.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
WITH customer_total AS (
    SELECT customer_id, channel, sum(amount) AS total
    FROM olap_sale
    GROUP BY customer_id, channel
)
SELECT t.customer_id, c.region, t.total
FROM customer_total AS t
JOIN olap_customer AS c ON c.customer_id = t.customer_id
WHERE c.customer_id < (SELECT sum(t2.total) / 10
                       FROM customer_total AS t2
                       WHERE t2.customer_id = c.customer_id)
ORDER BY 1, 3;
WITH customer_total AS (
    SELECT customer_id, channel, sum(amount) AS total
    FROM olap_sale
    GROUP BY customer_id, channel
)
SELECT t.customer_id, c.region, t.total
FROM customer_total AS t
JOIN olap_customer AS c ON c.customer_id = t.customer_id
WHERE c.customer_id < (SELECT sum(t2.total) / 10
                       FROM customer_total AS t2
                       WHERE t2.customer_id = c.customer_id)
ORDER BY 1, 3;
SET lagodb.query_offload_mode = 'off';
WITH customer_total AS (
    SELECT customer_id, channel, sum(amount) AS total
    FROM olap_sale
    GROUP BY customer_id, channel
)
SELECT t.customer_id, c.region, t.total
FROM customer_total AS t
JOIN olap_customer AS c ON c.customer_id = t.customer_id
WHERE c.customer_id < (SELECT sum(t2.total) / 10
                       FROM customer_total AS t2
                       WHERE t2.customer_id = c.customer_id)
ORDER BY 1, 3;

-- ============================================================================
-- A materialized CTE read only by a correlated subquery PostgreSQL runs for
-- each outer row: its plan stays an InitPlan of the query defining it,
-- computed once, rather than move into the subquery's CustomScan. Items 1
-- and 2 each stock over 20.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
WITH stocked AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity
    FROM olap_inventory
    GROUP BY item_id
)
SELECT i.item_id, i.price
FROM olap_item AS i
WHERE i.item_id > (SELECT count(*)
                   FROM stocked AS s
                   WHERE s.item_id = i.item_id AND s.quantity > 20)
ORDER BY 1;
WITH stocked AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity
    FROM olap_inventory
    GROUP BY item_id
)
SELECT i.item_id, i.price
FROM olap_item AS i
WHERE i.item_id > (SELECT count(*)
                   FROM stocked AS s
                   WHERE s.item_id = i.item_id AND s.quantity > 20)
ORDER BY 1;
SET lagodb.query_offload_mode = 'off';
WITH stocked AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity
    FROM olap_inventory
    GROUP BY item_id
)
SELECT i.item_id, i.price
FROM olap_item AS i
WHERE i.item_id > (SELECT count(*)
                   FROM stocked AS s
                   WHERE s.item_id = i.item_id AND s.quantity > 20)
ORDER BY 1;

-- ============================================================================
-- A correlated scalar subquery over a UNION ALL: PostgreSQL pushes the
-- correlation into each member, whose columns the appendrel does not
-- emit, so the subquery is not grouped by them and stays PostgreSQL's.
-- Customers 1 and 2 have web and store sales above 12.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT c.customer_id
FROM olap_customer AS c
WHERE (SELECT sum(u.amount)
       FROM (SELECT customer_id, amount FROM olap_sale WHERE channel = 'web'
             UNION ALL
             SELECT customer_id, amount FROM olap_sale WHERE channel = 'store')
            AS u
       WHERE u.customer_id = c.customer_id) > 12
ORDER BY 1;
SELECT c.customer_id
FROM olap_customer AS c
WHERE (SELECT sum(u.amount)
       FROM (SELECT customer_id, amount FROM olap_sale WHERE channel = 'web'
             UNION ALL
             SELECT customer_id, amount FROM olap_sale WHERE channel = 'store')
            AS u
       WHERE u.customer_id = c.customer_id) > 12
ORDER BY 1;
SET lagodb.query_offload_mode = 'off';
SELECT c.customer_id
FROM olap_customer AS c
WHERE (SELECT sum(u.amount)
       FROM (SELECT customer_id, amount FROM olap_sale WHERE channel = 'web'
             UNION ALL
             SELECT customer_id, amount FROM olap_sale WHERE channel = 'store')
            AS u
       WHERE u.customer_id = c.customer_id) > 12
ORDER BY 1;

-- ============================================================================
-- Correlated EXISTS and NOT EXISTS under OR, each a mark join: customer 4
-- has no sale, customer 1 a web sale.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT c.customer_id, c.region
FROM olap_customer AS c
WHERE EXISTS (SELECT 1 FROM olap_sale AS s
              WHERE s.customer_id = c.customer_id AND s.channel = 'web')
   OR NOT EXISTS (SELECT 1 FROM olap_sale AS s
                  WHERE s.customer_id = c.customer_id)
ORDER BY 1;
SELECT c.customer_id, c.region
FROM olap_customer AS c
WHERE EXISTS (SELECT 1 FROM olap_sale AS s
              WHERE s.customer_id = c.customer_id AND s.channel = 'web')
   OR NOT EXISTS (SELECT 1 FROM olap_sale AS s
                  WHERE s.customer_id = c.customer_id)
ORDER BY 1;
SET lagodb.query_offload_mode = 'off';
SELECT c.customer_id, c.region
FROM olap_customer AS c
WHERE EXISTS (SELECT 1 FROM olap_sale AS s
              WHERE s.customer_id = c.customer_id AND s.channel = 'web')
   OR NOT EXISTS (SELECT 1 FROM olap_sale AS s
                  WHERE s.customer_id = c.customer_id)
ORDER BY 1;

-- ============================================================================
-- Correlated EXISTS under OR over a join: each subquery's join keeps its
-- standard paths for the outer mark joins rather than its own rescanned
-- offload. Customer 1 has a priced web sale, customer 3 a priced catalog
-- sale; customer 5's web sale has no amount.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT c.customer_id, c.region
FROM olap_customer AS c
WHERE EXISTS (SELECT 1 FROM olap_sale AS s
              JOIN olap_item AS i ON i.price = s.amount
              WHERE s.customer_id = c.customer_id AND s.channel = 'web')
   OR EXISTS (SELECT 1 FROM olap_sale AS s
              JOIN olap_item AS i ON i.price = s.amount
              WHERE s.customer_id = c.customer_id AND s.channel = 'catalog')
ORDER BY 1;
SELECT c.customer_id, c.region
FROM olap_customer AS c
WHERE EXISTS (SELECT 1 FROM olap_sale AS s
              JOIN olap_item AS i ON i.price = s.amount
              WHERE s.customer_id = c.customer_id AND s.channel = 'web')
   OR EXISTS (SELECT 1 FROM olap_sale AS s
              JOIN olap_item AS i ON i.price = s.amount
              WHERE s.customer_id = c.customer_id AND s.channel = 'catalog')
ORDER BY 1;
SET lagodb.query_offload_mode = 'off';
SELECT c.customer_id, c.region
FROM olap_customer AS c
WHERE EXISTS (SELECT 1 FROM olap_sale AS s
              JOIN olap_item AS i ON i.price = s.amount
              WHERE s.customer_id = c.customer_id AND s.channel = 'web')
   OR EXISTS (SELECT 1 FROM olap_sale AS s
              JOIN olap_item AS i ON i.price = s.amount
              WHERE s.customer_id = c.customer_id AND s.channel = 'catalog')
ORDER BY 1;

-- ============================================================================
-- IN under OR at a join: both sides are NOT NULL columns, so the mark is
-- the IN test itself.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT c.region, count(*) AS sales, sum(s.amount) AS amount
FROM olap_sale AS s
JOIN olap_customer AS c ON c.customer_id = s.customer_id
WHERE c.region = 'south'
   OR s.customer_id IN (SELECT customer_id FROM olap_customer
                        WHERE region = 'east')
GROUP BY c.region
ORDER BY 1;
SELECT c.region, count(*) AS sales, sum(s.amount) AS amount
FROM olap_sale AS s
JOIN olap_customer AS c ON c.customer_id = s.customer_id
WHERE c.region = 'south'
   OR s.customer_id IN (SELECT customer_id FROM olap_customer
                        WHERE region = 'east')
GROUP BY c.region
ORDER BY 1;
SET lagodb.query_offload_mode = 'off';
SELECT c.region, count(*) AS sales, sum(s.amount) AS amount
FROM olap_sale AS s
JOIN olap_customer AS c ON c.customer_id = s.customer_id
WHERE c.region = 'south'
   OR s.customer_id IN (SELECT customer_id FROM olap_customer
                        WHERE region = 'east')
GROUP BY c.region
ORDER BY 1;

-- ============================================================================
-- A positive correlated count under DISTINCT is EXISTS. PostgreSQL takes
-- the correlation shared by both OR branches out of the OR.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT DISTINCT c.region
FROM olap_customer AS c
WHERE c.customer_id < 5
  AND (SELECT count(*) FROM olap_sale AS s
       WHERE (s.customer_id = c.customer_id AND s.channel = 'web')
          OR (s.customer_id = c.customer_id AND s.amount > 15)) > 0
ORDER BY 1;
SELECT DISTINCT c.region
FROM olap_customer AS c
WHERE c.customer_id < 5
  AND (SELECT count(*) FROM olap_sale AS s
       WHERE (s.customer_id = c.customer_id AND s.channel = 'web')
          OR (s.customer_id = c.customer_id AND s.amount > 15)) > 0
ORDER BY 1;
SET lagodb.query_offload_mode = 'off';
SELECT DISTINCT c.region
FROM olap_customer AS c
WHERE c.customer_id < 5
  AND (SELECT count(*) FROM olap_sale AS s
       WHERE (s.customer_id = c.customer_id AND s.channel = 'web')
          OR (s.customer_id = c.customer_id AND s.amount > 15)) > 0
ORDER BY 1;

-- ============================================================================
-- text || text as grouping keys: a NULL operand gives NULL, as the CASE
-- without ELSE does for the rows of quantity 9 or less.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT i.warehouse || '/' || i.item_id::text AS place,
       i.warehouse || CASE WHEN i.quantity > 9 THEN ':high' END AS level,
       count(*) AS n
FROM olap_inventory AS i
WHERE i.stock_date < DATE '2000-03-01'
GROUP BY 1, 2
ORDER BY 1, 2;
SELECT i.warehouse || '/' || i.item_id::text AS place,
       i.warehouse || CASE WHEN i.quantity > 9 THEN ':high' END AS level,
       count(*) AS n
FROM olap_inventory AS i
WHERE i.stock_date < DATE '2000-03-01'
GROUP BY 1, 2
ORDER BY 1, 2;
SET lagodb.query_offload_mode = 'off';
SELECT i.warehouse || '/' || i.item_id::text AS place,
       i.warehouse || CASE WHEN i.quantity > 9 THEN ':high' END AS level,
       count(*) AS n
FROM olap_inventory AS i
WHERE i.stock_date < DATE '2000-03-01'
GROUP BY 1, 2
ORDER BY 1, 2;

-- ============================================================================
-- A UNION in FROM over columns of different types: each column takes the
-- common type, integer and bigint as bigint, integer and numeric(7,2) as
-- numeric, and the leaf of the narrower type converts at its exit.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT u.id, count(*) AS sources, sum(u.measure) AS measure
FROM (SELECT i.item_id::bigint AS id, i.price AS measure
      FROM olap_item AS i
      UNION
      SELECT v.item_id, v.quantity
      FROM olap_inventory AS v) AS u
GROUP BY u.id
ORDER BY u.id;
SELECT u.id, count(*) AS sources, sum(u.measure) AS measure
FROM (SELECT i.item_id::bigint AS id, i.price AS measure
      FROM olap_item AS i
      UNION
      SELECT v.item_id, v.quantity
      FROM olap_inventory AS v) AS u
GROUP BY u.id
ORDER BY u.id;
SET lagodb.query_offload_mode = 'off';
SELECT u.id, count(*) AS sources, sum(u.measure) AS measure
FROM (SELECT i.item_id::bigint AS id, i.price AS measure
      FROM olap_item AS i
      UNION
      SELECT v.item_id, v.quantity
      FROM olap_inventory AS v) AS u
GROUP BY u.id
ORDER BY u.id;

-- ============================================================================
-- HAVING above ROLLUP reads the keys each grouping set nulls: the grand
-- total passes by its NULL warehouse, the item groups by their sum.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT warehouse, item_id, sum(quantity) AS quantity
FROM olap_inventory
GROUP BY ROLLUP (warehouse, item_id)
HAVING warehouse IS NULL OR sum(quantity) > 15
ORDER BY warehouse, item_id;
SELECT warehouse, item_id, sum(quantity) AS quantity
FROM olap_inventory
GROUP BY ROLLUP (warehouse, item_id)
HAVING warehouse IS NULL OR sum(quantity) > 15
ORDER BY warehouse, item_id;
SET lagodb.query_offload_mode = 'off';
SELECT warehouse, item_id, sum(quantity) AS quantity
FROM olap_inventory
GROUP BY ROLLUP (warehouse, item_id)
HAVING warehouse IS NULL OR sum(quantity) > 15
ORDER BY warehouse, item_id;

-- ============================================================================
-- DISTINCT over grouped rows: the warehouses by their distinct per-item
-- counts.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT DISTINCT warehouse, count(*) AS stocked
FROM olap_inventory
GROUP BY warehouse, item_id
ORDER BY warehouse, stocked;
SELECT DISTINCT warehouse, count(*) AS stocked
FROM olap_inventory
GROUP BY warehouse, item_id
ORDER BY warehouse, stocked;
SET lagodb.query_offload_mode = 'off';
SELECT DISTINCT warehouse, count(*) AS stocked
FROM olap_inventory
GROUP BY warehouse, item_id
ORDER BY warehouse, stocked;

-- ============================================================================
-- DISTINCT over a window: one row per warehouse total.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT DISTINCT warehouse, sum(quantity) OVER (PARTITION BY warehouse) AS total
FROM olap_inventory
ORDER BY warehouse;
SELECT DISTINCT warehouse, sum(quantity) OVER (PARTITION BY warehouse) AS total
FROM olap_inventory
ORDER BY warehouse;
SET lagodb.query_offload_mode = 'off';
SELECT DISTINCT warehouse, sum(quantity) OVER (PARTITION BY warehouse) AS total
FROM olap_inventory
ORDER BY warehouse;

-- ============================================================================
-- Nested DISTINCT in FROM: the distinct warehouses of the distinct
-- warehouse-item pairs.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT d.warehouse, count(*) AS pairs
FROM (SELECT DISTINCT p.warehouse, p.item_id
      FROM (SELECT DISTINCT warehouse, item_id, stock_date
            FROM olap_inventory) AS p) AS d
GROUP BY d.warehouse
ORDER BY d.warehouse;
SELECT d.warehouse, count(*) AS pairs
FROM (SELECT DISTINCT p.warehouse, p.item_id
      FROM (SELECT DISTINCT warehouse, item_id, stock_date
            FROM olap_inventory) AS p) AS d
GROUP BY d.warehouse
ORDER BY d.warehouse;
SET lagodb.query_offload_mode = 'off';
SELECT d.warehouse, count(*) AS pairs
FROM (SELECT DISTINCT p.warehouse, p.item_id
      FROM (SELECT DISTINCT warehouse, item_id, stock_date
            FROM olap_inventory) AS p) AS d
GROUP BY d.warehouse
ORDER BY d.warehouse;

-- ============================================================================
-- An uncorrelated scalar subquery of the top level read only by HAVING
-- stays PostgreSQL's InitPlan; the engine reads its value at start.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT channel, sum(amount) AS amount
FROM olap_sale
GROUP BY channel
HAVING sum(amount) > (SELECT avg(amount) FROM olap_sale)
ORDER BY channel;
SELECT channel, sum(amount) AS amount
FROM olap_sale
GROUP BY channel
HAVING sum(amount) > (SELECT avg(amount) FROM olap_sale)
ORDER BY channel;
SET lagodb.query_offload_mode = 'off';
SELECT channel, sum(amount) AS amount
FROM olap_sale
GROUP BY channel
HAVING sum(amount) > (SELECT avg(amount) FROM olap_sale)
ORDER BY channel;

-- ============================================================================
-- A materialized CTE of one aggregate row read by the HAVING subqueries of
-- both leaves of a UNION ALL in FROM: the engine computes the CTE once for
-- every reader.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
WITH total AS MATERIALIZED (
    SELECT sum(amount) AS amount FROM olap_sale
)
SELECT u.kind, count(*) AS names
FROM (SELECT 'channel' AS kind, s.channel AS name
      FROM olap_sale AS s
      GROUP BY s.channel
      HAVING sum(s.amount) > (SELECT 0.2 * t.amount FROM total AS t)
      UNION ALL
      SELECT 'region', c.region
      FROM olap_customer AS c
      JOIN olap_sale AS s ON s.customer_id = c.customer_id
      GROUP BY c.region
      HAVING sum(s.amount) > (SELECT 0.2 * t.amount FROM total AS t)) AS u
GROUP BY u.kind
ORDER BY u.kind;
WITH total AS MATERIALIZED (
    SELECT sum(amount) AS amount FROM olap_sale
)
SELECT u.kind, count(*) AS names
FROM (SELECT 'channel' AS kind, s.channel AS name
      FROM olap_sale AS s
      GROUP BY s.channel
      HAVING sum(s.amount) > (SELECT 0.2 * t.amount FROM total AS t)
      UNION ALL
      SELECT 'region', c.region
      FROM olap_customer AS c
      JOIN olap_sale AS s ON s.customer_id = c.customer_id
      GROUP BY c.region
      HAVING sum(s.amount) > (SELECT 0.2 * t.amount FROM total AS t)) AS u
GROUP BY u.kind
ORDER BY u.kind;
SET lagodb.query_offload_mode = 'off';
WITH total AS MATERIALIZED (
    SELECT sum(amount) AS amount FROM olap_sale
)
SELECT u.kind, count(*) AS names
FROM (SELECT 'channel' AS kind, s.channel AS name
      FROM olap_sale AS s
      GROUP BY s.channel
      HAVING sum(s.amount) > (SELECT 0.2 * t.amount FROM total AS t)
      UNION ALL
      SELECT 'region', c.region
      FROM olap_customer AS c
      JOIN olap_sale AS s ON s.customer_id = c.customer_id
      GROUP BY c.region
      HAVING sum(s.amount) > (SELECT 0.2 * t.amount FROM total AS t)) AS u
GROUP BY u.kind
ORDER BY u.kind;

-- ============================================================================
-- The same CTE read by a top-level HAVING.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
WITH total AS MATERIALIZED (
    SELECT sum(amount) AS amount FROM olap_sale
)
SELECT c.region, sum(s.amount) AS amount
FROM olap_customer AS c
JOIN olap_sale AS s ON s.customer_id = c.customer_id
GROUP BY c.region
HAVING sum(s.amount) > (SELECT 0.3 * t.amount FROM total AS t)
ORDER BY c.region;
WITH total AS MATERIALIZED (
    SELECT sum(amount) AS amount FROM olap_sale
)
SELECT c.region, sum(s.amount) AS amount
FROM olap_customer AS c
JOIN olap_sale AS s ON s.customer_id = c.customer_id
GROUP BY c.region
HAVING sum(s.amount) > (SELECT 0.3 * t.amount FROM total AS t)
ORDER BY c.region;
SET lagodb.query_offload_mode = 'off';
WITH total AS MATERIALIZED (
    SELECT sum(amount) AS amount FROM olap_sale
)
SELECT c.region, sum(s.amount) AS amount
FROM olap_customer AS c
JOIN olap_sale AS s ON s.customer_id = c.customer_id
GROUP BY c.region
HAVING sum(s.amount) > (SELECT 0.3 * t.amount FROM total AS t)
ORDER BY c.region;

-- ============================================================================
-- A scalar subquery in the HAVING of a CTE's query that reads no outer CTE:
-- the CTE's plan is dropped and the subquery stays PostgreSQL's InitPlan,
-- moved to the top of the plan for the engine to read. Customers 2 and 3 sold
-- more than half the largest sale.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
WITH best AS MATERIALIZED (
    SELECT customer_id
    FROM olap_sale
    GROUP BY customer_id
    HAVING sum(amount) > (SELECT 0.5 * max(amount) FROM olap_sale)
)
SELECT c.customer_id, c.region
FROM olap_customer AS c
JOIN best AS b ON b.customer_id = c.customer_id
ORDER BY 1;
WITH best AS MATERIALIZED (
    SELECT customer_id
    FROM olap_sale
    GROUP BY customer_id
    HAVING sum(amount) > (SELECT 0.5 * max(amount) FROM olap_sale)
)
SELECT c.customer_id, c.region
FROM olap_customer AS c
JOIN best AS b ON b.customer_id = c.customer_id
ORDER BY 1;
SET lagodb.query_offload_mode = 'off';
WITH best AS MATERIALIZED (
    SELECT customer_id
    FROM olap_sale
    GROUP BY customer_id
    HAVING sum(amount) > (SELECT 0.5 * max(amount) FROM olap_sale)
)
SELECT c.customer_id, c.region
FROM olap_customer AS c
JOIN best AS b ON b.customer_id = c.customer_id
ORDER BY 1;

-- ============================================================================
-- Scalar subqueries in the WHERE of a grouped subquery in FROM are
-- InitPlans of the subquery's level, whose plan the CustomScan omits:
-- they move to the top of the plan, and the engine reads their values.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT r.customer_id, r.total, c.region
FROM (SELECT s.customer_id, sum(s.amount) AS total
      FROM olap_sale AS s
      WHERE s.customer_id BETWEEN (SELECT min(item_id) FROM olap_item)
                              AND (SELECT max(item_id) - 1 FROM olap_item)
      GROUP BY s.customer_id) AS r
JOIN olap_customer AS c ON c.customer_id = r.customer_id
ORDER BY r.customer_id;
SELECT r.customer_id, r.total, c.region
FROM (SELECT s.customer_id, sum(s.amount) AS total
      FROM olap_sale AS s
      WHERE s.customer_id BETWEEN (SELECT min(item_id) FROM olap_item)
                              AND (SELECT max(item_id) - 1 FROM olap_item)
      GROUP BY s.customer_id) AS r
JOIN olap_customer AS c ON c.customer_id = r.customer_id
ORDER BY r.customer_id;
SET lagodb.query_offload_mode = 'off';
SELECT r.customer_id, r.total, c.region
FROM (SELECT s.customer_id, sum(s.amount) AS total
      FROM olap_sale AS s
      WHERE s.customer_id BETWEEN (SELECT min(item_id) FROM olap_item)
                              AND (SELECT max(item_id) - 1 FROM olap_item)
      GROUP BY s.customer_id) AS r
JOIN olap_customer AS c ON c.customer_id = r.customer_id
ORDER BY r.customer_id;

-- ============================================================================
-- A CTE read twice whose IN subquery, pulled up into a semi join, compares
-- with a scalar subquery: the InitPlan of the CTE's level moves to the top
-- of the plan with the CTE's plan dropped.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
WITH east_dates AS (
    SELECT v.item_id, sum(v.quantity) AS total
    FROM olap_inventory AS v
    WHERE v.stock_date IN (
        SELECT w.stock_date
        FROM olap_inventory AS w
        WHERE w.warehouse = (SELECT min(warehouse) FROM olap_inventory))
    GROUP BY v.item_id
)
SELECT a.item_id, a.total, b.item_id AS next_item, b.total AS next_total
FROM east_dates AS a
JOIN east_dates AS b ON b.item_id = a.item_id + 1
ORDER BY a.item_id;
WITH east_dates AS (
    SELECT v.item_id, sum(v.quantity) AS total
    FROM olap_inventory AS v
    WHERE v.stock_date IN (
        SELECT w.stock_date
        FROM olap_inventory AS w
        WHERE w.warehouse = (SELECT min(warehouse) FROM olap_inventory))
    GROUP BY v.item_id
)
SELECT a.item_id, a.total, b.item_id AS next_item, b.total AS next_total
FROM east_dates AS a
JOIN east_dates AS b ON b.item_id = a.item_id + 1
ORDER BY a.item_id;
SET lagodb.query_offload_mode = 'off';
WITH east_dates AS (
    SELECT v.item_id, sum(v.quantity) AS total
    FROM olap_inventory AS v
    WHERE v.stock_date IN (
        SELECT w.stock_date
        FROM olap_inventory AS w
        WHERE w.warehouse = (SELECT min(warehouse) FROM olap_inventory))
    GROUP BY v.item_id
)
SELECT a.item_id, a.total, b.item_id AS next_item, b.total AS next_total
FROM east_dates AS a
JOIN east_dates AS b ON b.item_id = a.item_id + 1
ORDER BY a.item_id;

-- ============================================================================
-- A grouped scalar subquery in the HAVING of a subquery in FROM, which
-- the engine cannot prove one row: PostgreSQL computes it as an InitPlan
-- moved to the top of the plan, and the engine reads its value.
-- ============================================================================

SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT g.channel, g.amount
FROM (SELECT channel, avg(amount) AS amount
      FROM olap_sale
      GROUP BY channel
      HAVING avg(amount) >= (SELECT avg(amount)
                             FROM olap_sale
                             WHERE channel = 'store'
                             GROUP BY channel)) AS g
JOIN olap_customer AS c ON c.region = 'east'
ORDER BY g.channel;
SELECT g.channel, g.amount
FROM (SELECT channel, avg(amount) AS amount
      FROM olap_sale
      GROUP BY channel
      HAVING avg(amount) >= (SELECT avg(amount)
                             FROM olap_sale
                             WHERE channel = 'store'
                             GROUP BY channel)) AS g
JOIN olap_customer AS c ON c.region = 'east'
ORDER BY g.channel;
SET lagodb.query_offload_mode = 'off';
SELECT g.channel, g.amount
FROM (SELECT channel, avg(amount) AS amount
      FROM olap_sale
      GROUP BY channel
      HAVING avg(amount) >= (SELECT avg(amount)
                             FROM olap_sale
                             WHERE channel = 'store'
                             GROUP BY channel)) AS g
JOIN olap_customer AS c ON c.region = 'east'
ORDER BY g.channel;

-- ============================================================================
-- A CTE read twice in a parallel run: its pre-stage writes each task's rows
-- to the run's shared files before the main plan's tasks read them. The
-- thirty-three separately written files form at least two source work
-- groups, as in query_offload_parallel.sql.
-- ============================================================================

CREATE TABLE olap_event (
    event_id integer,
    item_id integer,
    quantity integer
) USING iceberg;

\set ECHO none
SELECT format('INSERT INTO olap_event VALUES (%s, %s, %s)',
              event_id, event_id % 4 + 1, event_id * 3)
FROM generate_series(1, 33) AS event_id
\gexec
\set ECHO all

\i include/explain_text.sql

SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_parallel_min_scan_rows = 0;
SET max_parallel_workers_per_gather = 2;
SET lagodb.query_offload_mode = 'force';
SELECT pg_temp.explain_text($$
WITH per_item AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity, count(*) AS events
    FROM olap_event
    GROUP BY item_id
)
SELECT a.item_id, a.quantity, b.events
FROM per_item AS a
JOIN per_item AS b ON b.item_id = a.item_id
WHERE a.quantity > 100
ORDER BY a.item_id
$$, analyze_plan => true, mask_local_memory => true);
WITH per_item AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity, count(*) AS events
    FROM olap_event
    GROUP BY item_id
)
SELECT a.item_id, a.quantity, b.events
FROM per_item AS a
JOIN per_item AS b ON b.item_id = a.item_id
WHERE a.quantity > 100
ORDER BY a.item_id;
SET lagodb.query_offload_mode = 'off';
WITH per_item AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity, count(*) AS events
    FROM olap_event
    GROUP BY item_id
)
SELECT a.item_id, a.quantity, b.events
FROM per_item AS a
JOIN per_item AS b ON b.item_id = a.item_id
WHERE a.quantity > 100
ORDER BY a.item_id;

-- A CTE over a one-file table has no distributable stage: its pre-stage
-- runs as one worker task, which alone reads the table, while the main
-- plan's tasks share the thirty-three files.
SET lagodb.query_offload_mode = 'force';
SELECT pg_temp.explain_text($$
WITH priced AS MATERIALIZED (
    SELECT item_id, price FROM olap_item WHERE price > 15
)
SELECT e.item_id, count(*) AS events, sum(e.quantity) AS quantity,
       max(p.price) AS price
FROM olap_event AS e
JOIN priced AS p ON p.item_id = e.item_id
GROUP BY e.item_id
ORDER BY e.item_id
$$, analyze_plan => true, mask_local_memory => true);
WITH priced AS MATERIALIZED (
    SELECT item_id, price FROM olap_item WHERE price > 15
)
SELECT e.item_id, count(*) AS events, sum(e.quantity) AS quantity,
       max(p.price) AS price
FROM olap_event AS e
JOIN priced AS p ON p.item_id = e.item_id
GROUP BY e.item_id
ORDER BY e.item_id;
SET lagodb.query_offload_mode = 'off';
WITH priced AS MATERIALIZED (
    SELECT item_id, price FROM olap_item WHERE price > 15
)
SELECT e.item_id, count(*) AS events, sum(e.quantity) AS quantity,
       max(p.price) AS price
FROM olap_event AS e
JOIN priced AS p ON p.item_id = e.item_id
GROUP BY e.item_id
ORDER BY e.item_id;
RESET max_parallel_workers_per_gather;
RESET lagodb.query_offload_parallel_min_scan_rows;
RESET lagodb.customscan_mode;

RESET lagodb.query_offload_mode;
DROP TABLE olap_event;
DROP TABLE olap_sale;
DROP TABLE olap_customer;
DROP TABLE olap_inventory;
DROP TABLE olap_item;
