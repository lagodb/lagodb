--
-- QUERY_OFFLOAD_SETOPS
--
-- UNION ALL, UNION, INTERSECT, and EXCEPT across flattened appendrels,
-- subquery members with computed projections, output-column coercions
-- (including bpchar width merging and NULL::bpchar), and correlated-subquery
-- boundaries for managed Iceberg query offload.
--
-- Scope vs. sibling regression suites:
--   * query_offload_setops.sql covers set operations and output coercions on
--     managed Iceberg tables.
--   * query_offload_grouping_sets.sql covers ROLLUP/GROUPING and derived
--     grouped subqueries.
--   * query_offload_windows.sql covers window functions and run conditions.
--   * query_offload_ctes.sql covers CTEs, InitPlans, and mark joins.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA query_offload_setops;
SET search_path = query_offload_setops, public;

CREATE TABLE item (
    item_id integer,
    price numeric(7, 2)
) USING iceberg;

CREATE TABLE inventory (
    item_id integer,
    warehouse text COLLATE "C",
    stock_date date,
    quantity integer
) USING iceberg;

CREATE TABLE customer (
    customer_id integer NOT NULL,
    region text COLLATE "C" NOT NULL
) USING iceberg;

CREATE TABLE sale (
    customer_id integer NOT NULL,
    channel text COLLATE "C",
    amount numeric(7, 2)
) USING iceberg;

INSERT INTO item VALUES
    (1, 10.00),
    (2, 20.00),
    (3, 30.00),
    (4, 40.00);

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

INSERT INTO customer VALUES
    (1, 'north'),
    (2, 'south'),
    (3, 'east'),
    (4, 'north'),
    (5, 'east');

INSERT INTO sale VALUES
    (1, 'web', 10.00),
    (1, 'store', 5.00),
    (2, 'store', 20.00),
    (3, 'catalog', 30.00),
    (5, 'web', NULL);

SET lagodb.query_offload_mode = 'force';

-- ============================================================================
-- UNION ALL: flattened appendrel leaves and joined subquery members.
-- ============================================================================

-- A UNION ALL in FROM flattened into an appendrel of single-table leaves:
-- each leaf scans with its own filter and computes its columns, a constant
-- among them, and the outer query groups the combined rows.
EXPLAIN (COSTS OFF)
SELECT channel, item_id, sum(quantity) AS quantity, count(*) AS n
FROM (
    SELECT 'stock'::text COLLATE "C" AS channel, item_id, quantity
    FROM inventory
    WHERE warehouse = 'east'
    UNION ALL
    SELECT 'catalog'::text COLLATE "C", item_id, item_id * 2
    FROM item
    WHERE price > 15
) AS s
GROUP BY channel, item_id
ORDER BY channel, item_id;

SELECT channel, item_id, sum(quantity) AS quantity, count(*) AS n
FROM (
    SELECT 'stock'::text COLLATE "C" AS channel, item_id, quantity
    FROM inventory
    WHERE warehouse = 'east'
    UNION ALL
    SELECT 'catalog'::text COLLATE "C", item_id, item_id * 2
    FROM item
    WHERE price > 15
) AS s
GROUP BY channel, item_id
ORDER BY channel, item_id;

-- The engine stores the strings of an ARRAY_AGG and of an array column in
-- different layouts; UNION ALL returns both as one text[] column.
CREATE TABLE delivery (
    item_id integer,
    places text[] COLLATE "C"
) USING iceberg;
INSERT INTO delivery VALUES
    (10, ARRAY['harbour', NULL, 'central railway depot']),
    (11, NULL);

EXPLAIN (COSTS OFF)
SELECT u.item_id, u.places
FROM (
    SELECT item_id, array_agg(warehouse ORDER BY stock_date) AS places
    FROM inventory
    GROUP BY item_id
    UNION ALL
    SELECT item_id, places
    FROM delivery
) AS u
ORDER BY u.item_id;

SELECT u.item_id, u.places
FROM (
    SELECT item_id, array_agg(warehouse ORDER BY stock_date) AS places
    FROM inventory
    GROUP BY item_id
    UNION ALL
    SELECT item_id, places
    FROM delivery
) AS u
ORDER BY u.item_id;
DROP TABLE delivery;

-- A UNION ALL member that joins stays a subquery planned on its own; the
-- combined rows join an outer relation.
EXPLAIN (COSTS OFF)
SELECT s.item_id, s.amount, i.price
FROM (
    SELECT v.item_id, v.quantity * it.price AS amount
    FROM inventory AS v
    JOIN item AS it ON it.item_id = v.item_id
    WHERE v.warehouse = 'west'
    UNION ALL
    SELECT item_id, item_id * price
    FROM item
) AS s
JOIN item AS i ON i.item_id = s.item_id
ORDER BY s.item_id, s.amount;

SELECT s.item_id, s.amount, i.price
FROM (
    SELECT v.item_id, v.quantity * it.price AS amount
    FROM inventory AS v
    JOIN item AS it ON it.item_id = v.item_id
    WHERE v.warehouse = 'west'
    UNION ALL
    SELECT item_id, item_id * price
    FROM item
) AS s
JOIN item AS i ON i.item_id = s.item_id
ORDER BY s.item_id, s.amount;

-- A correlated scalar subquery over a UNION ALL: PostgreSQL pushes the
-- correlation into each member, whose columns the appendrel does not
-- emit, so the subquery is not grouped by them and stays PostgreSQL's.
-- Customers 1 and 2 have web and store sales above 12.
EXPLAIN (COSTS OFF)
SELECT c.customer_id
FROM customer AS c
WHERE (SELECT sum(u.amount)
       FROM (SELECT customer_id, amount FROM sale WHERE channel = 'web'
             UNION ALL
             SELECT customer_id, amount FROM sale WHERE channel = 'store')
            AS u
       WHERE u.customer_id = c.customer_id) > 12
ORDER BY 1;

SELECT c.customer_id
FROM customer AS c
WHERE (SELECT sum(u.amount)
       FROM (SELECT customer_id, amount FROM sale WHERE channel = 'web'
             UNION ALL
             SELECT customer_id, amount FROM sale WHERE channel = 'store')
            AS u
       WHERE u.customer_id = c.customer_id) > 12
ORDER BY 1;

-- ============================================================================
-- Distinct UNION, output-column coercions, INTERSECT, and EXCEPT.
-- ============================================================================

-- A distinct UNION in FROM joined to an outer relation.
EXPLAIN (COSTS OFF)
SELECT i.item_id, i.price
FROM item AS i
JOIN (
    SELECT item_id FROM inventory WHERE warehouse = 'east'
    UNION
    SELECT item_id FROM item WHERE price > 35
) AS u ON u.item_id = i.item_id
ORDER BY i.item_id;

SELECT i.item_id, i.price
FROM item AS i
JOIN (
    SELECT item_id FROM inventory WHERE warehouse = 'east'
    UNION
    SELECT item_id FROM item WHERE price > 35
) AS u ON u.item_id = i.item_id
ORDER BY i.item_id;

-- A UNION in FROM over columns of different types: each column takes the
-- common type, integer and bigint as bigint, integer and numeric(7,2) as
-- numeric, and the leaf of the narrower type converts at its exit.
EXPLAIN (COSTS OFF)
SELECT u.id, count(*) AS sources, sum(u.measure) AS measure
FROM (SELECT i.item_id::bigint AS id, i.price AS measure
      FROM item AS i
      UNION
      SELECT v.item_id, v.quantity
      FROM inventory AS v) AS u
GROUP BY u.id
ORDER BY u.id;

SELECT u.id, count(*) AS sources, sum(u.measure) AS measure
FROM (SELECT i.item_id::bigint AS id, i.price AS measure
      FROM item AS i
      UNION
      SELECT v.item_id, v.quantity
      FROM inventory AS v) AS u
GROUP BY u.id
ORDER BY u.id;

-- INTERSECT and EXCEPT of DISTINCT leaves, counted above. EXCEPT compares
-- NULLs as equal: the NULL quantity of item 3 is removed.
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM (
    SELECT DISTINCT item_id, warehouse
    FROM inventory
    WHERE stock_date < DATE '2000-03-01'
    INTERSECT
    SELECT DISTINCT item_id, warehouse
    FROM inventory
    WHERE stock_date >= DATE '2000-03-01'
) AS both_periods;

SELECT count(*)
FROM (
    SELECT DISTINCT item_id, warehouse
    FROM inventory
    WHERE stock_date < DATE '2000-03-01'
    INTERSECT
    SELECT DISTINCT item_id, warehouse
    FROM inventory
    WHERE stock_date >= DATE '2000-03-01'
) AS both_periods;

EXPLAIN (COSTS OFF)
SELECT warehouse, quantity
FROM (
    SELECT warehouse, quantity FROM inventory
    EXCEPT
    SELECT warehouse, quantity FROM inventory WHERE item_id = 3
) AS rest
ORDER BY warehouse, quantity;

SELECT warehouse, quantity
FROM (
    SELECT warehouse, quantity FROM inventory
    EXCEPT
    SELECT warehouse, quantity FROM inventory WHERE item_id = 3
) AS rest
ORDER BY warehouse, quantity;

-- ============================================================================
-- Append subquery members with computed projections and unpushed restrictions.
-- ============================================================================

CREATE TABLE branch_sale (
    store_id character(4) COLLATE "C",
    amount numeric(7, 2),
    cost numeric(7, 2)
) USING iceberg;

INSERT INTO branch_sale VALUES
    ('s1',   10.00, 2.00),
    ('s1  ', 20.00, 5.00),
    ('s2',   15.00, 3.00),
    (NULL,    4.00, 1.00);

-- UNION ALL appendrel whose members are grouped subqueries with pulled-up
-- translated_vars expressions (unknown literals in concat(), character(4)
-- columns, and derived numeric arithmetic), consumed by outer ROLLUP.
EXPLAIN (COSTS OFF)
SELECT channel, id, sum(sales) AS sales, sum(net) AS net
FROM (
    SELECT 'store' AS channel,
           concat('st:', store_id) AS id,
           sales,
           sales - total_cost AS net
    FROM (
        SELECT store_id, sum(amount) AS sales, sum(cost) AS total_cost
        FROM branch_sale
        GROUP BY store_id
    ) AS s1
    UNION ALL
    SELECT 'web' AS channel,
           concat('wb:', store_id) AS id,
           sales,
           sales - total_cost AS net
    FROM (
        SELECT store_id, sum(amount) AS sales, sum(cost) AS total_cost
        FROM branch_sale
        WHERE amount >= 10
        GROUP BY store_id
    ) AS s2
) AS u
GROUP BY ROLLUP (channel, id)
ORDER BY channel COLLATE "C" NULLS LAST, id NULLS LAST;

SELECT channel, id, sum(sales) AS sales, sum(net) AS net
FROM (
    SELECT 'store' AS channel,
           concat('st:', store_id) AS id,
           sales,
           sales - total_cost AS net
    FROM (
        SELECT store_id, sum(amount) AS sales, sum(cost) AS total_cost
        FROM branch_sale
        GROUP BY store_id
    ) AS s1
    UNION ALL
    SELECT 'web' AS channel,
           concat('wb:', store_id) AS id,
           sales,
           sales - total_cost AS net
    FROM (
        SELECT store_id, sum(amount) AS sales, sum(cost) AS total_cost
        FROM branch_sale
        WHERE amount >= 10
        GROUP BY store_id
    ) AS s2
) AS u
GROUP BY ROLLUP (channel, id)
ORDER BY channel COLLATE "C" NULLS LAST, id NULLS LAST;

-- Append subquery members reading one column twice in reordered positions,
-- with an outer restriction distributed by PostgreSQL onto the window subquery
-- member's baserestrictinfo (kept unpushed above its WindowAgg).
EXPLAIN (COSTS OFF)
SELECT a, b, total
FROM (
    SELECT store_id AS a, store_id AS b, total, total AS limit_total
    FROM (
        SELECT sum(amount) AS total, store_id
        FROM branch_sale
        GROUP BY store_id
    ) AS g
    UNION ALL
    SELECT store_id AS a, store_id AS b, total, grand_total AS limit_total
    FROM (
        SELECT store_id,
               sum(amount) AS total,
               sum(sum(amount)) OVER () AS grand_total
        FROM branch_sale
        GROUP BY store_id
    ) AS w
) AS combined
WHERE total * 2 > limit_total
ORDER BY a NULLS LAST, b NULLS LAST, total;

SELECT a, b, total
FROM (
    SELECT store_id AS a, store_id AS b, total, total AS limit_total
    FROM (
        SELECT sum(amount) AS total, store_id
        FROM branch_sale
        GROUP BY store_id
    ) AS g
    UNION ALL
    SELECT store_id AS a, store_id AS b, total, grand_total AS limit_total
    FROM (
        SELECT store_id,
               sum(amount) AS total,
               sum(sum(amount)) OVER () AS grand_total
        FROM branch_sale
        GROUP BY store_id
    ) AS w
) AS combined
WHERE total * 2 > limit_total
ORDER BY a NULLS LAST, b NULLS LAST, total;

-- Append subquery members projecting only constants (zero subquery columns
-- referenced) preserve each member's row cardinality.
EXPLAIN (COSTS OFF)
SELECT channel, count(*) AS rows
FROM (
    SELECT 'store'::text AS channel
    FROM (
        SELECT store_id
        FROM branch_sale
        GROUP BY store_id
    ) AS s
    UNION ALL
    SELECT 'web'::text AS channel
    FROM (
        SELECT store_id
        FROM branch_sale
        WHERE amount >= 10
        GROUP BY store_id
    ) AS w
) AS u
GROUP BY channel
ORDER BY channel COLLATE "C";

SELECT channel, count(*) AS rows
FROM (
    SELECT 'store'::text AS channel
    FROM (
        SELECT store_id
        FROM branch_sale
        GROUP BY store_id
    ) AS s
    UNION ALL
    SELECT 'web'::text AS channel
    FROM (
        SELECT store_id
        FROM branch_sale
        WHERE amount >= 10
        GROUP BY store_id
    ) AS w
) AS u
GROUP BY channel
ORDER BY channel COLLATE "C";

-- ============================================================================
-- character(n) width propagation, NULL::bpchar, and mixed-width boundaries.
-- ============================================================================

CREATE TABLE bpchar_set (
    id integer,
    c4 character(4) COLLATE "C",
    c8 character(8) COLLATE "C"
) USING iceberg;

INSERT INTO bpchar_set VALUES
    (1, 'ab',   'ab'),
    (2, 'ab  ', 'ab  '),
    (3, 'xy',   'xy'),
    (4, NULL,   NULL);

-- CTE read by three UNION ALL branches with NULL::bpchar in the first and last
-- branches: width merging is order-independent, so outer GROUP BY and equality
-- on the bpchar(-1) output still prove character(4).
EXPLAIN (COSTS OFF)
WITH base AS MATERIALIZED (
    SELECT c4, count(*) AS cnt
    FROM bpchar_set
    GROUP BY c4
)
SELECT code, sum(cnt) AS total
FROM (
    SELECT NULL::bpchar AS code, sum(cnt) AS cnt FROM base
    UNION ALL
    SELECT c4 AS code, cnt FROM base
    UNION ALL
    SELECT NULL::bpchar AS code, count(*) AS cnt FROM base
) AS u
WHERE code = 'ab' OR code IS NULL
GROUP BY code
ORDER BY code NULLS LAST;

WITH base AS MATERIALIZED (
    SELECT c4, count(*) AS cnt
    FROM bpchar_set
    GROUP BY c4
)
SELECT code, sum(cnt) AS total
FROM (
    SELECT NULL::bpchar AS code, sum(cnt) AS cnt FROM base
    UNION ALL
    SELECT c4 AS code, cnt FROM base
    UNION ALL
    SELECT NULL::bpchar AS code, count(*) AS cnt FROM base
) AS u
WHERE code = 'ab' OR code IS NULL
GROUP BY code
ORDER BY code NULLS LAST;

-- Distinct UNION combining character(4) with NULL::bpchar merges to width 4
-- and deduplicates 'ab', 'ab  ', and NULLs natively in DataFusion.
EXPLAIN (COSTS OFF)
SELECT code
FROM (
    SELECT NULL::bpchar AS code FROM bpchar_set WHERE id = 1
    UNION
    SELECT c4 AS code FROM bpchar_set
) AS u
ORDER BY code NULLS LAST;

SELECT code
FROM (
    SELECT NULL::bpchar AS code FROM bpchar_set WHERE id = 1
    UNION
    SELECT c4 AS code FROM bpchar_set
) AS u
ORDER BY code NULLS LAST;

-- Mixed-width UNION ALL (character(4) vs. character(8)) keeps raw projection
-- offload without forcing a common width.
EXPLAIN (COSTS OFF)
SELECT id, code
FROM (
    SELECT id, c4 AS code FROM bpchar_set WHERE id <= 2
    UNION ALL
    SELECT id + 10 AS id, c8 AS code FROM bpchar_set WHERE id <= 2
) AS u
ORDER BY id;

SELECT id, code
FROM (
    SELECT id, c4 AS code FROM bpchar_set WHERE id <= 2
    UNION ALL
    SELECT id + 10 AS id, c8 AS code FROM bpchar_set WHERE id <= 2
) AS u
ORDER BY id;

-- Mixed-width distinct UNION has no proven uniform padded width, so
-- deduplication stays in PostgreSQL and collapses 'ab  ' with 'ab      '.
EXPLAIN (COSTS OFF)
SELECT code
FROM (
    SELECT c4 AS code FROM bpchar_set WHERE id <= 2
    UNION
    SELECT c8 AS code FROM bpchar_set WHERE id <= 2
) AS u
ORDER BY code;

SELECT code
FROM (
    SELECT c4 AS code FROM bpchar_set WHERE id <= 2
    UNION
    SELECT c8 AS code FROM bpchar_set WHERE id <= 2
) AS u
ORDER BY code;

-- A derived UNION ALL output whose merged execution width is character(4) joins
-- a character(4) table via hash JoinKey.
EXPLAIN (COSTS OFF)
SELECT b.id, count(*) AS matches
FROM bpchar_set AS b
JOIN (
    SELECT c4 AS code FROM bpchar_set WHERE id = 1
    UNION ALL
    SELECT NULL::bpchar AS code FROM bpchar_set WHERE id = 4
) AS u ON u.code = b.c4
GROUP BY b.id
ORDER BY b.id;

SELECT b.id, count(*) AS matches
FROM bpchar_set AS b
JOIN (
    SELECT c4 AS code FROM bpchar_set WHERE id = 1
    UNION ALL
    SELECT NULL::bpchar AS code FROM bpchar_set WHERE id = 4
) AS u ON u.code = b.c4
GROUP BY b.id
ORDER BY b.id;

DROP TABLE bpchar_set, branch_sale;

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET lagodb.query_offload_mode;
RESET search_path;
DROP SCHEMA query_offload_setops CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
