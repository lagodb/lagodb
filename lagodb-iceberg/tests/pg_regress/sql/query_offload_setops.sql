--
-- QUERY_OFFLOAD_SETOPS
--
-- UNION ALL, UNION, INTERSECT, and EXCEPT across flattened appendrels,
-- joined members, output-column coercions, and correlated-subquery boundaries
-- for managed Iceberg query offload.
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
-- Cleanup
-- ============================================================================

RESET lagodb.query_offload_mode;
RESET search_path;
DROP SCHEMA query_offload_setops CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
