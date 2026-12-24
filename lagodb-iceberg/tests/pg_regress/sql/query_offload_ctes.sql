--
-- QUERY_OFFLOAD_CTES
--
-- Materialized and inlined CTE absorption, multi-reference CTE boundaries,
-- derived conditions that filter a shared CTE's body by its references'
-- filters and joins, boolean SubPlan LEFT MARK rewrites (EXISTS/NOT EXISTS/IN/
-- count(*) > 0), unabsorbed InitPlan handoff from omitted query levels,
-- HAVING scalar subqueries over CTEs that the engine computes, and distributed
-- parallel CTE and scalar pre-stages for managed Iceberg query offload.
--
-- Scope vs. sibling regression suites:
--   * query_offload_ctes.sql covers CTEs, InitPlans, mark joins, and
--     parallel pre-stages on managed Iceberg tables.
--   * query_offload_expressions.sql covers the binding of NUMERIC InitPlan
--     values PostgreSQL computes.
--   * query_offload_grouping_sets.sql covers ROLLUP/GROUPING and derived
--     grouped subqueries.
--   * query_offload_windows.sql covers window functions and run conditions.
--   * query_offload_setops.sql covers UNION/INTERSECT/EXCEPT.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA query_offload_ctes;
SET search_path = query_offload_ctes, public;
\i include/explain_text.sql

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
-- CTE absorption and reference-count boundaries.
-- ============================================================================

-- A grouped CTE read twice, each reference with its own restriction: the
-- engine computes it once, and PostgreSQL's plan of it is dropped.
EXPLAIN (COSTS OFF)
WITH monthly AS (
    SELECT warehouse, item_id,
           CASE WHEN stock_date < DATE '2000-03-01' THEN 2 ELSE 3 END AS month,
           sum(quantity) AS total
    FROM inventory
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
    FROM inventory
    GROUP BY 1, 2, 3
)
SELECT feb.warehouse, feb.item_id, feb.total AS feb_total,
       mar.total AS mar_total
FROM monthly AS feb
JOIN monthly AS mar
  ON mar.warehouse = feb.warehouse AND mar.item_id = feb.item_id
WHERE feb.month = 2 AND mar.month = 3
ORDER BY 1, 2;

-- A materialized CTE read by the query and by an inlined CTE joined to it.
EXPLAIN (COSTS OFF)
WITH stocked AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity
    FROM inventory
    GROUP BY item_id
), priced AS (
    SELECT s.item_id, s.quantity * i.price AS stock_value
    FROM stocked AS s
    JOIN item AS i ON i.item_id = s.item_id
)
SELECT p.item_id, p.stock_value, s.quantity
FROM priced AS p
JOIN stocked AS s ON s.item_id = p.item_id
ORDER BY 1;

WITH stocked AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity
    FROM inventory
    GROUP BY item_id
), priced AS (
    SELECT s.item_id, s.quantity * i.price AS stock_value
    FROM stocked AS s
    JOIN item AS i ON i.item_id = s.item_id
)
SELECT p.item_id, p.stock_value, s.quantity
FROM priced AS p
JOIN stocked AS s ON s.item_id = p.item_id
ORDER BY 1;

-- A NOT MATERIALIZED CTE inlined at two references, each copy reading a
-- materialized CTE its text reads once: PostgreSQL's reference count no
-- longer covers the copies, so PostgreSQL's plan of the materialized CTE
-- stays.
EXPLAIN (COSTS OFF)
WITH stocked AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity
    FROM inventory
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
    FROM inventory
    GROUP BY item_id
), doubled AS NOT MATERIALIZED (
    SELECT item_id, quantity * 2 AS twice
    FROM stocked
)
SELECT a.item_id, a.twice, b.twice AS next_twice
FROM doubled AS a
JOIN doubled AS b ON b.item_id = a.item_id + 1
ORDER BY 1;

-- A CTE whose query is a UNION ALL of grouped leaves, read twice: only
-- customer 1 has both a store and a web total.
EXPLAIN (COSTS OFF)
WITH channel_total AS (
    SELECT customer_id, 'store' AS kind, sum(amount) AS total
    FROM sale
    WHERE channel = 'store'
    GROUP BY customer_id
    UNION ALL
    SELECT customer_id, 'web', sum(amount)
    FROM sale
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
    FROM sale
    WHERE channel = 'store'
    GROUP BY customer_id
    UNION ALL
    SELECT customer_id, 'web', sum(amount)
    FROM sale
    WHERE channel = 'web'
    GROUP BY customer_id
)
SELECT s.customer_id, s.total AS store_total, w.total AS web_total
FROM channel_total AS s
JOIN channel_total AS w ON w.customer_id = s.customer_id
WHERE s.kind = 'store' AND w.kind = 'web'
ORDER BY 1;

-- A CTE read by the query and by a correlated scalar subquery the restriction
-- of a CTE reference compares with: the restriction is joined above the CTE
-- reference as above a table, the SubPlan's plan is dropped with
-- PostgreSQL's plan of the CTE, and the engine computes the CTE once for both
-- readers. Customer 2 alone exceeds 1.2 times its channel's average.
EXPLAIN (COSTS OFF)
WITH customer_total AS (
    SELECT customer_id, channel, sum(amount) AS total
    FROM sale
    GROUP BY customer_id, channel
)
SELECT t.customer_id, c.region, t.total
FROM customer_total AS t
JOIN customer AS c ON c.customer_id = t.customer_id
WHERE t.total > (SELECT avg(t2.total) * 1.2
                 FROM customer_total AS t2
                 WHERE t2.channel = t.channel)
ORDER BY 1;

WITH customer_total AS (
    SELECT customer_id, channel, sum(amount) AS total
    FROM sale
    GROUP BY customer_id, channel
)
SELECT t.customer_id, c.region, t.total
FROM customer_total AS t
JOIN customer AS c ON c.customer_id = t.customer_id
WHERE t.total > (SELECT avg(t2.total) * 1.2
                 FROM customer_total AS t2
                 WHERE t2.channel = t.channel)
ORDER BY 1;

-- A CTE read by the query and by a correlated scalar subquery on a table:
-- the engine joins the subquery and PostgreSQL's plan of the SubPlan is
-- dropped, so every reference of the CTE is the engine's and it is computed
-- once. Customer 1 alone sells over 10 times its id.
EXPLAIN (COSTS OFF)
WITH customer_total AS (
    SELECT customer_id, channel, sum(amount) AS total
    FROM sale
    GROUP BY customer_id, channel
)
SELECT t.customer_id, c.region, t.total
FROM customer_total AS t
JOIN customer AS c ON c.customer_id = t.customer_id
WHERE c.customer_id < (SELECT sum(t2.total) / 10
                       FROM customer_total AS t2
                       WHERE t2.customer_id = c.customer_id)
ORDER BY 1, 3;

WITH customer_total AS (
    SELECT customer_id, channel, sum(amount) AS total
    FROM sale
    GROUP BY customer_id, channel
)
SELECT t.customer_id, c.region, t.total
FROM customer_total AS t
JOIN customer AS c ON c.customer_id = t.customer_id
WHERE c.customer_id < (SELECT sum(t2.total) / 10
                       FROM customer_total AS t2
                       WHERE t2.customer_id = c.customer_id)
ORDER BY 1, 3;

-- A materialized CTE read only by a correlated subquery PostgreSQL runs for
-- each outer row: its plan stays an InitPlan of the query defining it,
-- computed once, rather than move into the subquery's CustomScan.
EXPLAIN (COSTS OFF)
WITH stocked AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity
    FROM inventory
    GROUP BY item_id
)
SELECT i.item_id, i.price
FROM item AS i
WHERE i.item_id > (SELECT count(*)
                   FROM stocked AS s
                   WHERE s.item_id = i.item_id AND s.quantity > 20)
ORDER BY 1;

WITH stocked AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity
    FROM inventory
    GROUP BY item_id
)
SELECT i.item_id, i.price
FROM item AS i
WHERE i.item_id > (SELECT count(*)
                   FROM stocked AS s
                   WHERE s.item_id = i.item_id AND s.quantity > 20)
ORDER BY 1;

-- A UNION ALL of two references to a grouped CTE: the leaf without a WHERE
-- clause is pulled up into the outer query's appendrel as the reference
-- itself, the other stays a leaf subquery, and the engine computes the CTE
-- once for both.
EXPLAIN (COSTS OFF)
WITH item_stock AS (
    SELECT item_id, sum(quantity) AS total
    FROM inventory
    GROUP BY item_id
)
SELECT item_id, total FROM item_stock
UNION ALL
SELECT item_id, total * 2 FROM item_stock WHERE item_id > 2
ORDER BY 1, 2;

WITH item_stock AS (
    SELECT item_id, sum(quantity) AS total
    FROM inventory
    GROUP BY item_id
)
SELECT item_id, total FROM item_stock
UNION ALL
SELECT item_id, total * 2 FROM item_stock WHERE item_id > 2
ORDER BY 1, 2;

-- ============================================================================
-- Derived conditions of shared CTEs.
-- ============================================================================

-- The references' filters imply a condition every row they read satisfies;
-- it filters the CTE's body as deep as its column passes unchanged.

-- A grouped CTE read twice, each reference filtering the warehouse key: every
-- row a reference reads has warehouse 'east' or 'west', a condition that
-- passes the grouping key and filters the inventory scan inside the CTE, while
-- each reference keeps its own filter.
EXPLAIN (COSTS OFF)
WITH item_stock AS (
    SELECT item_id, warehouse, sum(quantity) AS total
    FROM inventory
    GROUP BY item_id, warehouse
)
SELECT e.item_id, e.total AS east_total, w.total AS west_total
FROM item_stock AS e
JOIN item_stock AS w ON w.item_id = e.item_id
WHERE e.warehouse = 'east' AND w.warehouse = 'west'
ORDER BY 1;

WITH item_stock AS (
    SELECT item_id, warehouse, sum(quantity) AS total
    FROM inventory
    GROUP BY item_id, warehouse
)
SELECT e.item_id, e.total AS east_total, w.total AS west_total
FROM item_stock AS e
JOIN item_stock AS w ON w.item_id = e.item_id
WHERE e.warehouse = 'east' AND w.warehouse = 'west'
ORDER BY 1;

-- The same CTE written MATERIALIZED keeps PostgreSQL's evaluation boundary:
-- its query reads every inventory row.
EXPLAIN (COSTS OFF)
WITH item_stock AS MATERIALIZED (
    SELECT item_id, warehouse, sum(quantity) AS total
    FROM inventory
    GROUP BY item_id, warehouse
)
SELECT e.item_id, e.total AS east_total, w.total AS west_total
FROM item_stock AS e
JOIN item_stock AS w ON w.item_id = e.item_id
WHERE e.warehouse = 'east' AND w.warehouse = 'west'
ORDER BY 1;

-- A HAVING turns DataFusion's filter pushdown off for the fragment; the
-- derived condition still filters the inventory scan, with its own filter.
EXPLAIN (COSTS OFF)
WITH item_stock AS (
    SELECT item_id, warehouse, sum(quantity) AS total
    FROM inventory
    GROUP BY item_id, warehouse
    HAVING count(*) > 1
)
SELECT e.item_id, e.total AS east_total, w.total AS west_total
FROM item_stock AS e
JOIN item_stock AS w ON w.item_id = e.item_id
WHERE e.warehouse = 'east' AND w.warehouse = 'west'
ORDER BY 1;

WITH item_stock AS (
    SELECT item_id, warehouse, sum(quantity) AS total
    FROM inventory
    GROUP BY item_id, warehouse
    HAVING count(*) > 1
)
SELECT e.item_id, e.total AS east_total, w.total AS west_total
FROM item_stock AS e
JOIN item_stock AS w ON w.item_id = e.item_id
WHERE e.warehouse = 'east' AND w.warehouse = 'west'
ORDER BY 1;

-- The projection that HAVING's aggregate exits through passes the NUMERIC
-- group key on in its fixed decimal type, so the derived condition on the
-- price filters the item scan.
EXPLAIN (COSTS OFF)
WITH prices AS (
    SELECT price, count(*) AS n
    FROM item
    GROUP BY price
    HAVING count(*) > 0
)
SELECT a.price AS low, b.price AS high
FROM prices AS a
CROSS JOIN prices AS b
WHERE a.price = 10.00 AND b.price = 20.00;

WITH prices AS (
    SELECT price, count(*) AS n
    FROM item
    GROUP BY price
    HAVING count(*) > 0
)
SELECT a.price AS low, b.price AS high
FROM prices AS a
CROSS JOIN prices AS b
WHERE a.price = 10.00 AND b.price = 20.00;

-- A UNION's NUMERIC column carries its fixed decimal type through the
-- set operation: the condition filters both branches' scans.
EXPLAIN (COSTS OFF)
WITH prices AS (
    SELECT u.price
    FROM (SELECT item_id, price FROM item
          UNION
          SELECT item_id, price FROM item) AS u
)
SELECT a.price AS low, b.price AS high
FROM prices AS a
CROSS JOIN prices AS b
WHERE a.price = 10.00 AND b.price = 20.00;

WITH prices AS (
    SELECT u.price
    FROM (SELECT item_id, price FROM item
          UNION
          SELECT item_id, price FROM item) AS u
)
SELECT a.price AS low, b.price AS high
FROM prices AS a
CROSS JOIN prices AS b
WHERE a.price = 10.00 AND b.price = 20.00;

-- The ORDER BY keeps the inner UNION a subquery that PostgreSQL leaves as a
-- member of the outer UNION ALL. The member reads only the price of the
-- UNION's columns, through a projection that keeps its fixed decimal type,
-- so the condition filters all three scans.
EXPLAIN (COSTS OFF)
WITH prices AS (
    SELECT s.price
    FROM (SELECT item_id, price FROM item
          UNION ALL
          (SELECT item_id, price FROM item
           UNION
           SELECT item_id, price FROM item
           ORDER BY 1)) AS s
)
SELECT a.price AS low, b.price AS high
FROM prices AS a
CROSS JOIN prices AS b
WHERE a.price = 10.00 AND b.price = 20.00;

WITH prices AS (
    SELECT s.price
    FROM (SELECT item_id, price FROM item
          UNION ALL
          (SELECT item_id, price FROM item
           UNION
           SELECT item_id, price FROM item
           ORDER BY 1)) AS s
)
SELECT a.price AS low, b.price AS high
FROM prices AS a
CROSS JOIN prices AS b
WHERE a.price = 10.00 AND b.price = 20.00
ORDER BY 1, 2;

-- A UNION deduplicates whole rows; over the text warehouse column the
-- derived condition filters every branch's scan.
EXPLAIN (COSTS OFF)
WITH stock AS (
    SELECT item_id, warehouse FROM inventory WHERE quantity > 5
    UNION
    SELECT item_id, warehouse FROM inventory
    WHERE stock_date >= DATE '2000-03-01'
)
SELECT e.item_id
FROM stock AS e
JOIN stock AS w ON w.item_id = e.item_id
WHERE e.warehouse = 'east' AND w.warehouse = 'west'
ORDER BY 1;

WITH stock AS (
    SELECT item_id, warehouse FROM inventory WHERE quantity > 5
    UNION
    SELECT item_id, warehouse FROM inventory
    WHERE stock_date >= DATE '2000-03-01'
)
SELECT e.item_id
FROM stock AS e
JOIN stock AS w ON w.item_id = e.item_id
WHERE e.warehouse = 'east' AND w.warehouse = 'west'
ORDER BY 1;

-- Every reference joins the CTE's week to the week of a filtered calendar: a
-- week outside both months reaches no result, so the CTE's own calendar scan is
-- semijoined to one more scan of it, filtered by either month. Each reference
-- keeps its join. The sum reads both tables, so visit is not grouped before the
-- join, whose rows the semijoin saves. Uses explain_text to leave out the Join
-- Filter above the CTE, whose sides PG15 writes in the other order.
CREATE TABLE calendar (
    day_id integer,
    week integer,
    month integer,
    weekday integer
) USING iceberg;
CREATE TABLE visit (day_id integer, amount integer) USING iceberg;
INSERT INTO calendar
SELECT g, g / 7, g / 30 + 1, g % 7 FROM generate_series(0, 699) AS g;
INSERT INTO visit
SELECT g % 700, g % 10 FROM generate_series(0, 13999) AS g;
ANALYZE calendar;
ANALYZE visit;

SELECT ln AS plan_line
FROM pg_temp.explain_text($$
WITH weekly AS (
    SELECT c.week, sum(CASE WHEN c.weekday < 5 THEN v.amount END) AS total
    FROM visit AS v
    JOIN calendar AS c ON c.day_id = v.day_id
    GROUP BY c.week
)
SELECT a.week, a.total, b.total AS later_total
FROM weekly AS a
JOIN calendar AS ca ON ca.week = a.week
JOIN weekly AS b ON b.week = a.week + 9
JOIN calendar AS cb ON cb.week = b.week
WHERE ca.month = 2 AND ca.weekday = 0 AND cb.month = 4 AND cb.weekday = 0
ORDER BY 1
$$) AS ln
WHERE ln !~ 'Join Filter:';

WITH weekly AS (
    SELECT c.week, sum(CASE WHEN c.weekday < 5 THEN v.amount END) AS total
    FROM visit AS v
    JOIN calendar AS c ON c.day_id = v.day_id
    GROUP BY c.week
)
SELECT a.week, a.total, b.total AS later_total
FROM weekly AS a
JOIN calendar AS ca ON ca.week = a.week
JOIN weekly AS b ON b.week = a.week + 9
JOIN calendar AS cb ON cb.week = b.week
WHERE ca.month = 2 AND ca.weekday = 0 AND cb.month = 4 AND cb.weekday = 0
ORDER BY 1;

-- A weekday keeps one row in seven and every week, so the CTE reads the
-- calendar once.
SELECT ln AS plan_line
FROM pg_temp.explain_text($$
WITH weekly AS (
    SELECT c.week, sum(CASE WHEN c.weekday < 5 THEN v.amount END) AS total
    FROM visit AS v
    JOIN calendar AS c ON c.day_id = v.day_id
    GROUP BY c.week
)
SELECT count(*), sum(a.total - b.total) AS difference
FROM weekly AS a
JOIN calendar AS ca ON ca.week = a.week
JOIN weekly AS b ON b.week = a.week + 9
JOIN calendar AS cb ON cb.week = b.week
WHERE ca.weekday = 0 AND cb.weekday = 1
$$) AS ln
WHERE ln !~ 'Join Filter:';

-- One reference keeps its weeks without a match, so the CTE keeps every week.
EXPLAIN (COSTS OFF)
WITH weekly AS (
    SELECT c.week, sum(CASE WHEN c.weekday < 5 THEN v.amount END) AS total
    FROM visit AS v
    JOIN calendar AS c ON c.day_id = v.day_id
    GROUP BY c.week
)
SELECT count(*), sum(a.total) AS total, count(cb.week) AS matched
FROM weekly AS a
JOIN calendar AS ca ON ca.week = a.week AND ca.month = 2
CROSS JOIN weekly AS b
LEFT JOIN calendar AS cb ON cb.week = b.week AND cb.month = 4;

WITH weekly AS (
    SELECT c.week, sum(CASE WHEN c.weekday < 5 THEN v.amount END) AS total
    FROM visit AS v
    JOIN calendar AS c ON c.day_id = v.day_id
    GROUP BY c.week
)
SELECT count(*), sum(a.total) AS total, count(cb.week) AS matched
FROM weekly AS a
JOIN calendar AS ca ON ca.week = a.week AND ca.month = 2
CROSS JOIN weekly AS b
LEFT JOIN calendar AS cb ON cb.week = b.week AND cb.month = 4;

-- nextval() runs for every week of the CTE, also those the join above drops, so
-- the CTE keeps every week.
CREATE SEQUENCE draws;
EXPLAIN (COSTS OFF)
WITH weekly AS (
    SELECT c.week, sum(CASE WHEN c.weekday < 5 THEN v.amount END) AS total
    FROM visit AS v
    JOIN calendar AS c ON c.day_id = v.day_id
    GROUP BY c.week
)
SELECT a.week, a.total, b.total AS later_total
FROM weekly AS a
JOIN calendar AS ca ON ca.week = a.week
JOIN weekly AS b ON b.week = a.week + 9
JOIN calendar AS cb ON cb.week = b.week
WHERE ca.month = 2 AND ca.weekday = 0 AND cb.month = 4 AND cb.weekday = 0
  AND a.total > nextval('draws')
ORDER BY 1;

WITH weekly AS (
    SELECT c.week, sum(CASE WHEN c.weekday < 5 THEN v.amount END) AS total
    FROM visit AS v
    JOIN calendar AS c ON c.day_id = v.day_id
    GROUP BY c.week
)
SELECT a.week, a.total, b.total AS later_total
FROM weekly AS a
JOIN calendar AS ca ON ca.week = a.week
JOIN weekly AS b ON b.week = a.week + 9
JOIN calendar AS cb ON cb.week = b.week
WHERE ca.month = 2 AND ca.weekday = 0 AND cb.month = 4 AND cb.weekday = 0
  AND a.total > nextval('draws')
ORDER BY 1;
SELECT currval('draws');
DROP SEQUENCE draws;
DROP TABLE calendar;
DROP TABLE visit;

-- ============================================================================
-- Boolean SubPlan LEFT MARK rewrites under OR and DISTINCT.
-- ============================================================================

-- Correlated EXISTS and NOT EXISTS under OR, each a mark join: customer 4
-- has no sale, customer 1 a web sale.
EXPLAIN (COSTS OFF)
SELECT c.customer_id, c.region
FROM customer AS c
WHERE EXISTS (SELECT 1 FROM sale AS s
              WHERE s.customer_id = c.customer_id AND s.channel = 'web')
   OR NOT EXISTS (SELECT 1 FROM sale AS s
                  WHERE s.customer_id = c.customer_id)
ORDER BY 1;

SELECT c.customer_id, c.region
FROM customer AS c
WHERE EXISTS (SELECT 1 FROM sale AS s
              WHERE s.customer_id = c.customer_id AND s.channel = 'web')
   OR NOT EXISTS (SELECT 1 FROM sale AS s
                  WHERE s.customer_id = c.customer_id)
ORDER BY 1;

-- Correlated EXISTS under OR over a join: each subquery's join keeps its
-- standard paths for the outer mark joins rather than its own rescanned
-- offload.
EXPLAIN (COSTS OFF)
SELECT c.customer_id, c.region
FROM customer AS c
WHERE EXISTS (SELECT 1 FROM sale AS s
              JOIN item AS i ON i.price = s.amount
              WHERE s.customer_id = c.customer_id AND s.channel = 'web')
   OR EXISTS (SELECT 1 FROM sale AS s
              JOIN item AS i ON i.price = s.amount
              WHERE s.customer_id = c.customer_id AND s.channel = 'catalog')
ORDER BY 1;

SELECT c.customer_id, c.region
FROM customer AS c
WHERE EXISTS (SELECT 1 FROM sale AS s
              JOIN item AS i ON i.price = s.amount
              WHERE s.customer_id = c.customer_id AND s.channel = 'web')
   OR EXISTS (SELECT 1 FROM sale AS s
              JOIN item AS i ON i.price = s.amount
              WHERE s.customer_id = c.customer_id AND s.channel = 'catalog')
ORDER BY 1;

-- IN under OR at a join: both sides are NOT NULL columns, so the mark is
-- the IN test itself.
EXPLAIN (COSTS OFF)
SELECT c.region, count(*) AS sales, sum(s.amount) AS amount
FROM sale AS s
JOIN customer AS c ON c.customer_id = s.customer_id
WHERE c.region = 'south'
   OR s.customer_id IN (SELECT customer_id FROM customer
                        WHERE region = 'east')
GROUP BY c.region
ORDER BY 1;

SELECT c.region, count(*) AS sales, sum(s.amount) AS amount
FROM sale AS s
JOIN customer AS c ON c.customer_id = s.customer_id
WHERE c.region = 'south'
   OR s.customer_id IN (SELECT customer_id FROM customer
                        WHERE region = 'east')
GROUP BY c.region
ORDER BY 1;

-- A positive correlated count under DISTINCT is EXISTS. PostgreSQL takes
-- the correlation shared by both OR branches out of the OR.
EXPLAIN (COSTS OFF)
SELECT DISTINCT c.region
FROM customer AS c
WHERE c.customer_id < 5
  AND (SELECT count(*) FROM sale AS s
       WHERE (s.customer_id = c.customer_id AND s.channel = 'web')
          OR (s.customer_id = c.customer_id AND s.amount > 15)) > 0
ORDER BY 1;

SELECT DISTINCT c.region
FROM customer AS c
WHERE c.customer_id < 5
  AND (SELECT count(*) FROM sale AS s
       WHERE (s.customer_id = c.customer_id AND s.channel = 'web')
          OR (s.customer_id = c.customer_id AND s.amount > 15)) > 0
ORDER BY 1;

-- ============================================================================
-- InitPlans: PostgreSQL's across omitted query levels, or the engine's.
-- Uses explain_text to normalize PG15-16 `InitPlan N (returns $M)` wording.
-- ============================================================================

-- An uncorrelated scalar subquery of the top level read only by HAVING
-- stays PostgreSQL's InitPlan; the engine reads its value at start.
SELECT pg_temp.explain_text($$
SELECT channel, sum(amount) AS amount
FROM sale
GROUP BY channel
HAVING sum(amount) > (SELECT avg(amount) FROM sale)
ORDER BY channel
$$);

SELECT channel, sum(amount) AS amount
FROM sale
GROUP BY channel
HAVING sum(amount) > (SELECT avg(amount) FROM sale)
ORDER BY channel;

-- A materialized CTE of one aggregate row read by the HAVING subqueries of
-- both leaves of a UNION ALL in FROM. Each subquery computes its value over
-- the CTE scan, the only relation of its level, whose target PostgreSQL
-- replaces with the computed one.
SELECT pg_temp.explain_text($$
WITH total AS MATERIALIZED (
    SELECT sum(amount) AS amount FROM sale
)
SELECT u.kind, count(*) AS names
FROM (SELECT 'channel' AS kind, s.channel AS name
      FROM sale AS s
      GROUP BY s.channel
      HAVING sum(s.amount) > (SELECT 0.2 * t.amount FROM total AS t)
      UNION ALL
      SELECT 'region', c.region
      FROM customer AS c
      JOIN sale AS s ON s.customer_id = c.customer_id
      GROUP BY c.region
      HAVING sum(s.amount) > (SELECT 0.2 * t.amount FROM total AS t)) AS u
GROUP BY u.kind
ORDER BY u.kind COLLATE "C"
$$);

WITH total AS MATERIALIZED (
    SELECT sum(amount) AS amount FROM sale
)
SELECT u.kind, count(*) AS names
FROM (SELECT 'channel' AS kind, s.channel AS name
      FROM sale AS s
      GROUP BY s.channel
      HAVING sum(s.amount) > (SELECT 0.2 * t.amount FROM total AS t)
      UNION ALL
      SELECT 'region', c.region
      FROM customer AS c
      JOIN sale AS s ON s.customer_id = c.customer_id
      GROUP BY c.region
      HAVING sum(s.amount) > (SELECT 0.2 * t.amount FROM total AS t)) AS u
GROUP BY u.kind
ORDER BY u.kind COLLATE "C";

-- The same CTE read by a top-level HAVING.
SELECT pg_temp.explain_text($$
WITH total AS MATERIALIZED (
    SELECT sum(amount) AS amount FROM sale
)
SELECT c.region, sum(s.amount) AS amount
FROM customer AS c
JOIN sale AS s ON s.customer_id = c.customer_id
GROUP BY c.region
HAVING sum(s.amount) > (SELECT 0.3 * t.amount FROM total AS t)
ORDER BY c.region
$$);

WITH total AS MATERIALIZED (
    SELECT sum(amount) AS amount FROM sale
)
SELECT c.region, sum(s.amount) AS amount
FROM customer AS c
JOIN sale AS s ON s.customer_id = c.customer_id
GROUP BY c.region
HAVING sum(s.amount) > (SELECT 0.3 * t.amount FROM total AS t)
ORDER BY c.region;

-- A query reading only a grouped CTE, whose PostgreSQL path costs less than
-- one until the CTE's plan is charged after planning: a character(8) CTE
-- column compared with a constant padded to its width, and a HAVING scalar
-- subquery over the same CTE computed by the engine. The sums are
-- decimal(38, 2) and the bound 0.05 * avg is 0.51650000, whose common type
-- with them exceeds 38 digits: the bound is placed at scale 2 when it runs,
-- rounded down for >, so 0.52 qualifies and 0.51 does not.
CREATE TABLE store_sale (
    customer_id integer,
    color character(8),
    net_paid numeric(7, 2)
) USING iceberg;
INSERT INTO store_sale VALUES
    (1, 'pale', 0.52),
    (2, 'pale', 0.51),
    (3, 'pale', 20.00),
    (3, 'red', 20.29);

SELECT pg_temp.explain_text($$
WITH sold AS (
    SELECT customer_id, color, sum(net_paid) AS net_paid
    FROM store_sale
    GROUP BY customer_id, color
)
SELECT customer_id, sum(net_paid) AS paid
FROM sold
WHERE color = 'pale'
GROUP BY customer_id
HAVING sum(net_paid) > (SELECT 0.05 * avg(net_paid) FROM sold)
ORDER BY customer_id
$$);

WITH sold AS (
    SELECT customer_id, color, sum(net_paid) AS net_paid
    FROM store_sale
    GROUP BY customer_id, color
)
SELECT customer_id, sum(net_paid) AS paid
FROM sold
WHERE color = 'pale'
GROUP BY customer_id
HAVING sum(net_paid) > (SELECT 0.05 * avg(net_paid) FROM sold)
ORDER BY customer_id;
DROP TABLE store_sale;

-- A scalar subquery in the HAVING of a CTE's query that reads no outer CTE:
-- the CTE's plan is dropped and the subquery stays PostgreSQL's InitPlan,
-- moved to the top of the plan for the engine to read.
SELECT pg_temp.explain_text($$
WITH best AS MATERIALIZED (
    SELECT customer_id
    FROM sale
    GROUP BY customer_id
    HAVING sum(amount) > (SELECT 0.5 * max(amount) FROM sale)
)
SELECT c.customer_id, c.region
FROM customer AS c
JOIN best AS b ON b.customer_id = c.customer_id
ORDER BY 1
$$);

WITH best AS MATERIALIZED (
    SELECT customer_id
    FROM sale
    GROUP BY customer_id
    HAVING sum(amount) > (SELECT 0.5 * max(amount) FROM sale)
)
SELECT c.customer_id, c.region
FROM customer AS c
JOIN best AS b ON b.customer_id = c.customer_id
ORDER BY 1;

-- Scalar subqueries in the WHERE of a grouped subquery in FROM are
-- InitPlans of the subquery's level, whose plan the CustomScan omits:
-- they move to the top of the plan, and the engine reads their values.
SELECT pg_temp.explain_text($$
SELECT r.customer_id, r.total, c.region
FROM (SELECT s.customer_id, sum(s.amount) AS total
      FROM sale AS s
      WHERE s.customer_id BETWEEN (SELECT min(item_id) FROM item)
                              AND (SELECT max(item_id) - 1 FROM item)
      GROUP BY s.customer_id) AS r
JOIN customer AS c ON c.customer_id = r.customer_id
ORDER BY r.customer_id
$$);

SELECT r.customer_id, r.total, c.region
FROM (SELECT s.customer_id, sum(s.amount) AS total
      FROM sale AS s
      WHERE s.customer_id BETWEEN (SELECT min(item_id) FROM item)
                              AND (SELECT max(item_id) - 1 FROM item)
      GROUP BY s.customer_id) AS r
JOIN customer AS c ON c.customer_id = r.customer_id
ORDER BY r.customer_id;

-- A CTE read twice whose IN subquery, pulled up into a semi join, compares
-- with a scalar subquery: the InitPlan of the CTE's level moves to the top
-- of the plan with the CTE's plan dropped.
SELECT pg_temp.explain_text($$
WITH east_dates AS (
    SELECT v.item_id, sum(v.quantity) AS total
    FROM inventory AS v
    WHERE v.stock_date IN (
        SELECT w.stock_date
        FROM inventory AS w
        WHERE w.warehouse = (SELECT min(warehouse) FROM inventory))
    GROUP BY v.item_id
)
SELECT a.item_id, a.total, b.item_id AS next_item, b.total AS next_total
FROM east_dates AS a
JOIN east_dates AS b ON b.item_id = a.item_id + 1
ORDER BY a.item_id
$$);

WITH east_dates AS (
    SELECT v.item_id, sum(v.quantity) AS total
    FROM inventory AS v
    WHERE v.stock_date IN (
        SELECT w.stock_date
        FROM inventory AS w
        WHERE w.warehouse = (SELECT min(warehouse) FROM inventory))
    GROUP BY v.item_id
)
SELECT a.item_id, a.total, b.item_id AS next_item, b.total AS next_total
FROM east_dates AS a
JOIN east_dates AS b ON b.item_id = a.item_id + 1
ORDER BY a.item_id;

-- A grouped scalar subquery in the HAVING of a subquery in FROM, which
-- the engine cannot prove one row: PostgreSQL computes it as an InitPlan
-- moved to the top of the plan, and the engine reads its value.
SELECT pg_temp.explain_text($$
SELECT g.channel, g.amount
FROM (SELECT channel, avg(amount) AS amount
      FROM sale
      GROUP BY channel
      HAVING avg(amount) >= (SELECT avg(amount)
                             FROM sale
                             WHERE channel = 'store'
                             GROUP BY channel)) AS g
JOIN customer AS c ON c.region = 'east'
ORDER BY g.channel
$$);

SELECT g.channel, g.amount
FROM (SELECT channel, avg(amount) AS amount
      FROM sale
      GROUP BY channel
      HAVING avg(amount) >= (SELECT avg(amount)
                             FROM sale
                             WHERE channel = 'store'
                             GROUP BY channel)) AS g
JOIN customer AS c ON c.region = 'east'
ORDER BY g.channel;

-- ============================================================================
-- Parallel pre-stages: multi-file vs. one-file CTEs, scalar subqueries.
-- ============================================================================

CREATE TABLE event (
    event_id integer,
    item_id integer,
    quantity integer
) USING iceberg;

-- Thirty-three separately written files form at least two source work groups.
\set ECHO none
SELECT format('INSERT INTO event VALUES (%s, %s, %s)',
              event_id, event_id % 4 + 1, event_id * 3)
FROM generate_series(1, 33) AS event_id
\gexec
\set ECHO all

SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_parallel_min_scan_rows = 0;
SET max_parallel_workers_per_gather = 2;

-- A CTE read twice in a parallel run writes bucketed runs to shared files in
-- its pre-stage before the main plan's tasks read them.
SELECT pg_temp.explain_text($$
WITH per_item AS MATERIALIZED (
    SELECT item_id, sum(quantity) AS quantity, count(*) AS events
    FROM event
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
    FROM event
    GROUP BY item_id
)
SELECT a.item_id, a.quantity, b.events
FROM per_item AS a
JOIN per_item AS b ON b.item_id = a.item_id
WHERE a.quantity > 100
ORDER BY a.item_id;

-- A HAVING scalar subquery over a CTE in a parallel run is a pre-stage of
-- its own after the CTE's: the workers compute it, the leader keeps its one
-- row, and the main plan's tasks receive the value. The bound 210.37500 is
-- placed at the sums' scale 1 on the workers.
SELECT pg_temp.explain_text($$
WITH per_item AS MATERIALIZED (
    SELECT item_id, sum(quantity * 0.5) AS value
    FROM event
    GROUP BY item_id
)
SELECT item_id, sum(quantity * 0.5) AS value
FROM event
GROUP BY item_id
HAVING sum(quantity * 0.5) > (SELECT avg(value) FROM per_item)
ORDER BY item_id
$$, analyze_plan => true, mask_local_memory => true);

WITH per_item AS MATERIALIZED (
    SELECT item_id, sum(quantity * 0.5) AS value
    FROM event
    GROUP BY item_id
)
SELECT item_id, sum(quantity * 0.5) AS value
FROM event
GROUP BY item_id
HAVING sum(quantity * 0.5) > (SELECT avg(value) FROM per_item)
ORDER BY item_id;

-- A CTE over a one-file table has no distributable stage: its pre-stage
-- runs as one worker task while the main plan's tasks share the 33 files.
SELECT pg_temp.explain_text($$
WITH priced AS MATERIALIZED (
    SELECT item_id, price FROM item WHERE price > 15
)
SELECT e.item_id, count(*) AS events, sum(e.quantity) AS quantity,
       max(p.price) AS price
FROM event AS e
JOIN priced AS p ON p.item_id = e.item_id
GROUP BY e.item_id
ORDER BY e.item_id
$$, analyze_plan => true, mask_local_memory => true);

WITH priced AS MATERIALIZED (
    SELECT item_id, price FROM item WHERE price > 15
)
SELECT e.item_id, count(*) AS events, sum(e.quantity) AS quantity,
       max(p.price) AS price
FROM event AS e
JOIN priced AS p ON p.item_id = e.item_id
GROUP BY e.item_id
ORDER BY e.item_id;

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET max_parallel_workers_per_gather;
RESET lagodb.query_offload_parallel_min_scan_rows;
RESET lagodb.customscan_mode;
RESET lagodb.query_offload_mode;
RESET search_path;
DROP FUNCTION pg_temp.explain_text(text, boolean, boolean, boolean, boolean, boolean);
DROP SCHEMA query_offload_ctes CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
