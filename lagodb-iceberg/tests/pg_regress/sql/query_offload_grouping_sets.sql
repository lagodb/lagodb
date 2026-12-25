--
-- QUERY_OFFLOAD_GROUPING_SETS
--
-- GROUPING SETS / ROLLUP / GROUPING(...) bitmasks, derived grouped subqueries,
-- keyless joins with NUMERIC rounding and ASCII upper/lower under C collation,
-- DISTINCT composed with grouping, grouping sets computed from each other, and
-- grouping sets aggregated in two stages (partial results by every key,
-- combined per set) for managed Iceberg query offload.
--
-- PostgreSQL 18 wraps pulled-up Vars under GROUPING SETS in PlaceHolderVars
-- (REPLACE_WRAP_ALL), keeping Left Semi in the region_sale IN subquery and
-- choosing Sort -> MixedAggregate for the C-collated ROLLUP decline; _1.out is
-- the PostgreSQL 15-17 output (Inner join and GroupAggregate -> Sort).
--
-- Scope vs. sibling regression suites:
--   * query_offload_grouping_sets.sql covers ROLLUP/GROUPING, derived grouped
--     subqueries, DISTINCT-over-grouping, grouping sets computed from each
--     other, and two-stage grouping sets on managed Iceberg tables.
--   * query_offload_windows.sql covers window aggregates, frames, and run
--     conditions.
--   * query_offload_setops.sql covers UNION/INTERSECT/EXCEPT.
--   * query_offload_ctes.sql covers CTEs, InitPlan handoff, mark joins, and
--     parallel CTE pre-stages.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA query_offload_grouping_sets;
SET search_path = query_offload_grouping_sets, public;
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

SET lagodb.query_offload_mode = 'force';

-- ============================================================================
-- Derived grouped subqueries, keyless cross joins, and text/date expressions.
-- ============================================================================

-- A query reading one grouped subquery: PostgreSQL pushes the outer WHERE
-- into the subquery's HAVING, and nothing joins or groups above it.
EXPLAIN (COSTS OFF)
SELECT *
FROM (
    SELECT warehouse, item_id,
           sum(CASE WHEN stock_date < DATE '2000-03-11'
                    THEN quantity ELSE 0 END) AS before_qty,
           sum(CASE WHEN stock_date >= DATE '2000-03-11'
                    THEN quantity ELSE 0 END) AS after_qty
    FROM inventory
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
    FROM inventory
    GROUP BY warehouse, item_id
) AS x
WHERE CASE WHEN before_qty > 0 THEN (after_qty * 1.000) / before_qty
           ELSE NULL END BETWEEN 2.000 / 3.000 AND 3.000 / 2.000
ORDER BY warehouse, item_id
LIMIT 100;

-- A grouped subquery's computed column is evaluated at the subquery's exit,
-- below the outer join: item 4 has no inventory and reads NULL, not the 0
-- that COALESCE gives item 3, whose quantities are all NULL.
EXPLAIN (COSTS OFF)
SELECT i.item_id, s.top
FROM item AS i
LEFT JOIN (
    SELECT item_id, coalesce(max(quantity), 0) AS top
    FROM inventory
    GROUP BY item_id
) AS s ON s.item_id = i.item_id
ORDER BY i.item_id;

SELECT i.item_id, s.top
FROM item AS i
LEFT JOIN (
    SELECT item_id, coalesce(max(quantity), 0) AS top
    FROM inventory
    GROUP BY item_id
) AS s ON s.item_id = i.item_id
ORDER BY i.item_id;

-- Keyless joins, NUMERIC rounding and casts, and text functions: the cross
-- join keeps every pair, round and the numeric typmod cast round half away
-- from zero, upper/lower map ASCII letters under a C collation, and
-- substring counts characters from 1.
EXPLAIN (COSTS OFF)
SELECT i.item_id, v.warehouse,
       round(i.price * 1.15, 1) AS rounded,
       (i.price / 3)::numeric(9, 3) AS typed,
       abs(i.price - 25.00) AS distance,
       round(i.price)::integer AS whole,
       concat(upper(v.warehouse), '/', lower(upper(v.warehouse))) AS label,
       substring(v.warehouse, 1, 2) AS prefix
FROM item AS i
CROSS JOIN inventory AS v
WHERE v.stock_date = DATE '2000-02-15' AND v.item_id = 1
ORDER BY i.item_id, v.warehouse;

SELECT i.item_id, v.warehouse,
       round(i.price * 1.15, 1) AS rounded,
       (i.price / 3)::numeric(9, 3) AS typed,
       abs(i.price - 25.00) AS distance,
       round(i.price)::integer AS whole,
       concat(upper(v.warehouse), '/', lower(upper(v.warehouse))) AS label,
       substring(v.warehouse, 1, 2) AS prefix
FROM item AS i
CROSS JOIN inventory AS v
WHERE v.stock_date = DATE '2000-02-15' AND v.item_id = 1
ORDER BY i.item_id, v.warehouse;

-- A join filter comparing one relation's date with another's date plus a
-- number of days: only the first east stock of items 1 and 2 has a west
-- stock more than 20 days later.
EXPLAIN (COSTS OFF)
SELECT e.item_id, e.stock_date AS east_date, w.stock_date AS west_date
FROM inventory AS e
JOIN inventory AS w ON w.item_id = e.item_id
WHERE e.warehouse = 'east' AND w.warehouse = 'west'
  AND w.stock_date > e.stock_date + 20
ORDER BY 1, 2, 3;

SELECT e.item_id, e.stock_date AS east_date, w.stock_date AS west_date
FROM inventory AS e
JOIN inventory AS w ON w.item_id = e.item_id
WHERE e.warehouse = 'east' AND w.warehouse = 'west'
  AND w.stock_date > e.stock_date + 20
ORDER BY 1, 2, 3;

-- text || text as grouping keys: a NULL operand gives NULL, as the CASE
-- without ELSE does for the rows of quantity 9 or less.
EXPLAIN (COSTS OFF)
SELECT i.warehouse || '/' || i.item_id::text AS place,
       i.warehouse || CASE WHEN i.quantity > 9 THEN ':high' END AS level,
       count(*) AS n
FROM inventory AS i
WHERE i.stock_date < DATE '2000-03-01'
GROUP BY 1, 2
ORDER BY 1, 2;

SELECT i.warehouse || '/' || i.item_id::text AS place,
       i.warehouse || CASE WHEN i.quantity > 9 THEN ':high' END AS level,
       count(*) AS n
FROM inventory AS i
WHERE i.stock_date < DATE '2000-03-01'
GROUP BY 1, 2
ORDER BY 1, 2;

-- ============================================================================
-- ROLLUP, GROUPING bitmasks, HAVING, and WindowAgg over ROLLUP.
-- ============================================================================

-- ROLLUP with GROUPING: each grouping set's rows, the keys outside the set
-- NULL, and GROUPING's bit set for each argument the set lacks.
EXPLAIN (COSTS OFF)
SELECT warehouse, item_id, sum(quantity) AS quantity,
       GROUPING(warehouse, item_id) AS level,
       GROUPING(item_id) AS item_level
FROM inventory
GROUP BY ROLLUP (warehouse, item_id)
ORDER BY level, warehouse, item_id;

SELECT warehouse, item_id, sum(quantity) AS quantity,
       GROUPING(warehouse, item_id) AS level,
       GROUPING(item_id) AS item_level
FROM inventory
GROUP BY ROLLUP (warehouse, item_id)
ORDER BY level, warehouse, item_id;

-- Over no rows, only the grand total's empty grouping set returns a row.
EXPLAIN (COSTS OFF)
SELECT warehouse, item_id, count(*) AS n, sum(quantity) AS quantity,
       GROUPING(warehouse, item_id) AS level
FROM inventory
WHERE quantity > 1000
GROUP BY ROLLUP (warehouse, item_id);

SELECT warehouse, item_id, count(*) AS n, sum(quantity) AS quantity,
       GROUPING(warehouse, item_id) AS level
FROM inventory
WHERE quantity > 1000
GROUP BY ROLLUP (warehouse, item_id);

-- A ROLLUP in a subquery in FROM, read with a value computed over GROUPING.
EXPLAIN (COSTS OFF)
SELECT *
FROM (
    SELECT CASE WHEN GROUPING(warehouse) = 0 THEN warehouse END AS place,
           count(*) AS n,
           max(quantity) AS top
    FROM inventory
    GROUP BY ROLLUP (warehouse)
) AS r
ORDER BY place;

SELECT *
FROM (
    SELECT CASE WHEN GROUPING(warehouse) = 0 THEN warehouse END AS place,
           count(*) AS n,
           max(quantity) AS top
    FROM inventory
    GROUP BY ROLLUP (warehouse)
) AS r
ORDER BY place;

-- HAVING above ROLLUP reads the keys each grouping set nulls: the grand
-- total passes by its NULL warehouse, the item groups by their sum.
EXPLAIN (COSTS OFF)
SELECT warehouse, item_id, sum(quantity) AS quantity
FROM inventory
GROUP BY ROLLUP (warehouse, item_id)
HAVING warehouse IS NULL OR sum(quantity) > 15
ORDER BY warehouse, item_id;

SELECT warehouse, item_id, sum(quantity) AS quantity
FROM inventory
GROUP BY ROLLUP (warehouse, item_id)
HAVING warehouse IS NULL OR sum(quantity) > 15
ORDER BY warehouse, item_id;

-- A window over ROLLUP partitioned by the grouping level and by a key each
-- grouping set nulls: each level ranks its own rows, the NULL sum of item 3
-- first. Uses explain_text to normalize PG18's named WindowAgg wording.
SELECT pg_temp.explain_text($$
SELECT warehouse, item_id, sum(quantity) AS quantity,
       GROUPING(warehouse) + GROUPING(item_id) AS level,
       rank() OVER (PARTITION BY GROUPING(warehouse) + GROUPING(item_id),
                    CASE WHEN GROUPING(item_id) = 0 THEN warehouse END
                    ORDER BY sum(quantity) DESC) AS rk
FROM inventory
GROUP BY ROLLUP (warehouse, item_id)
ORDER BY level DESC, warehouse, rk, item_id
$$);

SELECT warehouse, item_id, sum(quantity) AS quantity,
       GROUPING(warehouse) + GROUPING(item_id) AS level,
       rank() OVER (PARTITION BY GROUPING(warehouse) + GROUPING(item_id),
                    CASE WHEN GROUPING(item_id) = 0 THEN warehouse END
                    ORDER BY sum(quantity) DESC) AS rk
FROM inventory
GROUP BY ROLLUP (warehouse, item_id)
ORDER BY level DESC, warehouse, rk, item_id;

-- ============================================================================
-- DISTINCT composed with grouping and nested DISTINCT in FROM.
-- ============================================================================

-- DISTINCT over grouped rows: the warehouses by their distinct per-item counts.
EXPLAIN (COSTS OFF)
SELECT DISTINCT warehouse, count(*) AS stocked
FROM inventory
GROUP BY warehouse, item_id
ORDER BY warehouse, stocked;

SELECT DISTINCT warehouse, count(*) AS stocked
FROM inventory
GROUP BY warehouse, item_id
ORDER BY warehouse, stocked;

-- Nested DISTINCT in FROM: the distinct warehouses of the distinct
-- warehouse-item pairs.
EXPLAIN (COSTS OFF)
SELECT d.warehouse, count(*) AS pairs
FROM (SELECT DISTINCT p.warehouse, p.item_id
      FROM (SELECT DISTINCT warehouse, item_id, stock_date
            FROM inventory) AS p) AS d
GROUP BY d.warehouse
ORDER BY d.warehouse;

SELECT d.warehouse, count(*) AS pairs
FROM (SELECT DISTINCT p.warehouse, p.item_id
      FROM (SELECT DISTINCT warehouse, item_id, stock_date
            FROM inventory) AS p) AS d
GROUP BY d.warehouse
ORDER BY d.warehouse;

-- ============================================================================
-- Derived-subquery semi-join (PlaceHolderVar) under ROLLUP and nullable PHV.
-- ============================================================================

CREATE TABLE region_sale (
    state character(2) COLLATE "C",
    county varchar(16) COLLATE "C",
    profit numeric(7, 2)
) USING iceberg;

INSERT INTO region_sale VALUES
    ('CA', 'la',  100.00),
    ('CA', 'sf',   80.00),
    ('NY', 'nyc', 120.00),
    ('NY', NULL,   30.00),
    ('TX', 'aus',  10.00);

-- On PG16+, outer ROLLUP causes pull_up_simple_subquery (REPLACE_WRAP_ALL) to
-- wrap tmp.state in a no-op PlaceHolderVar with empty phnullingrels, which
-- direct column resolution unwraps for both subquery reads and the semi-join
-- key. On PG15 (wrap_non_vars), non-LATERAL direct Vars are not wrapped in a
-- PlaceHolderVar at all (while PG15 PHVs, which lack phnullingrels, remain
-- declined).
SELECT pg_temp.explain_text($$
SELECT state, county, sum(profit) AS total,
       GROUPING(state) + GROUPING(county) AS lvl,
       rank() OVER (
           PARTITION BY GROUPING(state) + GROUPING(county),
                        CASE WHEN GROUPING(county) = 0 THEN state END
           ORDER BY sum(profit) DESC
       ) AS rk
FROM region_sale
WHERE state IN (
    SELECT state
    FROM (
        SELECT state,
               rank() OVER (ORDER BY sum(profit) DESC) AS ranking
        FROM region_sale
        GROUP BY state
    ) AS tmp
    WHERE ranking <= 2
)
GROUP BY ROLLUP (state, county)
ORDER BY lvl DESC, state NULLS LAST, rk, county NULLS LAST
$$);

SELECT state, county, sum(profit) AS total,
       GROUPING(state) + GROUPING(county) AS lvl,
       rank() OVER (
           PARTITION BY GROUPING(state) + GROUPING(county),
                        CASE WHEN GROUPING(county) = 0 THEN state END
           ORDER BY sum(profit) DESC
       ) AS rk
FROM region_sale
WHERE state IN (
    SELECT state
    FROM (
        SELECT state,
               rank() OVER (ORDER BY sum(profit) DESC) AS ranking
        FROM region_sale
        GROUP BY state
    ) AS tmp
    WHERE ranking <= 2
)
GROUP BY ROLLUP (state, county)
ORDER BY lvl DESC, state NULLS LAST, rk, county NULLS LAST;

-- A non-strict expression pulled up from the nullable side of a LEFT JOIN under
-- ROLLUP carries a nullable PlaceHolderVar (non-empty phnullingrels) and must
-- NOT be stripped: unmatched rows (CA, TX) keep tag IS NULL, never 'none'.
SELECT pg_temp.explain_text($$
SELECT r.state, s.tag, sum(r.profit) AS total
FROM region_sale AS r
LEFT JOIN (
    SELECT state, coalesce(county, 'none') AS tag
    FROM region_sale
    WHERE profit > 110
) AS s ON s.state = r.state
GROUP BY ROLLUP (r.state, s.tag)
ORDER BY r.state NULLS LAST, s.tag NULLS LAST
$$);

SELECT r.state, s.tag, sum(r.profit) AS total
FROM region_sale AS r
LEFT JOIN (
    SELECT state, coalesce(county, 'none') AS tag
    FROM region_sale
    WHERE profit > 110
) AS s ON s.state = r.state
GROUP BY ROLLUP (r.state, s.tag)
ORDER BY r.state NULLS LAST, s.tag NULLS LAST;

DROP TABLE region_sale;

-- ============================================================================
-- Grouping sets in two stages over many rows per finest group.
-- ============================================================================

-- An average is not computed from finer averages. 400 rows in 8 (store, day)
-- groups: ROLLUP's three sets hash 1200 rows in one stage, and 400 + 3 * 8 in
-- two, so the engine first groups by both keys and then combines the partial
-- results per set. Store 2 has no ratio on day 4, so that group's count(ratio)
-- is 0 and its avg(ratio) NULL.
CREATE TABLE daily_sale (
    store_id integer,
    day integer,
    units integer,
    amount numeric(7, 2),
    ratio double precision
) USING iceberg;

INSERT INTO daily_sale
SELECT g % 2 + 1, (g / 2) % 4 + 1, g % 7, (g % 11) * 1.25,
       CASE WHEN g % 2 + 1 = 2 AND (g / 2) % 4 + 1 = 4 THEN NULL
            ELSE (g % 5) * 0.5 END
FROM generate_series(1, 400) AS g;

ANALYZE daily_sale;

EXPLAIN (COSTS OFF)
SELECT store_id, day, GROUPING(store_id, day) AS g, count(*) AS n,
       count(ratio) AS rated, sum(units) AS units, sum(amount) AS amount,
       min(amount) AS low, max(day) AS last_day, avg(units) AS avg_units,
       avg(ratio) AS avg_ratio
FROM daily_sale
GROUP BY ROLLUP (store_id, day)
ORDER BY store_id NULLS LAST, day NULLS LAST;

SELECT store_id, day, GROUPING(store_id, day) AS g, count(*) AS n,
       count(ratio) AS rated, sum(units) AS units, sum(amount) AS amount,
       min(amount) AS low, max(day) AS last_day, avg(units) AS avg_units,
       avg(ratio) AS avg_ratio
FROM daily_sale
GROUP BY ROLLUP (store_id, day)
ORDER BY store_id NULLS LAST, day NULLS LAST;

-- Each partial call of a split AVG evaluates its FILTER, so a volatile FILTER
-- keeps the single grouping-set aggregate.
EXPLAIN (COSTS OFF)
SELECT store_id, day, avg(units) FILTER (WHERE random() >= 0) AS avg_units
FROM daily_sale
GROUP BY ROLLUP (store_id, day)
ORDER BY store_id NULLS LAST, day NULLS LAST;

-- In serial execution the engine computes each of the two stages in one
-- aggregate over its input, without a partial and a final step of its own.
SELECT substring(ln FROM 'AggregateExec: mode=\w+') AS stage
FROM pg_temp.explain_text($$
SELECT store_id, avg(units) AS avg_units
FROM daily_sale
GROUP BY ROLLUP (store_id)
ORDER BY store_id NULLS LAST
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'AggregateExec: mode=';

-- ============================================================================
-- Grouping sets computed from each other: the engine groups the input by every
-- key, and each other set combines the groups of a finer one.
-- ============================================================================

-- CUBE over a key that is NULL in some rows: the group of rows without a ratio
-- stays apart from the rows of the sets without the key.
SELECT substring(ln FROM 'Details: (GroupingCascadeExec.*)') AS stage
FROM pg_temp.explain_text($$
SELECT store_id, day, ratio, GROUPING(store_id, day, ratio) AS g,
       count(*) AS n, sum(amount) AS amount
FROM daily_sale
WHERE day >= 3
GROUP BY CUBE (store_id, day, ratio)
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: GroupingCascadeExec';

SELECT store_id, day, ratio, GROUPING(store_id, day, ratio) AS g,
       count(*) AS n, sum(amount) AS amount
FROM daily_sale
WHERE day >= 3
GROUP BY CUBE (store_id, day, ratio)
ORDER BY g, store_id, day, ratio;

-- The finest set applies each aggregate's FILTER, once per input row. A group
-- whose rows all fail it counts 0 and has no minimum, sum or boolean result.
SELECT substring(ln FROM '\w+Exec: mode=\w+') AS stage
FROM pg_temp.explain_text($$
SELECT store_id, day, GROUPING(store_id, day) AS g,
       count(*) FILTER (WHERE day < 4) AS n,
       min(amount) FILTER (WHERE day < 4) AS low,
       sum(units) FILTER (WHERE day < 4) AS units,
       bool_and(units < 6) FILTER (WHERE day < 4) AS all_small,
       bool_or(units = 0) FILTER (WHERE day < 4) AS any_zero
FROM daily_sale
GROUP BY GROUPING SETS ((day), (store_id, day), ())
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Exec: mode=';

SELECT store_id, day, GROUPING(store_id, day) AS g,
       count(*) FILTER (WHERE day < 4) AS n,
       min(amount) FILTER (WHERE day < 4) AS low,
       sum(units) FILTER (WHERE day < 4) AS units,
       bool_and(units < 6) FILTER (WHERE day < 4) AS all_small,
       bool_or(units = 0) FILTER (WHERE day < 4) AS any_zero
FROM daily_sale
GROUP BY GROUPING SETS ((day), (store_id, day), ())
ORDER BY g, store_id, day;

-- Without a set of every key, the sets are not computed from each other: with
-- so few groups the engine takes the two stages above.
SELECT substring(ln FROM '\w+Exec: mode=\w+') AS stage
FROM pg_temp.explain_text($$
SELECT store_id, day, count(*) AS n
FROM daily_sale
GROUP BY GROUPING SETS ((store_id), (day))
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Exec: mode=';

-- The same holds with repeated sets, each of which returns its groups again.
-- The filter is no equality, because PostgreSQL before 18 takes a column equal to
-- a constant for sorted even where a grouping set makes it NULL.
SELECT substring(ln FROM '\w+Exec: mode=\w+') AS stage
FROM pg_temp.explain_text($$
SELECT store_id, day, count(*) AS n
FROM daily_sale
WHERE day < 2
GROUP BY GROUPING SETS ((store_id, day), (store_id), (store_id), ())
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Exec: mode=';

SELECT store_id, day, count(*) AS n
FROM daily_sale
WHERE day < 2
GROUP BY GROUPING SETS ((store_id, day), (store_id), (store_id), ())
ORDER BY store_id, day;

-- And for more than seven sets that would combine the groups of one set, which
-- would all be grouped at the same time. Here the ten sets of two keys would
-- read the set of every key.
SELECT substring(ln FROM '\w+Exec: mode=\w+') AS stage
FROM pg_temp.explain_text($$
SELECT store_id, day, units, amount, ratio, count(*) AS n
FROM daily_sale
GROUP BY GROUPING SETS ((store_id, day, units, amount, ratio),
                       (store_id, day), (store_id, units),
                       (store_id, amount), (store_id, ratio),
                       (day, units), (day, amount), (day, ratio),
                       (units, amount), (units, ratio), (amount, ratio))
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Exec: mode=';

DROP TABLE daily_sale;

-- sum(real) adds in float8 and rounds to real once (query offload semantics).
-- Its sums stay float8 from one grouping set to another. Every input and
-- partial sum here is exact in float8, so any order of addition gives the grand
-- total 0.75, while a partial sum rounded to real would lose the 0.75 to
-- 16777216 and give 0. PostgreSQL adds in float4, so its result depends on the
-- order of the rows.
CREATE TABLE real_sale (
    store_id integer,
    units real
) USING iceberg;

INSERT INTO real_sale
SELECT g % 2 + 1,
       CASE g WHEN 1 THEN -16777216 WHEN 2 THEN 16777216 WHEN 4 THEN 0.75
              ELSE 0 END
FROM generate_series(1, 400) AS g;

ANALYZE real_sale;

EXPLAIN (COSTS OFF)
SELECT store_id, sum(units) AS units
FROM real_sale
GROUP BY ROLLUP (store_id)
ORDER BY store_id NULLS LAST;

SELECT store_id, sum(units) AS units
FROM real_sale
GROUP BY ROLLUP (store_id)
ORDER BY store_id NULLS LAST;

-- Beside an average the grouping sets take two stages, and the partial sums
-- stay float8 between them too.
EXPLAIN (COSTS OFF)
SELECT store_id, sum(units) AS units, avg(store_id) AS avg_store
FROM real_sale
GROUP BY ROLLUP (store_id)
ORDER BY store_id NULLS LAST;

SELECT store_id, sum(units) AS units, avg(store_id) AS avg_store
FROM real_sale
GROUP BY ROLLUP (store_id)
ORDER BY store_id NULLS LAST;

DROP TABLE real_sale;

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET lagodb.query_offload_mode;
RESET search_path;
DROP FUNCTION pg_temp.explain_text(text, boolean, boolean, boolean, boolean, boolean);
DROP SCHEMA query_offload_grouping_sets CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
