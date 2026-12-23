--
-- QUERY_OFFLOAD_WINDOWS
--
-- Window aggregates, frames, running aggregates across batches, window run
-- conditions, bigint ranking functions (row_number, rank, dense_rank), limits
-- on a rank, ordering by NUMERIC aggregates, and DISTINCT over windows for
-- managed Iceberg query offload.
--
-- Scope vs. sibling regression suites:
--   * query_offload_windows.sql covers window functions, frames, run
--     conditions, limits on a rank, and DISTINCT-over-window on managed
--     Iceberg tables.
--   * query_offload_spill.sql covers rank limits against work_mem, and
--     query_offload_parallel.sql covers them and running aggregates in
--     workers.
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
-- Limits on a rank: only the rows that can pass are kept of each partition,
-- instead of sorting all of them.
-- ============================================================================

-- Five partitions of 80 rows, one of them NULL. Ten consecutive ids share a
-- score, two of them in each partition, and all rows share the round.
CREATE TABLE score (
    id integer,
    grp integer,
    score integer,
    round integer
) USING iceberg;
INSERT INTO score
SELECT g, NULLIF(g % 5, 0), g / 10, 1
FROM generate_series(1, 400) AS g;
ANALYZE score;

-- RANK keeps the peers of the last row within the limit: the third and fourth
-- row of a partition both rank third.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT grp, id, score, rk
FROM (SELECT *, rank() OVER (PARTITION BY grp ORDER BY score DESC) AS rk
      FROM score) AS ranked
WHERE rk <= 3
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: (PartitionedTopKExec|SortExec)';

SELECT grp, id, score, rk
FROM (SELECT *, rank() OVER (PARTITION BY grp ORDER BY score DESC) AS rk
      FROM score) AS ranked
WHERE rk <= 3
ORDER BY grp, id;

-- A row number limit with the other ranking functions of the same window: the
-- rows kept determine their values too.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT *
FROM (SELECT grp, score,
             row_number() OVER w AS position,
             rank() OVER w AS rk,
             dense_rank() OVER w AS drk
      FROM score
      WINDOW w AS (PARTITION BY grp ORDER BY score)) AS ranked
WHERE 4 > position
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: (PartitionedTopKExec|SortExec)';

SELECT *
FROM (SELECT grp, score,
             row_number() OVER w AS position,
             rank() OVER w AS rk,
             dense_rank() OVER w AS drk
      FROM score
      WINDOW w AS (PARTITION BY grp ORDER BY score)) AS ranked
WHERE 4 > position
ORDER BY grp, position;

-- The partition key is a grouping key of ROLLUP, whose number of values
-- PostgreSQL does not see through the subquery. A group's total ranks first and
-- two of its ids share the second rank. The grand total falls into the
-- partition of the NULL key, whose own total then ranks second.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT grp, id, total, rk
FROM (SELECT *, rank() OVER (PARTITION BY grp ORDER BY total DESC) AS rk
      FROM (SELECT grp, id, sum(score) AS total
            FROM score
            GROUP BY ROLLUP (grp, id)) AS totals) AS ranked
WHERE rk <= 2
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: (PartitionedTopKExec|SortExec)';

SELECT grp, id, total, rk
FROM (SELECT *, rank() OVER (PARTITION BY grp ORDER BY total DESC) AS rk
      FROM (SELECT grp, id, sum(score) AS total
            FROM score
            GROUP BY ROLLUP (grp, id)) AS totals) AS ranked
WHERE rk <= 2
ORDER BY grp, rk, id;

-- Limits that keep most rows, though PostgreSQL's estimate of the window's keys
-- says otherwise, leave the sort in place. PostgreSQL takes an aggregate
-- without arguments for one value, so the number of partitions is unknown.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT size, score
FROM (SELECT score, count(*) AS size,
             row_number() OVER (PARTITION BY count(*) ORDER BY score) AS position
      FROM score
      GROUP BY score) AS ranked
WHERE position <= 1
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: (PartitionedTopKExec|SortExec)';

-- The partition key comes first in ORDER BY too, and the key after it is the
-- same in all rows, so each partition is one group of peers.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT grp, id
FROM (SELECT grp, id, rank() OVER (PARTITION BY grp ORDER BY grp, round) AS rk
      FROM score) AS ranked
WHERE rk <= 1
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: (PartitionedTopKExec|SortExec)';

-- Windows that need every row: another function of the window reads rows after
-- the current one, and ordering by the partition key makes all rows peers.
SELECT grp, id, highest
FROM (SELECT grp, id,
             row_number() OVER (PARTITION BY grp ORDER BY id) AS position,
             max(id) OVER (PARTITION BY grp ORDER BY id
                           ROWS BETWEEN UNBOUNDED PRECEDING
                                    AND UNBOUNDED FOLLOWING) AS highest
      FROM score) AS ranked
WHERE position <= 1
ORDER BY grp;

SELECT grp, count(*)
FROM (SELECT grp, rank() OVER (PARTITION BY grp ORDER BY grp) AS rk
      FROM score) AS ranked
WHERE rk <= 1
GROUP BY grp
ORDER BY grp;
DROP TABLE score;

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
-- Running aggregates (ROWS UNBOUNDED PRECEDING) over batches of a few rows.
-- ============================================================================

-- Sensor 1 fills two batches, so sensor 2 starts with a batch; the NULL
-- sensor starts within one. Sensor 1's amounts start with a NULL and have
-- another in between, and sensor 2 has none.
CREATE TABLE reading (
    id integer,
    sensor integer,
    steps bigint,
    amount numeric(7, 2),
    level double precision
) USING iceberg;
INSERT INTO reading VALUES
    (1, 1, NULL, NULL, NULL),
    (2, 1, 9223372036854775807, 5.00, 0),
    (3, 1, NULL, NULL, '-0'),
    (4, 1, 1, -2.00, -1.5),
    (5, 2, NULL, NULL, NULL),
    (6, 2, NULL, NULL, 2.25),
    (7, 2, NULL, NULL, 'NaN'),
    (8, NULL, 10, 1.50, 1),
    (9, NULL, -3, 0.25, NULL),
    (10, NULL, NULL, NULL, 'NaN');
SET lagodb.query_batch_rows = 2;

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT sensor, id,
       count(*) OVER w AS n, count(amount) OVER w AS amounts,
       sum(steps) OVER w AS steps, sum(amount) OVER w AS total,
       min(amount) OVER w AS lowest, max(amount) OVER w AS highest
FROM reading
WINDOW w AS (PARTITION BY sensor ORDER BY id ROWS UNBOUNDED PRECEDING)
ORDER BY sensor, id
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: (RunningWindowExec|BoundedWindowAggExec)';

SELECT sensor, id,
       count(*) OVER w AS n, count(amount) OVER w AS amounts,
       sum(steps) OVER w AS steps, sum(amount) OVER w AS total,
       min(amount) OVER w AS lowest, max(amount) OVER w AS highest
FROM reading
WINDOW w AS (PARTITION BY sensor ORDER BY id ROWS UNBOUNDED PRECEDING)
ORDER BY sensor, id;

-- One partition of all rows. NaN is the highest level, and makes every later
-- sum NaN.
SELECT id, level,
       sum(level) OVER w AS total,
       min(level) OVER w AS lowest, max(level) OVER w AS highest
FROM reading
WINDOW w AS (ORDER BY id ROWS UNBOUNDED PRECEDING)
ORDER BY id;

-- A float key's partitions are those of equal bits: -0 ends the first batch
-- and 0 starts the next, while the NaNs and the NULLs span two batches each.
SELECT id, level, count(*) OVER (PARTITION BY level ORDER BY id
                                 ROWS UNBOUNDED PRECEDING) AS n
FROM reading
ORDER BY id;

-- In batches of four, -0 and 0 share the first batch and the NaNs the second.
SET lagodb.query_batch_rows = 4;
SELECT id, level, count(*) OVER (PARTITION BY level ORDER BY id
                                 ROWS UNBOUNDED PRECEDING) AS n
FROM reading
ORDER BY id;
SET lagodb.query_batch_rows = 2;

-- A running sum of a grouped level's sums, in the wider type of those.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT sensor, id / 2 AS pair, sum(amount) AS amount,
       sum(sum(amount)) OVER (PARTITION BY sensor ORDER BY id / 2
                              ROWS UNBOUNDED PRECEDING) AS total
FROM reading
GROUP BY sensor, id / 2
ORDER BY sensor, pair
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: (RunningWindowExec|BoundedWindowAggExec)';

SELECT sensor, id / 2 AS pair, sum(amount) AS amount,
       sum(sum(amount)) OVER (PARTITION BY sensor ORDER BY id / 2
                              ROWS UNBOUNDED PRECEDING) AS total
FROM reading
GROUP BY sensor, id / 2
ORDER BY sensor, pair;

-- PostgreSQL draws a value for each row once, in the window's order, so the
-- window stays there.
CREATE SEQUENCE reading_draw;
SELECT pg_temp.explain_text($$
SELECT id, sum(nextval('reading_draw')) OVER (ORDER BY id
                                              ROWS UNBOUNDED PRECEDING) AS drawn
FROM reading
ORDER BY id
$$);

SELECT id, sum(nextval('reading_draw')) OVER (ORDER BY id
                                              ROWS UNBOUNDED PRECEDING) AS drawn
FROM reading
ORDER BY id;
DROP SEQUENCE reading_draw;

-- An average in the same window leaves all of it to DataFusion's operator.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT sensor, id, sum(amount) OVER w AS total, avg(amount) OVER w AS average
FROM reading
WINDOW w AS (PARTITION BY sensor ORDER BY id ROWS UNBOUNDED PRECEDING)
ORDER BY sensor, id
$$, analyze_plan => true, verbose_plan => true) AS ln
WHERE ln ~ 'Details: (RunningWindowExec|BoundedWindowAggExec)';
DROP TABLE reading;

-- A sum(numeric) that leaves 128 bits in the second batch, by the sum of the
-- first, raises as the plain aggregate does.
CREATE TABLE wide_reading (id integer, value numeric(38, 0)) USING iceberg;
INSERT INTO wide_reading VALUES
    (1, 90000000000000000000000000000000000000),
    (2, 1),
    (3, 90000000000000000000000000000000000000);
SELECT id, sum(value) OVER (ORDER BY id ROWS UNBOUNDED PRECEDING) AS total
FROM wide_reading
ORDER BY id;
DROP TABLE wide_reading;
RESET lagodb.query_batch_rows;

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
