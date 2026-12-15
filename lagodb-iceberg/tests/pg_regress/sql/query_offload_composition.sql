--
-- QUERY_OFFLOAD_COMPOSITION
--
-- Cross-operator query offload coverage for managed Iceberg tables:
-- multi-operator join + aggregate + ORDER BY/LIMIT composition, ORDER BY keys
-- the engine computes or compares without trailing blanks, OFFSET over a
-- volatile target, semi/anti and NOT IN aggregates, self joins, non-equi
-- joins, derived varchar join keys, character(n)/name key semantics, and
-- resjunk projection boundaries.
--
-- Scope vs. sibling regression suites:
--   * query_offload_composition.sql covers cross-operator composition,
--     ORDER BY/LIMIT over joins and aggregates, self/multi-way/non-equi join
--     aggregates, character(n)/name keys and ordering, and resjunk projection
--     boundaries on managed Iceberg tables.
--   * query_offload_joins.sql covers join types, key representations,
--     correlated scalar subqueries, grouped FROM subqueries, and physical join
--     normalization.
--   * query_offload_aggregates.sql, query_offload_distinct.sql, and
--     query_offload_expressions.sql cover single-stage aggregates, DISTINCT,
--     and scalar expression pushdown.
--   * query_offload_grouping_sets.sql, query_offload_windows.sql,
--     query_offload_setops.sql, and query_offload_ctes.sql cover upper-stage
--     and multi-level query shapes.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA query_offload_composition;
SET search_path = query_offload_composition, public;

SET lagodb.query_batch_rows = 2;
SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_mode = 'force';

CREATE TABLE comp_left (
    id integer,
    key integer,
    measure integer
) USING iceberg;

CREATE TABLE comp_right (
    id integer,
    key integer,
    measure integer,
    label text
) USING iceberg;

CREATE TABLE comp_aux (
    key integer,
    label text,
    label_varchar varchar(8),
    label_c text COLLATE "C",
    label_varchar_c varchar(8) COLLATE "C",
    label_bpchar character(8),
    label_name name
) USING iceberg;

CREATE TABLE comp_empty (
    key integer,
    measure integer
) USING iceberg;

CREATE TABLE comp_ratio (
    id integer,
    q numeric(10, 4),
    p numeric(30, 20)
) USING iceberg;

CREATE TABLE comp_close (
    id integer,
    p numeric(18, 16)
) USING iceberg;

INSERT INTO comp_left VALUES
    (1, 1, 10),
    (2, 2, 20),
    (3, 2, NULL),
    (4, 3, 40),
    (5, NULL, 50),
    (6, 6, 60);

INSERT INTO comp_right VALUES
    (101, 1, 100, 'r1'),
    (102, 2, 200, 'r2a'),
    (103, 2, 300, 'r2b'),
    (104, 4, 400, 'r4'),
    (105, NULL, 500, 'rnull');

INSERT INTO comp_aux VALUES
    (1, 'shared', 'shared', 'shared', 'shared', 'shared', 'shared'),
    (2, 'shared', 'shared', 'shared', 'shared', 'shared ', 'shared '),
    (4, 'four', 'four', 'four', 'four', 'four', 'four');

INSERT INTO comp_ratio VALUES
    (1, 3.3333, 0.33333333333333331483),
    (2, 6.6666, NULL),
    (3, 20.0000, NULL);

INSERT INTO comp_close VALUES
    (1, 3.5000000000000000),
    (2, 3.5000000000000001);

-- ============================================================================
-- Join-to-aggregate composition: fanout, empty inputs, and outer joins.
-- ============================================================================

-- Duplicate fanout, NULL aggregate input, FILTER, and HAVING in one fragment.
EXPLAIN (COSTS OFF)
SELECT l.key,
       count(*) AS joined_rows,
       count(l.measure) AS nonnull_left,
       min(l.measure) AS min_left,
       max(r.measure) AS max_right,
       sum(l.measure) AS sum_left,
       avg(r.measure)::numeric(20, 2) AS avg_right,
       count(*) FILTER (WHERE r.measure >= 300) AS large_right
FROM comp_left AS l
JOIN comp_right AS r USING (key)
GROUP BY l.key
HAVING count(*) >= 2
ORDER BY l.key;

SELECT l.key,
       count(*) AS joined_rows,
       count(l.measure) AS nonnull_left,
       min(l.measure) AS min_left,
       max(r.measure) AS max_right,
       sum(l.measure) AS sum_left,
       avg(r.measure)::numeric(20, 2) AS avg_right,
       count(*) FILTER (WHERE r.measure >= 300) AS large_right
FROM comp_left AS l
JOIN comp_right AS r USING (key)
GROUP BY l.key
HAVING count(*) >= 2
ORDER BY l.key;

-- Scalar aggregate over an empty join input preserves COUNT versus nullable
-- aggregate semantics.
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows,
       count(e.measure) AS values,
       min(e.measure) AS minimum,
       sum(e.measure) AS total
FROM comp_left AS l
JOIN comp_empty AS e USING (key);

SELECT count(*) AS rows,
       count(e.measure) AS values,
       min(e.measure) AS minimum,
       sum(e.measure) AS total
FROM comp_left AS l
JOIN comp_empty AS e USING (key);

-- Outer-join null extension must distinguish joined rows from right values.
EXPLAIN (COSTS OFF)
SELECT l.key, count(*) AS rows, count(r.id) AS matched_right
FROM comp_left AS l
LEFT JOIN comp_right AS r
  ON l.key = r.key AND r.measure >= 200
WHERE r.id IS NULL OR l.id <> 2
GROUP BY l.key
ORDER BY l.key NULLS LAST;

SELECT l.key, count(*) AS rows, count(r.id) AS matched_right
FROM comp_left AS l
LEFT JOIN comp_right AS r
  ON l.key = r.key AND r.measure >= 200
WHERE r.id IS NULL OR l.id <> 2
GROUP BY l.key
ORDER BY l.key NULLS LAST;

-- ============================================================================
-- Semi joins, anti joins, and NOT IN consumed by aggregates.
-- ============================================================================

-- Semi and anti joins remain inside the fragment when consumed by an
-- aggregate. Duplicate and NULL keys on the inner side must not multiply or
-- suppress outer rows beyond PostgreSQL's EXISTS/NOT EXISTS semantics.
EXPLAIN (COSTS OFF)
SELECT count(*) AS matching_left, sum(l.measure) AS matching_total
FROM comp_left AS l
WHERE EXISTS (
    SELECT 1
    FROM comp_right AS r
    WHERE r.key = l.key
);

SELECT count(*) AS matching_left, sum(l.measure) AS matching_total
FROM comp_left AS l
WHERE EXISTS (
    SELECT 1
    FROM comp_right AS r
    WHERE r.key = l.key
);

EXPLAIN (COSTS OFF)
SELECT count(*) AS missing_left, sum(l.measure) AS missing_total
FROM comp_left AS l
WHERE NOT EXISTS (
    SELECT 1
    FROM comp_right AS r
    WHERE r.key = l.key
);

SELECT count(*) AS missing_left, sum(l.measure) AS missing_total
FROM comp_left AS l
WHERE NOT EXISTS (
    SELECT 1
    FROM comp_right AS r
    WHERE r.key = l.key
);

-- NOT IN needs both controls missing from the join-only fixture: an inner
-- relation containing no NULLs and an empty inner relation.
EXPLAIN (COSTS OFF)
SELECT count(*) AS not_in_nonnull
FROM comp_left AS l
WHERE l.key NOT IN (
    SELECT a.key FROM comp_aux AS a
);

SELECT count(*) AS not_in_nonnull
FROM comp_left AS l
WHERE l.key NOT IN (
    SELECT a.key FROM comp_aux AS a
);

EXPLAIN (COSTS OFF)
SELECT count(*) AS not_in_empty
FROM comp_left AS l
WHERE l.key NOT IN (
    SELECT e.key FROM comp_empty AS e
);

SELECT count(*) AS not_in_empty
FROM comp_left AS l
WHERE l.key NOT IN (
    SELECT e.key FROM comp_empty AS e
);

-- ============================================================================
-- Self joins, multi-way joins, non-equi joins, and derived-output keys.
-- ============================================================================

-- A self join proves that source identity is query-local rather than keyed by
-- relation OID or display name.
EXPLAIN (COSTS OFF)
SELECT a.key, count(*) AS pairs, sum(b.measure) AS peer_total
FROM comp_left AS a
JOIN comp_left AS b
  ON a.key = b.key AND a.id < b.id
GROUP BY a.key
ORDER BY a.key;

SELECT a.key, count(*) AS pairs, sum(b.measure) AS peer_total
FROM comp_left AS a
JOIN comp_left AS b
  ON a.key = b.key AND a.id < b.id
GROUP BY a.key
ORDER BY a.key;

-- A three-source tree protects recursive join-to-aggregate composition.
-- Default deterministic-collation keys cover equality; their C-collation
-- twins independently make the requested ordering byte-compatible.
EXPLAIN (COSTS OFF)
SELECT a.label,
       a.label_varchar,
       a.label_c,
       a.label_varchar_c,
       count(*) AS rows,
       sum(r.measure) AS total
FROM comp_left AS l
JOIN comp_right AS r USING (key)
JOIN comp_aux AS a USING (key)
GROUP BY a.label_c, a.label_varchar_c,
         a.label, a.label_varchar
ORDER BY a.label_c, a.label_varchar_c;

SELECT a.label,
       a.label_varchar,
       a.label_c,
       a.label_varchar_c,
       count(*) AS rows,
       sum(r.measure) AS total
FROM comp_left AS l
JOIN comp_right AS r USING (key)
JOIN comp_aux AS a USING (key)
GROUP BY a.label_c, a.label_varchar_c,
         a.label, a.label_varchar
ORDER BY a.label_c, a.label_varchar_c;

-- A non-equi join and its aggregate offload as one fragment, the join
-- comparing every pair of rows, never as a partial query-offload fragment.
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM comp_left AS l
JOIN comp_right AS r ON l.key < r.key;

SELECT count(*)
FROM comp_left AS l
JOIN comp_right AS r ON l.key < r.key;

-- A LEFT JOIN whose sole key is a varchar derived output relabeled by
-- PostgreSQL to text for texteq offloads with a hash JoinKey.
EXPLAIN (COSTS OFF)
SELECT l.name, l.left_rows, r.right_sum
FROM (
    SELECT label_varchar_c AS name, count(*) AS left_rows
    FROM comp_aux
    GROUP BY label_varchar_c
) AS l
LEFT JOIN (
    SELECT label_varchar_c AS name, sum(key) AS right_sum
    FROM comp_aux
    WHERE key <= 2
    GROUP BY label_varchar_c
) AS r ON l.name = r.name
ORDER BY l.name;

SELECT l.name, l.left_rows, r.right_sum
FROM (
    SELECT label_varchar_c AS name, count(*) AS left_rows
    FROM comp_aux
    GROUP BY label_varchar_c
) AS l
LEFT JOIN (
    SELECT label_varchar_c AS name, sum(key) AS right_sum
    FROM comp_aux
    WHERE key <= 2
    GROUP BY label_varchar_c
) AS r ON l.name = r.name
ORDER BY l.name;

-- ============================================================================
-- character(n) and name keys, padded constants, casts, octet_length, and
-- ORDER BY.
-- ============================================================================

-- A declared character(n) column stores values padded to its width, so
-- bpchar equality is byte equality: 'shared' and 'shared ' form one group,
-- and a constant is padded to the width before it is compared.
EXPLAIN (COSTS OFF)
SELECT a.label_bpchar, count(*) AS rows
FROM comp_left AS l
JOIN comp_right AS r USING (key)
JOIN comp_aux AS a USING (key)
GROUP BY a.label_bpchar;

SELECT a.label_bpchar, count(*) AS rows
FROM comp_left AS l
JOIN comp_right AS r USING (key)
JOIN comp_aux AS a USING (key)
GROUP BY a.label_bpchar;

EXPLAIN (COSTS OFF)
SELECT count(*) AS rows
FROM comp_aux
WHERE label_bpchar = 'shared';

SELECT count(*) AS rows
FROM comp_aux
WHERE label_bpchar = 'shared';

-- A constant wider than the column folds: no stored value equals it.
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows
FROM comp_aux
WHERE label_bpchar = 'shared-and-more';

SELECT count(*) AS rows
FROM comp_aux
WHERE label_bpchar = 'shared-and-more';

-- A computed character(n) value keeps the width its typmod proves, and a
-- folded <> stays UNKNOWN for a NULL operand.
CREATE TABLE comp_bpchar (
    code character(4),
    alt character(4),
    raw bpchar,
    accent character(4)
) USING iceberg;

INSERT INTO comp_bpchar VALUES
    ('ab', NULL, 'a', 'é'),
    (NULL, 'ab  ', 'a ', NULL);

EXPLAIN (COSTS OFF)
SELECT coalesce(code, alt) AS code_or_alt, count(*) AS rows
FROM comp_bpchar
GROUP BY 1;

SELECT coalesce(code, alt) AS code_or_alt, count(*) AS rows
FROM comp_bpchar
GROUP BY 1;

EXPLAIN (COSTS OFF)
SELECT count(*) FILTER (WHERE (code <> 'abcdef') IS UNKNOWN) AS unknown_rows
FROM comp_bpchar;

SELECT count(*) FILTER (WHERE (code <> 'abcdef') IS UNKNOWN) AS unknown_rows
FROM comp_bpchar;

-- The bpchar-to-text cast strips trailing blanks, so the unconstrained
-- bpchar values 'a' and 'a ' form one text group.
EXPLAIN (COSTS OFF)
SELECT raw::text AS raw_text, count(*) AS rows
FROM comp_bpchar
GROUP BY 1;

SELECT raw::text AS raw_text, count(*) AS rows
FROM comp_bpchar
GROUP BY 1;

-- A constant IN list arrives as one array; an element wider than the
-- column equals no stored value and is dropped.
EXPLAIN (COSTS OFF)
SELECT count(*) FILTER (WHERE code IN ('ab', 'abcdef')) AS in_rows
FROM comp_bpchar;

SELECT count(*) FILTER (WHERE code IN ('ab', 'abcdef')) AS in_rows
FROM comp_bpchar;

-- octet_length counts the uncompressed payload bytes: character(4) keeps
-- its padding, so 'ab' has 4 bytes and 'é' has 5, and unconstrained bpchar
-- keeps the blanks it was given.
EXPLAIN (COSTS OFF)
SELECT octet_length(raw) AS raw_bytes, sum(octet_length(code)) AS code_bytes,
       sum(octet_length(accent)) AS accent_bytes
FROM comp_bpchar
GROUP BY 1
ORDER BY 1;

SELECT octet_length(raw) AS raw_bytes, sum(octet_length(code)) AS code_bytes,
       sum(octet_length(accent)) AS accent_bytes
FROM comp_bpchar
GROUP BY 1
ORDER BY 1;

-- Keys of one character(n) width hash their padded bytes, so 'ab' and
-- 'ab  ' join as bpchareq matches them.
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows
FROM comp_bpchar AS l
JOIN comp_bpchar AS r ON l.code = r.alt;

SELECT count(*) AS rows
FROM comp_bpchar AS l
JOIN comp_bpchar AS r ON l.code = r.alt;

DROP TABLE comp_bpchar;

-- ORDER BY compares character(n) values without their trailing blanks
-- (bpcharcmp), so 'ab' sorts before E'ab\t' although its padded bytes sort
-- after it. A C-collated key orders by its default operator family; ~<~
-- (bpchar_pattern_ops) compares bytes under any collation.
CREATE TABLE comp_bpchar_order (
    code character(4) COLLATE "C",
    label character(4)
) USING iceberg;

INSERT INTO comp_bpchar_order VALUES
    ('ab', 'ab'),
    (E'ab\t', E'ab\t'),
    ('a', 'a'),
    (NULL, NULL);

EXPLAIN (COSTS OFF)
SELECT replace(code::text, E'\t', '\t') AS code, count(*) AS rows
FROM comp_bpchar_order
GROUP BY comp_bpchar_order.code
ORDER BY comp_bpchar_order.code;

SELECT replace(code::text, E'\t', '\t') AS code, count(*) AS rows
FROM comp_bpchar_order
GROUP BY comp_bpchar_order.code
ORDER BY comp_bpchar_order.code;

EXPLAIN (COSTS OFF)
SELECT replace(label::text, E'\t', '\t') AS label, count(*) AS rows
FROM comp_bpchar_order
GROUP BY comp_bpchar_order.label
ORDER BY comp_bpchar_order.label USING ~<~;

SELECT replace(label::text, E'\t', '\t') AS label, count(*) AS rows
FROM comp_bpchar_order
GROUP BY comp_bpchar_order.label
ORDER BY comp_bpchar_order.label USING ~<~;

DROP TABLE comp_bpchar_order;

-- text and varchar values relabel to character(n) without a function, and
-- PostgreSQL compares a sort key by the operators of its pathkey's type,
-- not the value's: label::bpchar orders 'a ' with 'a', before E'a\t', and
-- label then orders 'a' before 'a '. The engine sorts the column's one
-- value both ways.
CREATE TABLE comp_text_order (
    id integer,
    label text COLLATE "C",
    label_varchar varchar(4) COLLATE "C"
) USING iceberg;

INSERT INTO comp_text_order VALUES
    (1, 'a ', 'a '),
    (1, E'a\t', E'a\t'),
    (1, 'a', 'a');

EXPLAIN (COSTS OFF)
SELECT replace(t.label, E'\t', '\t') AS label
FROM comp_text_order AS t
JOIN comp_left AS l ON l.id = t.id
ORDER BY t.label::bpchar, t.label;

SELECT replace(t.label, E'\t', '\t') AS label
FROM comp_text_order AS t
JOIN comp_left AS l ON l.id = t.id
ORDER BY t.label::bpchar, t.label;

EXPLAIN (COSTS OFF)
SELECT replace(t.label_varchar, E'\t', '\t') AS label
FROM comp_text_order AS t
JOIN comp_left AS l ON l.id = t.id
ORDER BY t.label_varchar::bpchar DESC, t.label_varchar;

SELECT replace(t.label_varchar, E'\t', '\t') AS label
FROM comp_text_order AS t
JOIN comp_left AS l ON l.id = t.id
ORDER BY t.label_varchar::bpchar DESC, t.label_varchar;

DROP TABLE comp_text_order;

-- NAME equality and hashing (nameeq, hashname) see the bytes before the
-- terminating NUL. Unlike character(n), trailing blanks stay significant.
EXPLAIN (COSTS OFF)
SELECT a.label_name, count(*) AS rows
FROM comp_left AS l
JOIN comp_right AS r USING (key)
JOIN comp_aux AS a USING (key)
GROUP BY a.label_name;

SELECT a.label_name, length(a.label_name) AS label_length, count(*) AS rows
FROM comp_left AS l
JOIN comp_right AS r USING (key)
JOIN comp_aux AS a USING (key)
GROUP BY a.label_name
ORDER BY rows;

-- ============================================================================
-- DISTINCT/ordered aggregates, ordered engine paths, and COLLATE keys.
-- ============================================================================

-- DISTINCT aggregate followed by ORDER BY and LIMIT/OFFSET.
EXPLAIN (COSTS OFF)
SELECT l.key,
       count(DISTINCT r.measure) AS distinct_values,
       max(r.measure) AS maximum,
       string_agg(r.label, ',' ORDER BY r.id) AS ordered_labels
FROM comp_left AS l
JOIN comp_right AS r USING (key)
WHERE l.id >= 1
GROUP BY l.key
ORDER BY maximum DESC, l.key
LIMIT 1 OFFSET 1;

SELECT l.key,
       count(DISTINCT r.measure) AS distinct_values,
       max(r.measure) AS maximum,
       string_agg(r.label, ',' ORDER BY r.id) AS ordered_labels
FROM comp_left AS l
JOIN comp_right AS r USING (key)
WHERE l.id >= 1
GROUP BY l.key
ORDER BY maximum DESC, l.key
LIMIT 1 OFFSET 1;

-- The join's CustomScan also offers its rows sorted by the ORDER BY, so
-- PostgreSQL needs no Sort and the LIMIT joins the engine plan. r.key is
-- redundant after l.key in PostgreSQL's canonical pathkeys, and the engine
-- computes the sum key, which the output column reads.
EXPLAIN (COSTS OFF)
SELECT l.id, r.id AS right_id, l.measure + r.measure AS total
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY l.key, r.key DESC, total DESC NULLS LAST, l.id, r.id
LIMIT 4;

SELECT l.id, r.id AS right_id, l.measure + r.measure AS total
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY l.key, r.key DESC, total DESC NULLS LAST, l.id, r.id
LIMIT 4;

-- The ordered path declares the relation's target, so PostgreSQL charges
-- its projection as it charges the unordered one's, whatever order the
-- keys come in.
EXPLAIN (COSTS OFF)
SELECT l.id + 1 AS a, r.id + 1 AS b,
       (l.measure + r.measure) + (l.id + r.id) + 1 AS c
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY c, a, b
LIMIT 1;

SELECT l.id + 1 AS a, r.id + 1 AS b,
       (l.measure + r.measure) + (l.id + r.id) + 1 AS c
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY c, a, b
LIMIT 1;

-- COLLATE only relabels the column: the engine sorts the column it already
-- emits, under the collation the ORDER BY gives it.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT l.id
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY r.label COLLATE "C" DESC, l.id;

SELECT l.id
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY r.label COLLATE "C" DESC, l.id;

-- Entries that differ only in their collation are each computed by the
-- engine, which sorts k2 under its own collation; the output reads the slots
-- the sort orders.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT (CASE WHEN l.id % 2 = 0 THEN 'even' ELSE 'odd' END)
           COLLATE "POSIX" AS k1,
       (CASE WHEN l.id % 2 = 0 THEN 'even' ELSE 'odd' END) COLLATE "C" AS k2,
       l.id
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY k2, l.id;

SELECT (CASE WHEN l.id % 2 = 0 THEN 'even' ELSE 'odd' END)
           COLLATE "POSIX" AS k1,
       (CASE WHEN l.id % 2 = 0 THEN 'even' ELSE 'odd' END) COLLATE "C" AS k2,
       l.id
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY k2, l.id;

-- The engine computes every output entry, the total that orders the groups
-- among them, which PostgreSQL's projection reads whole: sum(r.measure),
-- read only inside the total, is no slot of its own.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT l.key, sum(l.measure) AS left_total,
       sum(l.measure) + sum(r.measure) AS total
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
GROUP BY l.key
ORDER BY total, l.key;

SELECT l.key, sum(l.measure) AS left_total,
       sum(l.measure) + sum(r.measure) AS total
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
GROUP BY l.key
ORDER BY total, l.key;

-- A grouping key under COLLATE orders by the stage output it already is.
EXPLAIN (COSTS OFF)
SELECT r.label COLLATE "C" AS label_c, count(*) AS n
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
GROUP BY r.label COLLATE "C"
ORDER BY label_c DESC;

SELECT r.label COLLATE "C" AS label_c, count(*) AS n
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
GROUP BY r.label COLLATE "C"
ORDER BY label_c DESC;

-- Grouping keys that differ only in their collation order each grouping set
-- by its own output. PostgreSQL's own Sort reads the first output whose
-- expression matches beneath the COLLATE, here c, also for p.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT label COLLATE "C" AS c, label COLLATE "POSIX" AS p, count(*) AS n
FROM comp_aux
GROUP BY GROUPING SETS ((1), (2))
ORDER BY c NULLS FIRST, p DESC, n
LIMIT 1;

SELECT label COLLATE "C" AS c, label COLLATE "POSIX" AS p, count(*) AS n
FROM comp_aux
GROUP BY GROUPING SETS ((1), (2))
ORDER BY c NULLS FIRST, p DESC, n
LIMIT 1;

-- ============================================================================
-- Projection boundary (E/P), Float64 NUMERIC outputs, and equivalence-class
-- guards.
-- ============================================================================

-- One evaluator per projection: hit and miss evaluate the same truncated
-- NUMERIC quotient in the engine, so exactly one is 1 on each non-NULL row.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT l.id,
       CASE WHEN l.measure::numeric / 3 = 3.3333 THEN 1 ELSE 0 END AS hit,
       CASE WHEN l.measure::numeric / 3 <> 3.3333 THEN 1 ELSE 0 END AS miss
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY hit DESC, l.id;

SELECT l.id,
       CASE WHEN l.measure::numeric / 3 = 3.3333 THEN 1 ELSE 0 END AS hit,
       CASE WHEN l.measure::numeric / 3 <> 3.3333 THEN 1 ELSE 0 END AS miss
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY hit DESC, l.id;

-- The engine evaluates a CASE branch only for the rows that reach it.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT l.id,
       CASE WHEN l.measure = 10 THEN NULL ELSE 100 / (l.measure - 10) END AS share
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY share NULLS FIRST, l.id;

SELECT l.id,
       CASE WHEN l.measure = 10 THEN NULL ELSE 100 / (l.measure - 10) END AS share
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY share NULLS FIRST, l.id;

-- An output only PostgreSQL's fallback evaluates leaves the projection to
-- PostgreSQL; keys over columns still order the engine's output.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT l.id, quote_ident(r.label) AS quoted
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY l.id, r.id;

SELECT l.id, quote_ident(r.label) AS quoted
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY l.id, r.id;

-- The engine computes every output entry, here a NUMERIC division over
-- aggregates that orders the result, and sorts the slot the output reads.
-- The label has the database's collation, but its key compares under the
-- COLLATE "C" the ORDER BY gives it, which the engine orders by bytes.
EXPLAIN (COSTS OFF)
SELECT r.label,
       (sum(r.measure)::numeric / sum(l.measure))::numeric(10, 2) AS ratio
FROM comp_left AS l
JOIN comp_right AS r USING (key)
GROUP BY r.label
ORDER BY ratio DESC, r.label COLLATE "C";

SELECT r.label,
       (sum(r.measure)::numeric / sum(l.measure))::numeric(10, 2) AS ratio
FROM comp_left AS l
JOIN comp_right AS r USING (key)
GROUP BY r.label
ORDER BY ratio DESC, r.label COLLATE "C";

-- An integer average has no fixed decimal type to order by, so there is no
-- ordered path: PostgreSQL sorts the unordered one.
EXPLAIN (COSTS OFF)
SELECT l.key, avg(l.measure)::numeric(10, 2) AS mean
FROM comp_left AS l
GROUP BY l.key
ORDER BY avg(l.measure), l.key;

SELECT l.key, avg(l.measure)::numeric(10, 2) AS mean
FROM comp_left AS l
GROUP BY l.key
ORDER BY avg(l.measure), l.key;

-- Float64 NUMERIC outputs use shortest round-trip text so values separated by
-- the engine's DISTINCT or GROUP BY remain distinct after NUMERIC conversion.
EXPLAIN (COSTS OFF)
SELECT DISTINCT s.m
FROM (SELECT id, avg(id) + 10000000000000000::numeric AS m
      FROM comp_left GROUP BY id) AS s
ORDER BY s.m;

SELECT DISTINCT s.m
FROM (SELECT id, avg(id) + 10000000000000000::numeric AS m
      FROM comp_left GROUP BY id) AS s
ORDER BY s.m;

EXPLAIN (COSTS OFF)
SELECT s.m, count(*) AS n
FROM (SELECT id, avg(id) + 10000000000000000::numeric AS m
      FROM comp_left GROUP BY id) AS s
GROUP BY s.m
ORDER BY s.m;

SELECT s.m, count(*) AS n
FROM (SELECT id, avg(id) + 10000000000000000::numeric AS m
      FROM comp_left GROUP BY id) AS s
GROUP BY s.m
ORDER BY s.m;

-- A Float64 inequality in JOIN ON and a Float64 equality in the output list
-- form no equivalence class: the join offloads.
EXPLAIN (COSTS OFF)
SELECT a.id, a.p, a.p = s.m AS matched
FROM comp_close AS a
JOIN (SELECT avg(id) AS m FROM comp_left) AS s ON a.p <= s.m
WHERE a.p = 3.5
ORDER BY a.p, a.id;

SELECT a.id, a.p, a.p = s.m AS matched
FROM comp_close AS a
JOIN (SELECT avg(id) AS m FROM comp_left) AS s ON a.p <= s.m
WHERE a.p = 3.5
ORDER BY a.p, a.id;

-- Equivalence-class guards (negative boundary): a top-level WHERE, JOIN ON,
-- or nested HAVING equality over a divergent expression declines offload so
-- PostgreSQL's derived clauses and sort-key elimination stay sound.

-- Decimal division in JOIN ON.
EXPLAIN (COSTS OFF)
SELECT l.id, c.q, l.measure::numeric / 3 AS quotient
FROM comp_left AS l
JOIN comp_ratio AS c ON l.measure::numeric / 3 = c.q
ORDER BY quotient, l.id;

SELECT l.id, c.q, l.measure::numeric / 3 AS quotient
FROM comp_left AS l
JOIN comp_ratio AS c ON l.measure::numeric / 3 = c.q
ORDER BY quotient, l.id;

-- Compound EC member over decimal division in WHERE (pathkey_is_redundant).
EXPLAIN (COSTS OFF)
SELECT l.id,
       CASE WHEN l.measure::numeric / 3 = 3.3333 THEN 1
            WHEN l.id = 1 THEN 999 ELSE 1 END AS k
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
WHERE CASE WHEN l.measure::numeric / 3 = 3.3333 THEN 1
           WHEN l.id = 1 THEN 999 ELSE 1 END = 1
ORDER BY k, l.id;

SELECT l.id,
       CASE WHEN l.measure::numeric / 3 = 3.3333 THEN 1
            WHEN l.id = 1 THEN 999 ELSE 1 END AS k
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
WHERE CASE WHEN l.measure::numeric / 3 = 3.3333 THEN 1
           WHEN l.id = 1 THEN 999 ELSE 1 END = 1
ORDER BY k, l.id;

-- Compound EC member over extract(year from date) with a BC date (0 vs -1)
-- and volatile target forcing PostgreSQL projection.
CREATE TABLE comp_era (
    id integer,
    d date
) USING iceberg;

INSERT INTO comp_era VALUES
    (1, DATE '0001-01-01'),
    (2, DATE '0001-01-01 BC');

EXPLAIN (COSTS OFF)
SELECT a.id,
       CASE WHEN extract(year FROM a.d) < 0 THEN 1 ELSE 2 END AS k,
       random() >= 0 AS sampled
FROM comp_era AS a
JOIN comp_era AS b ON a.id = b.id
WHERE CASE WHEN extract(year FROM a.d) < 0 THEN 1 ELSE 2 END = 2
ORDER BY k, a.id;

SELECT a.id,
       CASE WHEN extract(year FROM a.d) < 0 THEN 1 ELSE 2 END AS k,
       random() >= 0 AS sampled
FROM comp_era AS a
JOIN comp_era AS b ON a.id = b.id
WHERE CASE WHEN extract(year FROM a.d) < 0 THEN 1 ELSE 2 END = 2
ORDER BY k, a.id;

DROP TABLE comp_era;

-- Float64 NUMERIC join equality (2/6 rounds to c.p in float8, unequal in PG).
EXPLAIN (COSTS OFF)
SELECT c.id, c.p
FROM (SELECT avg((id % 3 = 0)::integer) AS mean FROM comp_left) AS s
JOIN comp_ratio AS c ON s.mean = c.p
ORDER BY c.p, c.id;

SELECT c.id, c.p
FROM (SELECT avg((id % 3 = 0)::integer) AS mean FROM comp_left) AS s
JOIN comp_ratio AS c ON s.mean = c.p
ORDER BY c.p, c.id;

-- Multi-way EC substitution: PostgreSQL joins b on s.m = b.p instead of the
-- written exact a.p + 0 = b.p.
SET join_collapse_limit = 1;
EXPLAIN (COSTS OFF)
SELECT a.id AS aid, b.id AS bid, a.p + 0::numeric = b.p AS exact_match
FROM (SELECT avg(id) AS m FROM comp_left) AS s
JOIN comp_close AS a ON s.m = a.p + 0::numeric
JOIN comp_close AS b ON a.p + 0::numeric = b.p;

SELECT a.id AS aid, b.id AS bid, a.p + 0::numeric = b.p AS exact_match
FROM (SELECT avg(id) AS m FROM comp_left) AS s
JOIN comp_close AS a ON s.m = a.p + 0::numeric
JOIN comp_close AS b ON a.p + 0::numeric = b.p;
RESET join_collapse_limit;

-- EC constant pushed into a subquery's HAVING (avg(id) = 3.5000000000000001).
EXPLAIN (COSTS OFF)
SELECT a.id, a.p
FROM comp_close AS a
JOIN (SELECT avg(id) AS m FROM comp_left) AS s ON a.p = s.m
WHERE s.m = 3.5000000000000001
ORDER BY a.id;

SELECT a.id, a.p
FROM comp_close AS a
JOIN (SELECT avg(id) AS m FROM comp_left) AS s ON a.p = s.m
WHERE s.m = 3.5000000000000001
ORDER BY a.id;

-- Float64 NUMERIC arithmetic equality pushed into a subquery's HAVING.
EXPLAIN (COSTS OFF)
SELECT s.id, s.m + 10000000000000000::numeric AS k
FROM (SELECT id, avg(id) AS m FROM comp_left GROUP BY id) AS s
WHERE s.m + 10000000000000000::numeric = 10000000000000004::numeric
ORDER BY k, s.id DESC;

SELECT s.id, s.m + 10000000000000000::numeric AS k
FROM (SELECT id, avg(id) AS m FROM comp_left GROUP BY id) AS s
WHERE s.m + 10000000000000000::numeric = 10000000000000004::numeric
ORDER BY k, s.id DESC;

-- Ancestor boolean EC folded by simplify_boolean_equality when pushed into
-- the subquery.
EXPLAIN (COSTS OFF)
SELECT s.b, s.id, s.m >= 3.0000000000000001::numeric AS k
FROM (SELECT id, TRUE AS b, avg(id) AS m FROM comp_left GROUP BY id) AS s
WHERE s.b = (s.m >= 3.0000000000000001::numeric)
ORDER BY s.b, k, s.id DESC;

SELECT s.b, s.id, s.m >= 3.0000000000000001::numeric AS k
FROM (SELECT id, TRUE AS b, avg(id) AS m FROM comp_left GROUP BY id) AS s
WHERE s.b = (s.m >= 3.0000000000000001::numeric)
ORDER BY s.b, k, s.id DESC;

-- ============================================================================
-- OFFSET over volatile targets and resjunk projection boundaries.
-- ============================================================================

-- PostgreSQL's Limit reads each row OFFSET skips through the projection
-- below it (ExecLimit), so a volatile target runs for skipped rows too: the
-- LIMIT stays PostgreSQL's, and the returned row draws the second value.
CREATE SEQUENCE comp_draw;

EXPLAIN (COSTS OFF)
SELECT l.key, max(r.measure) AS maximum, nextval('comp_draw') AS draw
FROM comp_left AS l
JOIN comp_right AS r USING (key)
GROUP BY l.key
ORDER BY l.key
LIMIT 1 OFFSET 1;

SELECT l.key, max(r.measure) AS maximum, nextval('comp_draw') AS draw
FROM comp_left AS l
JOIN comp_right AS r USING (key)
GROUP BY l.key
ORDER BY l.key
LIMIT 1 OFFSET 1;

-- A SubPlan in the output runs in PostgreSQL's projection, and the
-- volatility check does not look into its query. The SubPlan is costly, so
-- PostgreSQL evaluates it after the sort (make_sort_input_target), for each
-- row the Limit reads: the LIMIT stays PostgreSQL's as well, and the
-- returned row draws the second value again.
EXPLAIN (COSTS OFF)
SELECT l.id, r.id AS right_id,
       (SELECT nextval('comp_draw')
        FROM generate_series(1, 100) AS g
        WHERE g = l.id) AS draw
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY l.id, r.id
LIMIT 1 OFFSET 1;

SELECT l.id, r.id AS right_id,
       (SELECT nextval('comp_draw')
        FROM generate_series(1, 100) AS g
        WHERE g = l.id) AS draw
FROM comp_left AS l
JOIN comp_right AS r ON l.key = r.key
ORDER BY l.id, r.id
LIMIT 1 OFFSET 1;

DROP SEQUENCE comp_draw;

-- ORDER BY needs measure as a resjunk input while the final output contains
-- only id. Since Sort cannot perform that target-list change, PostgreSQL
-- creates a real (dummypp=false) ProjectionPath above it. Query offload may
-- still own the scan, but it must not absorb Sort or Limit through the
-- PostgreSQL projection.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT id
FROM comp_left
ORDER BY measure NULLS LAST, id
LIMIT 3;

SELECT id
FROM comp_left
ORDER BY measure NULLS LAST, id
LIMIT 3;

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET lagodb.query_batch_rows;
RESET lagodb.query_offload_mode;
RESET lagodb.customscan_mode;
RESET search_path;
DROP SCHEMA query_offload_composition CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
