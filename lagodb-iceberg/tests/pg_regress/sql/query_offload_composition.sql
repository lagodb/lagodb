--
-- QUERY_OFFLOAD_COMPOSITION
--
-- Cross-operator query offload coverage for managed Iceberg tables:
-- multi-operator join + aggregate + ORDER BY/LIMIT composition, semi/anti and
-- NOT IN aggregates, self joins, non-equi joins, derived varchar join keys,
-- character(n)/name key semantics, and resjunk projection boundaries.
--
-- Scope vs. sibling regression suites:
--   * query_offload_composition.sql covers cross-operator composition,
--     self/multi-way/non-equi join aggregates, character(n)/name keys, and
--     resjunk projection boundaries on managed Iceberg tables.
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
-- character(n) and name keys, padded constants, casts, and octet_length.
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
-- DISTINCT/ordered aggregates, ORDER BY/LIMIT, and resjunk projection bounds.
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
