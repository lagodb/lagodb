--
-- QUERY_OFFLOAD_PREDICATES
--
-- Query-offload runtime predicate adapters, Iceberg reader row filtering
-- (Actual Input Rows before DataFusion residual evaluation), Arrow
-- representation admission boundaries (LargeBinary vs. FixedSizeBinary and
-- V3 Timestamp(Nanosecond)), string filters on dictionary-encoded columns, and
-- date comparisons with folded timestamp bounds.
--
-- Scope vs. sibling regression suites:
--   * query_offload_predicates.sql covers both foreign (fdw_predicates,
--     fdw_nanos) and managed Iceberg scan predicate adapters and Arrow
--     representation boundaries under query offload.
--   * query_offload_foreign_tables.sql covers general foreign-table offload
--     binding, visibility, projections, and multi-spec partition pruning.
--   * query_offload_expressions.sql covers managed scalar expressions,
--     arithmetic, and PostgreSQL fallback converters.
--   * iceberg_fdw_pruning.sql and customscan_pushdown.sql cover native FDW
--     and relation CustomScan operator truth sets without query offload.
--

SELECT rest_uri AS regress_rest_uri
FROM lagodb_regress.object_storage_fixture
\gset

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;

CREATE SCHEMA query_offload_predicates;
SET search_path = query_offload_predicates, public;

\i include/explain_text.sql

CREATE SERVER query_predicates_rest
TYPE 'rest'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (uri :'regress_rest_uri');
CREATE USER MAPPING FOR CURRENT_USER SERVER query_predicates_rest;

CREATE FOREIGN TABLE scalars ()
SERVER query_predicates_rest
OPTIONS (table 'fdw_predicates.rows_v2');

CREATE FOREIGN TABLE nanos ()
SERVER query_predicates_rest
OPTIONS (table 'fdw_nanos.rows_v3');

SET max_parallel_workers_per_gather = 0;
SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_mode = 'off';

-- The managed source preserves a PG int2 over Iceberg's int32 storage.
CREATE TABLE managed (id integer, small smallint) USING iceberg;
INSERT INTO managed SELECT id, small FROM scalars;

SET lagodb.query_offload_mode = 'force';

--
-- Runtime reader predicate pushdown (Actual Input Rows)
--

-- Actual Input Rows is measured before DataFusion residual evaluation. Each
-- file contains excluded rows, so results alone cannot prove reader filtering.
-- Only binary_width_residual intentionally retains all four input rows.

-- boolean
SELECT pg_temp.explain_text(
    'SELECT count(*) FROM scalars WHERE flag IS NOT TRUE',
    analyze_plan => true, mask_local_memory => true
);
SELECT count(*) FROM scalars WHERE flag IS NOT TRUE;

-- binary
SELECT pg_temp.explain_text(
    'SELECT count(*) FROM scalars WHERE payload < ''\x8000''::bytea',
    analyze_plan => true, mask_local_memory => true
);
SELECT count(*) FROM scalars WHERE payload < '\x8000'::bytea;

-- uuid
SELECT pg_temp.explain_text(
    'SELECT count(*) FROM scalars WHERE key >= ''80000000-0000-0000-0000-000000000000''::uuid',
    analyze_plan => true, mask_local_memory => true
);
SELECT count(*) FROM scalars WHERE key >= '80000000-0000-0000-0000-000000000000'::uuid;

-- date
SELECT pg_temp.explain_text(
    'SELECT count(*) FROM scalars WHERE day <> DATE ''2000-01-01''',
    analyze_plan => true, mask_local_memory => true
);
SELECT count(*) FROM scalars WHERE day <> DATE '2000-01-01';

-- timestamp
SELECT pg_temp.explain_text(
    'SELECT count(*) FROM scalars WHERE stamp <> TIMESTAMP ''2000-01-01''',
    analyze_plan => true, mask_local_memory => true
);
SELECT count(*) FROM scalars WHERE stamp <> TIMESTAMP '2000-01-01';

-- timestamptz
SELECT pg_temp.explain_text(
    'SELECT count(*) FROM scalars WHERE instant <> TIMESTAMPTZ ''2000-01-01+00''',
    analyze_plan => true, mask_local_memory => true
);
SELECT count(*) FROM scalars WHERE instant <> TIMESTAMPTZ '2000-01-01+00';

-- time validity
SELECT pg_temp.explain_text(
    'SELECT count(*) FROM scalars WHERE clock IS NULL',
    analyze_plan => true, mask_local_memory => true
);
SELECT count(*) FROM scalars WHERE clock IS NULL;

-- fixed binary (2-byte and 16-byte)
SELECT pg_temp.explain_text(
    'SELECT count(*) FROM scalars WHERE fixed_payload = ''\x8000''::bytea',
    analyze_plan => true, mask_local_memory => true
);
SELECT count(*) FROM scalars WHERE fixed_payload = '\x8000'::bytea;

SELECT pg_temp.explain_text(
    'SELECT count(*) FROM scalars WHERE fixed16_payload = ''\x80000000000000000000000000000000''::bytea',
    analyze_plan => true, mask_local_memory => true
);
SELECT count(*) FROM scalars WHERE fixed16_payload = '\x80000000000000000000000000000000'::bytea;

-- missing evolved boolean column
SELECT pg_temp.explain_text(
    'SELECT count(*) FROM scalars WHERE later_flag IS TRUE',
    analyze_plan => true, mask_local_memory => true
);
SELECT count(*) FROM scalars WHERE later_flag IS TRUE;

-- managed int2 over Iceberg int32 storage
SELECT pg_temp.explain_text(
    'SELECT count(*) FROM managed WHERE small = 2::bigint',
    analyze_plan => true, mask_local_memory => true
);
SELECT count(*) FROM managed WHERE small = 2::bigint;

-- different-width binary literal stays as DataFusion residual (4 input rows)
SELECT pg_temp.explain_text(
    'SELECT count(*) FROM scalars WHERE fixed_payload < ''\x80''::bytea',
    analyze_plan => true, mask_local_memory => true
);
SELECT count(*) FROM scalars WHERE fixed_payload < '\x80'::bytea;

--
-- Arrow binary representation admission boundaries
--

-- LargeBinary/FixedSizeBinary mixtures retain PostgreSQL evaluation;
-- same-representation FixedSizeBinary expressions still offload.
EXPLAIN (COSTS OFF)
SELECT count(*) FROM scalars WHERE payload = fixed_payload;
SELECT count(*) FROM scalars WHERE payload = fixed_payload;

EXPLAIN (COSTS OFF)
SELECT count(*)
FROM scalars a JOIN scalars b ON a.id = b.id
WHERE a.payload = b.fixed_payload;
SELECT count(*)
FROM scalars a JOIN scalars b ON a.id = b.id
WHERE a.payload = b.fixed_payload;

EXPLAIN (COSTS OFF)
SELECT count(*)
FROM scalars a JOIN scalars b ON a.id = b.id
WHERE a.fixed_payload = b.fixed_payload;
SELECT count(*)
FROM scalars a JOIN scalars b ON a.id = b.id
WHERE a.fixed_payload = b.fixed_payload;

EXPLAIN (COSTS OFF)
SELECT count(*) FROM scalars WHERE fixed_payload = fixed_payload;
SELECT count(*) FROM scalars WHERE fixed_payload = fixed_payload;

EXPLAIN (COSTS OFF)
SELECT count(*) FROM scalars WHERE coalesce(payload, fixed_payload) IS NOT NULL;
SELECT count(*) FROM scalars WHERE coalesce(payload, fixed_payload) IS NOT NULL;

EXPLAIN (COSTS OFF)
SELECT count(*) FROM scalars
WHERE (CASE WHEN flag THEN payload ELSE fixed_payload END) IS NOT NULL;
SELECT count(*) FROM scalars
WHERE (CASE WHEN flag THEN payload ELSE fixed_payload END) IS NOT NULL;

--
-- Arrow nanosecond timestamp representation boundaries
--

-- Source nanosecond precision permits validity tests and same-type expressions;
-- comparisons and microsecond promotions retain PostgreSQL evaluation.
EXPLAIN (COSTS OFF)
SELECT count(*) FROM nanos WHERE ts IS NULL;
SELECT count(*) FROM nanos WHERE ts IS NULL;

EXPLAIN (COSTS OFF)
SELECT count(*) FROM nanos WHERE coalesce(ts, ts) IS NULL;
SELECT count(*) FROM nanos WHERE coalesce(ts, ts) IS NULL;

EXPLAIN (COSTS OFF)
SELECT count(*) FROM nanos WHERE ts = TIMESTAMP '1970-01-01';
SELECT count(*) FROM nanos WHERE ts = TIMESTAMP '1970-01-01';

EXPLAIN (COSTS OFF)
SELECT count(*) FILTER (WHERE ts = TIMESTAMP '1970-01-01') FROM nanos;
SELECT count(*) FILTER (WHERE ts = TIMESTAMP '1970-01-01') FROM nanos;

EXPLAIN (COSTS OFF)
SELECT count(*) FROM nanos
WHERE coalesce(ts, TIMESTAMP '1600-01-01') IS NOT NULL;
SELECT count(*) FROM nanos
WHERE coalesce(ts, TIMESTAMP '1600-01-01') IS NOT NULL;

EXPLAIN (COSTS OFF)
SELECT count(*) FROM nanos
WHERE (CASE WHEN id = 6 THEN ts ELSE TIMESTAMP '1600-01-01' END) IS NOT NULL;
SELECT count(*) FROM nanos
WHERE (CASE WHEN id = 6 THEN ts ELSE TIMESTAMP '1600-01-01' END) IS NOT NULL;

--
-- String filters on dictionary-encoded columns
--

-- Every file has its own dictionary and NULLs in the filtered columns.
CREATE TABLE shipments (id integer, mode char(10), status text) USING iceberg;
INSERT INTO shipments VALUES
    (1, 'MAIL', 'open'), (2, 'SHIP', 'closed'), (3, 'AIR', NULL),
    (4, NULL, 'open'), (5, 'RAIL', 'opened');
INSERT INTO shipments VALUES
    (6, 'TRUCK', NULL), (7, 'SHIP', 'lost'), (8, 'MAIL', 'open'),
    (9, NULL, NULL), (10, 'AIR', 'closed');

-- The reader returns only matching rows, and the filtered column as a string.
SELECT pg_temp.explain_text(
    'SELECT mode, count(*) FROM shipments WHERE mode IN (''MAIL'', ''SHIP'') GROUP BY mode ORDER BY mode',
    analyze_plan => true, mask_local_memory => true
);
SELECT mode, count(*) FROM shipments
WHERE mode IN ('MAIL', 'SHIP') GROUP BY mode ORDER BY mode;

-- NULL rows match an explicit NULL test.
SELECT pg_temp.explain_text(
    'SELECT status, sum(id) FROM shipments WHERE status IS NULL OR status = ''closed'' GROUP BY status ORDER BY status',
    analyze_plan => true, mask_local_memory => true
);
SELECT status, sum(id) FROM shipments
WHERE status IS NULL OR status = 'closed' GROUP BY status ORDER BY status;

-- Two filtered columns: the prefix also matches 'opened', and a NULL mode does
-- not satisfy the inequality.
SELECT pg_temp.explain_text(
    'SELECT mode, status, sum(id) FROM shipments WHERE status LIKE ''open%'' AND mode <> ''MAIL'' GROUP BY mode, status ORDER BY mode, status',
    analyze_plan => true, mask_local_memory => true
);
SELECT mode, status, sum(id) FROM shipments
WHERE status LIKE 'open%' AND mode <> 'MAIL'
GROUP BY mode, status ORDER BY mode, status;

--
-- Date comparisons with folded timestamp bounds
--

-- A date column against a folded timestamp bound offloads as a date comparison.
CREATE TABLE dates (d date) USING iceberg;
INSERT INTO dates VALUES
    (DATE '1994-12-31'), (DATE '1995-01-01'), (DATE '1995-01-02'), (NULL);

EXPLAIN (COSTS OFF)
SELECT count(*) FROM dates
WHERE d < DATE '1994-01-01' + INTERVAL '1 year';
SELECT count(*) FROM dates
WHERE d < DATE '1994-01-01' + INTERVAL '1 year';

-- A bound within a day rounds to the next date, here with commuted operands.
EXPLAIN (COSTS OFF)
SELECT count(*) FROM dates
WHERE TIMESTAMP '1995-01-01 12:00' > d;
SELECT count(*) FROM dates
WHERE TIMESTAMP '1995-01-01 12:00' > d;

-- No date equals a bound within a day, but a NULL date stays unknown.
EXPLAIN (COSTS OFF)
SELECT count(*) FROM dates
WHERE d <> TIMESTAMP '1995-01-01 12:00';
SELECT count(*) FROM dates
WHERE d <> TIMESTAMP '1995-01-01 12:00';

-- An infinite bound has no Arrow date, so PostgreSQL evaluates it.
EXPLAIN (COSTS OFF)
SELECT count(*) FROM dates
WHERE d < TIMESTAMP 'infinity';
SELECT count(*) FROM dates
WHERE d < TIMESTAMP 'infinity';

--
-- Cleanup
--

RESET max_parallel_workers_per_gather;
RESET lagodb.query_offload_mode;
RESET lagodb.customscan_mode;
RESET search_path;

DROP SCHEMA query_offload_predicates CASCADE;
DROP SERVER query_predicates_rest CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
