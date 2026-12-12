--
-- PARALLEL SCANS
--
-- PostgreSQL-native parallel relation scans under Gather and Gather Merge for
-- managed Iceberg tables (Parallel Custom Scan) and foreign Iceberg tables
-- (Parallel Foreign Scan): DSM task distribution, pushed-filter transfer,
-- partitioned-table worker estimation and pruning, historical schema_id
-- binding, uncommitted-write parallel-safety gates, cached-plan leader
-- fallback across rescans, and SAVEPOINT restoration.
--
-- Scope vs. sibling regression suites:
--   * parallel_scans.sql tests PostgreSQL-native Gather/Gather Merge
--     parallel scans with query offload disabled.
--   * query_offload_parallel.sql and query_offload_foreign_tables.sql test
--     DataFusion query-offload parallel execution.
--   * customscan_planning.sql, customscan_pushdown.sql, partitioned_scan.sql,
--     and iceberg_fdw_*.sql test serial planning, pushdown, pruning, and DML
--     with max_parallel_workers_per_gather = 0.
--

SELECT rest_uri AS regress_rest_uri
FROM lagodb_regress.object_storage_fixture
\gset

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;

CREATE SCHEMA native_parallel_test;
SET search_path = native_parallel_test, public;

SET lagodb.query_offload_mode = 'off';
SET lagodb.customscan_mode = 'force';
SET min_parallel_table_scan_size = 0;
SET max_parallel_workers_per_gather = 2;
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET parallel_leader_participation = off;

\i include/explain_text.sql

--
-- Managed unpartitioned parallel CustomScan
--

CREATE TABLE managed_t (
    id integer,
    payload text,
    qty numeric(15,2)
) USING iceberg;

-- Require a two-worker partial path independently of this small fixture.
ALTER TABLE managed_t SET (parallel_workers = 2);

INSERT INTO managed_t VALUES (1, 'one', 10.00);
INSERT INTO managed_t VALUES (2, 'two', 24.50);
INSERT INTO managed_t VALUES (3, 'three', -3.25);

-- Projected read without pushed predicates. With leader participation off and
-- Workers Launched > 0, every returned row must be scanned by a worker via DSM.
EXPLAIN (COSTS OFF)
SELECT id, payload
FROM managed_t
ORDER BY id;

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id, payload FROM managed_t ORDER BY id',
    analyze_plan => true
) AS ln
WHERE ln ~ 'Workers (Planned|Launched):';

SELECT id, payload
FROM managed_t
ORDER BY id;

-- A pushed numeric literal is bound into the DSM task payload and decoded by
-- InitializeDSMCustomScan and worker execution.
EXPLAIN (COSTS OFF)
SELECT count(*) FROM managed_t WHERE qty < 24;
SELECT count(*) FROM managed_t WHERE qty < 24;

-- Serial baseline parity.
SET max_parallel_workers_per_gather = 0;
SELECT id, payload
FROM managed_t
ORDER BY id;
SET max_parallel_workers_per_gather = 2;

-- Uncommitted local writes exclude parallel paths for the modified managed
-- table; rolling back to the savepoint restores parallel eligibility.
BEGIN;
SAVEPOINT before_managed_write;
INSERT INTO managed_t VALUES (4, 'four', 5.00);
EXPLAIN (COSTS OFF)
SELECT id, payload
FROM managed_t
ORDER BY id;
SELECT id, payload
FROM managed_t
ORDER BY id;
ROLLBACK TO SAVEPOINT before_managed_write;
EXPLAIN (COSTS OFF)
SELECT id, payload
FROM managed_t
ORDER BY id;
ROLLBACK;

--
-- Managed partitioned parallel CustomScan
--

-- Partitioned tables use physical page estimates without reloption overrides;
-- 63 selected Snappy files also span multiple groups at the 4 MiB open cost.
CREATE TABLE partitioned_t (
    id integer,
    region integer,
    payload text
) PARTITION BY LIST (region) USING iceberg
WITH ("write.parquet.compression-codec" = 'snappy');

INSERT INTO partitioned_t
SELECT id, id, (SELECT string_agg(md5(id::text || ':' || part::text), '')
               FROM generate_series(1, 32) AS part)
FROM generate_series(1, 64) AS id;
ANALYZE partitioned_t;

EXPLAIN (COSTS OFF)
SELECT id FROM partitioned_t WHERE region >= 2;

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM partitioned_t WHERE region >= 2',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Gather|Workers (Planned|Launched):|Parallel Custom Scan|Data Files (Selected|Pruned):|Pushed Filter';

SELECT array_agg(id ORDER BY id) AS parallel_rows
FROM partitioned_t WHERE region >= 2;

SET max_parallel_workers_per_gather = 0;
SELECT array_agg(id ORDER BY id) AS serial_rows
FROM partitioned_t WHERE region >= 2;
SET max_parallel_workers_per_gather = 2;

DROP TABLE partitioned_t;

--
-- Foreign parallel ForeignScan: pushed and residual predicates
--

CREATE SERVER native_parallel_rest
TYPE 'rest'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (uri :'regress_rest_uri');

CREATE FOREIGN TABLE fdw_filters (
    id integer,
    payload text,
    event_date date
)
SERVER native_parallel_rest
OPTIONS (table 'fdw_reads.filter_rows_v2');

-- Launched workers reconstruct the remote Iceberg reader with pushed filters.
EXPLAIN (COSTS OFF)
SELECT id, payload
FROM fdw_filters
WHERE id >= 2
ORDER BY id;

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id, payload FROM fdw_filters WHERE id >= 2 ORDER BY id',
    analyze_plan => true
) AS ln
WHERE ln ~ 'Workers (Planned|Launched):';

SELECT id, payload
FROM fdw_filters
WHERE id >= 2
ORDER BY id;

SET max_parallel_workers_per_gather = 0;
SELECT id, payload
FROM fdw_filters
WHERE id >= 2
ORDER BY id;
SET max_parallel_workers_per_gather = 2;

-- A PostgreSQL-only expression stays a residual Filter on the parallel
-- ForeignScan; no storage predicate is invented or lost in the worker.
EXPLAIN (COSTS OFF)
SELECT id, payload
FROM fdw_filters
WHERE length(payload) > 0
ORDER BY id;

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id, payload FROM fdw_filters WHERE length(payload) > 0 ORDER BY id',
    analyze_plan => true
) AS ln
WHERE ln ~ 'Workers (Planned|Launched):';

SELECT id, payload
FROM fdw_filters
WHERE length(payload) > 0
ORDER BY id;

SET max_parallel_workers_per_gather = 0;
SELECT id, payload
FROM fdw_filters
WHERE length(payload) > 0
ORDER BY id;
SET max_parallel_workers_per_gather = 2;

--
-- Foreign historical schema_id binding in parallel workers
--

-- Schema 1 and the current schema share id/body names; this local subset
-- reverses the definition order and keeps an unused removed column unbound.
-- C collation keeps the text range filter pushable into the worker scans.
CREATE FOREIGN TABLE fdw_historical (
    body text COLLATE "C",
    id integer,
    removed integer
)
SERVER native_parallel_rest
OPTIONS (table 'fdw_schema.evolving', schema_id '1');

EXPLAIN (COSTS OFF)
SELECT id, body
FROM fdw_historical
WHERE body >= 'one'
ORDER BY id;

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    $$SELECT id, body FROM fdw_historical WHERE body >= 'one' ORDER BY id$$,
    analyze_plan => true
) AS ln
WHERE ln ~ 'Workers (Planned|Launched):';

SELECT id, body
FROM fdw_historical
WHERE body >= 'one'
ORDER BY id;

--
-- Foreign uncommitted writes, cached-plan leader fallback, and SAVEPOINT
--

-- Cache partial plans before writing. The second query follows PostgreSQL's
-- select_parallel.sql rescan pattern; disabling Material forces DSM reuse.
CREATE FOREIGN TABLE fdw_filters_alias ()
SERVER native_parallel_rest
OPTIONS (table 'fdw_reads.filter_rows_v2', schema_id '0');

SET enable_material = off;
PREPARE native_cached_gather AS
SELECT count(*), sum(id) FROM fdw_filters WHERE id >= 2;
PREPARE native_cached_merge AS
SELECT v.n, s.id
FROM (SELECT id FROM fdw_filters
      WHERE id >= 2 ORDER BY id) s
RIGHT JOIN (VALUES (1), (2)) v(n) ON true
ORDER BY v.n, s.id;

EXPLAIN (COSTS OFF) EXECUTE native_cached_gather;
EXPLAIN (COSTS OFF) EXECUTE native_cached_merge;

BEGIN;
SAVEPOINT before_foreign_write;

-- The schema_id alias writes the same identity observed by the cached scans.
INSERT INTO fdw_filters_alias VALUES (5, 'five', DATE '2024-01-05');

-- New plans exclude workers for both aliases, but not for an untouched table.
EXPLAIN (COSTS OFF) SELECT id FROM fdw_filters;
EXPLAIN (COSTS OFF) SELECT id FROM fdw_filters_alias;
EXPLAIN (COSTS OFF) SELECT id FROM fdw_historical;

-- Cached plans retain Gather, but launch zero workers and run on the leader
-- even with parallel_leader_participation = off.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'EXECUTE native_cached_gather',
    analyze_plan => true
) AS ln
WHERE ln ~ 'Gather|Workers (Planned|Launched):';
EXECUTE native_cached_gather;

-- The inner Gather Merge is initialized, shut down, and reinitialized across
-- both outer VALUES rows while keeping Workers Launched = 0.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'EXECUTE native_cached_merge',
    analyze_plan => true
) AS ln
WHERE ln ~ 'Nested Loop|Gather Merge|Workers (Planned|Launched):';
EXECUTE native_cached_merge;

ROLLBACK TO SAVEPOINT before_foreign_write;

-- Eligibility comes from the restored action log, not a sticky modified flag.
EXPLAIN (COSTS OFF) SELECT id FROM fdw_filters_alias;
EXECUTE native_cached_gather;
ROLLBACK;

DEALLOCATE native_cached_gather;
DEALLOCATE native_cached_merge;
RESET enable_material;

--
-- Cleanup
--

DROP SERVER native_parallel_rest CASCADE;
RESET search_path;
DROP SCHEMA native_parallel_test CASCADE;
DROP FUNCTION pg_temp.explain_text(text, boolean, boolean, boolean, boolean, boolean);

RESET parallel_leader_participation;
RESET parallel_tuple_cost;
RESET parallel_setup_cost;
RESET max_parallel_workers_per_gather;
RESET min_parallel_table_scan_size;
RESET lagodb.customscan_mode;
RESET lagodb.query_offload_mode;

DROP EXTENSION lagodb_iceberg CASCADE;
