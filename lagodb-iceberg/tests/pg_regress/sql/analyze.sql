--
-- ANALYZE
--
-- PostgreSQL statistics and row-estimation coverage for the Iceberg table AM.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA analyze_test;
SET search_path = analyze_test, public;

\i include/explain_text.sql

--
-- Empty table
--
CREATE TABLE empty_t (id integer) USING iceberg;
ANALYZE empty_t;
SELECT reltuples FROM pg_class WHERE oid = 'empty_t'::regclass;

--
-- Column-level and full-table ANALYZE
--
CREATE TABLE stats_t (id integer, category text, optional integer) USING iceberg;
INSERT INTO stats_t
SELECT value,
       CASE WHEN value <= 750 THEN 'common' ELSE 'rare' END,
       CASE WHEN value % 10 = 0 THEN NULL ELSE value END
FROM generate_series(1, 1000) AS value;

-- Single-column ANALYZE populates only the requested column.
ALTER TABLE stats_t ALTER COLUMN optional SET STATISTICS 1000;
ANALYZE stats_t (optional);
SELECT reltuples FROM pg_class WHERE oid = 'stats_t'::regclass;
SELECT attname, null_frac, n_distinct
FROM pg_stats
WHERE schemaname = 'analyze_test' AND tablename = 'stats_t'
ORDER BY attname;

-- Full-table ANALYZE populates MCVs, histograms, and correlation.
ANALYZE stats_t;
SELECT attname, most_common_vals, most_common_freqs
FROM pg_stats
WHERE schemaname = 'analyze_test'
  AND tablename = 'stats_t'
  AND attname = 'category';
SELECT attname,
       histogram_bounds::text LIKE '{1,%1000}' AS histogram_bounds_ok,
       correlation
FROM pg_stats
WHERE schemaname = 'analyze_test'
  AND tablename = 'stats_t'
  AND attname = 'id';

--
-- Extended statistics
--
-- A statistics object can require a larger sample than any column, including
-- expression-only objects with no column target.
CREATE TABLE extended_stats_t (id integer, category integer) USING iceberg;
INSERT INTO extended_stats_t
SELECT value, value % 500 FROM generate_series(1, 1000) AS value;
CREATE STATISTICS extended_columns (ndistinct) ON id, category
FROM extended_stats_t;
CREATE STATISTICS extended_expression ON (category + 1)
FROM extended_stats_t;
ALTER STATISTICS extended_expression SET STATISTICS 100;
SET default_statistics_target = 1;
ANALYZE extended_stats_t;
RESET default_statistics_target;
SELECT statistics_name, n_distinct
FROM pg_stats_ext
WHERE statistics_name = 'extended_columns';
SELECT statistics_name, n_distinct
FROM pg_stats_ext_exprs
WHERE statistics_name = 'extended_expression';

--
-- Locality-bounded file sampling
--
-- Each INSERT writes a separate data file. With max_data_files = 1, a single
-- 100-row file must supply 400 observations with replacement while preserving
-- the full-table row estimate.
CREATE TABLE locality_t (id integer) USING iceberg;
INSERT INTO locality_t SELECT generate_series(1, 100);
INSERT INTO locality_t SELECT generate_series(101, 200);
INSERT INTO locality_t SELECT generate_series(201, 300);
INSERT INTO locality_t SELECT generate_series(301, 400);
SET lagodb_iceberg.analyze_max_data_files = 1;
ANALYZE locality_t;
RESET lagodb_iceberg.analyze_max_data_files;
SELECT reltuples FROM pg_class WHERE oid = 'locality_t'::regclass;

--
-- Delete-aware ANALYZE and planner row estimation
--
CREATE TABLE deletes_t (id integer, visibility text) USING iceberg;
INSERT INTO deletes_t
SELECT value, CASE WHEN value <= 40 THEN 'deleted' ELSE 'live' END
FROM generate_series(1, 200) AS value;
DELETE FROM deletes_t WHERE id <= 40;
ANALYZE deletes_t;
SELECT reltuples FROM pg_class WHERE oid = 'deletes_t'::regclass;
SELECT attname, most_common_vals
FROM pg_stats
WHERE schemaname = 'analyze_test'
  AND tablename = 'deletes_t'
  AND attname = 'visibility';

-- A later snapshot with the same delete file must keep the last
-- visibility-aware ANALYZE estimate instead of falling back to the physical
-- manifest row count (201).
INSERT INTO deletes_t VALUES (201, 'live');
SELECT pg_temp.explain_text('SELECT * FROM deletes_t', costs => true);

--
-- ANALYZE in transaction and VACUUM (ANALYZE)
--
CREATE TABLE transaction_t (id integer) USING iceberg;
INSERT INTO transaction_t SELECT generate_series(1, 100);

-- Uncommitted DML in the current transaction is visible to ANALYZE.
BEGIN;
INSERT INTO transaction_t SELECT generate_series(101, 150);
DELETE FROM transaction_t WHERE id <= 10;
ANALYZE transaction_t;
SELECT reltuples FROM pg_class WHERE oid = 'transaction_t'::regclass;
ROLLBACK;

-- VACUUM (ANALYZE) refreshes reltuples to the committed row count.
VACUUM (ANALYZE) transaction_t;
SELECT reltuples FROM pg_class WHERE oid = 'transaction_t'::regclass;

--
-- Dropped column
--
-- ANALYZE copies each sample with heap_form_tuple, which also reads dropped
-- attributes; a dropped text column must read as NULL.
CREATE TABLE dropped_text_t (id integer, note text, label text) USING iceberg;
INSERT INTO dropped_text_t
SELECT value, 'dropped', 'kept' FROM generate_series(1, 100) AS value;
ALTER TABLE dropped_text_t DROP COLUMN note;
ANALYZE dropped_text_t;
SELECT reltuples FROM pg_class WHERE oid = 'dropped_text_t'::regclass;

--
-- Managed partitioned table
--
-- A managed partitioned table is one logical Iceberg table without pg_inherits
-- leaves, routed through Iceberg's ANALYZE hook.
CREATE TABLE partitioned_table_t (
    id integer,
    category text
) PARTITION BY LIST (category) USING iceberg;
INSERT INTO partitioned_table_t
SELECT value, CASE WHEN value <= 150 THEN 'common' ELSE 'rare' END
FROM generate_series(1, 200) AS value;

-- PostgreSQL 16 added BUFFER_USAGE_LIMIT, which the routed ANALYZE forwards.
SELECT current_setting('server_version_num')::int >= 160000
    AS has_buffer_usage_limit \gset
\if :has_buffer_usage_limit
ANALYZE (BUFFER_USAGE_LIMIT '128kB') partitioned_table_t;
\else
ANALYZE partitioned_table_t;
\endif
SELECT reltuples FROM pg_class WHERE oid = 'partitioned_table_t'::regclass;
SELECT attname, most_common_vals
FROM pg_stats
WHERE schemaname = 'analyze_test'
  AND tablename = 'partitioned_table_t'
  AND attname = 'category';

-- Uncommitted inserts are visible to routed ANALYZE; on ROLLBACK, column
-- statistics in pg_statistic roll back while pg_class.reltuples stays updated.
BEGIN;
INSERT INTO partitioned_table_t
SELECT value, 'transactional' FROM generate_series(201, 250) AS value;
ANALYZE partitioned_table_t;
SELECT reltuples FROM pg_class WHERE oid = 'partitioned_table_t'::regclass;
ROLLBACK;
SELECT attname, most_common_vals
FROM pg_stats
WHERE schemaname = 'analyze_test'
  AND tablename = 'partitioned_table_t'
  AND attname = 'category';

--
-- Multiple tables specified
--
-- Exercise top-level multi-relation ANALYZE mixing an ordinary Iceberg table
-- and a routed managed partitioned Iceberg table.
ANALYZE stats_t, partitioned_table_t;
SELECT relname, reltuples
FROM pg_class
WHERE oid IN ('stats_t'::regclass, 'partitioned_table_t'::regclass)
ORDER BY relname;

--
-- Cleanup
--
RESET search_path;
DROP SCHEMA analyze_test CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
