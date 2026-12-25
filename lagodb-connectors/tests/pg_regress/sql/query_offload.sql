\i include/column_definitions.sql

-- Parquet query offload: declared-type projection, footer COUNT, predicate
-- pushdown, generic-plan parameters, parallel workers and FDW fallback.

SELECT bucket FROM lagodb_regress.object_storage_fixture \gset storage_
\set offload_base 's3://' :storage_bucket '/lagodb-connectors/query-offload/'
\pset null _null_

-- Two objects under one prefix; the declared table covers every scalar and
-- array type the Parquet contract admits.
\set offload_prefix :offload_base 'types/'
\set offload_part :offload_prefix 'part-a.parquet'
COPY (SELECT * FROM lagodb_connectors_regress.parquet_source WHERE id = 1)
TO :'offload_part'
WITH (server 'lagodb_connectors_regress_s3', format 'parquet');
\set offload_part :offload_prefix 'part-b.parquet'
COPY (SELECT * FROM lagodb_connectors_regress.parquet_source WHERE id <> 1)
TO :'offload_part'
WITH (server 'lagodb_connectors_regress_s3', format 'parquet');
CREATE FOREIGN TABLE lagodb_connectors_regress.offload_types (:parquet_columns)
SERVER lagodb_connectors_regress_s3
OPTIONS (path :'offload_prefix', format 'parquet');

-- Thirty-three objects of 100 rows. Each object weighs the 4 MiB open cost
-- and a split group targets 128 MiB, so parallel execution has two groups.
\set offload_wide :offload_base 'wide/'
\set ECHO none
SELECT format(
    'COPY (SELECT g AS id, g %% 7 AS group_key, g * 10 AS measure, '
    '%L || g AS payload FROM generate_series(%s, %s) AS g) '
    'TO %L WITH (server %L, format %L)',
    'row-', part * 100 - 99, part * 100,
    :'offload_wide' || format('part-%s.parquet', lpad(part::text, 2, '0')),
    'lagodb_connectors_regress_s3', 'parquet')
FROM generate_series(1, 33) AS part
\gexec
\set ECHO all
CREATE FOREIGN TABLE lagodb_connectors_regress.offload_wide (
    id integer, group_key integer, measure integer, payload text COLLATE "C"
)
SERVER lagodb_connectors_regress_s3
OPTIONS (path :'offload_wide', format 'parquet');

-- Small build-side key table with a key gap ({0, 2}) for dynamic join row
-- filters, and a multi-row Decimal fixture for compact Decimal32/Decimal64
-- decoding with pre-transform filtering and Decimal128 widening.
\set offload_keys :offload_base 'keys.parquet'
COPY (SELECT v AS group_key FROM (VALUES (0), (2)) AS t(v))
TO :'offload_keys'
WITH (server 'lagodb_connectors_regress_s3', format 'parquet');
CREATE FOREIGN TABLE lagodb_connectors_regress.offload_keys (
    group_key integer
)
SERVER lagodb_connectors_regress_s3
OPTIONS (path :'offload_keys', format 'parquet');

\set offload_decimals :offload_base 'decimals.parquet'
COPY (
    SELECT g AS id,
           (CASE WHEN g = 8 THEN NULL ELSE g + 0.25 END)::numeric(9, 2) AS d32,
           (CASE WHEN g = 8 THEN NULL ELSE g * 1000000000::bigint + 0.50 END)::numeric(15, 2) AS d64
    FROM generate_series(1, 10) AS g
)
TO :'offload_decimals'
WITH (server 'lagodb_connectors_regress_s3', format 'parquet');
CREATE FOREIGN TABLE lagodb_connectors_regress.offload_decimals (
    id integer, d32 numeric(9, 2), d64 numeric(15, 2)
)
SERVER lagodb_connectors_regress_s3
OPTIONS (path :'offload_decimals', format 'parquet');

SET lagodb.query_offload_mode = 'force';
SET lagodb.query_batch_rows = 2;

-- Offload starts at a join or an aggregate. Through a self-join every
-- declared column crosses the engine as its canonical type and back.
EXPLAIN (COSTS OFF)
SELECT t.*
FROM lagodb_connectors_regress.offload_types AS t
JOIN lagodb_connectors_regress.offload_types AS u USING (id)
ORDER BY id;
SELECT t.*
FROM lagodb_connectors_regress.offload_types AS t
JOIN lagodb_connectors_regress.offload_types AS u USING (id)
ORDER BY id;

-- A column-free aggregate reads footer row counts.
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows FROM lagodb_connectors_regress.offload_wide;
SELECT count(*) AS rows FROM lagodb_connectors_regress.offload_wide;

-- Pushed predicates over each comparable type family.
EXPLAIN (COSTS OFF)
SELECT array_agg(id ORDER BY id) AS ids
FROM lagodb_connectors_regress.offload_types
WHERE date_col >= DATE '2024-01-01'
  AND timestamptz_col < TIMESTAMPTZ '2030-01-01 00:00:00+00';
SELECT array_agg(id ORDER BY id) AS ids
FROM lagodb_connectors_regress.offload_types
WHERE date_col >= DATE '2024-01-01'
  AND timestamptz_col < TIMESTAMPTZ '2030-01-01 00:00:00+00';
SELECT array_agg(id ORDER BY id) AS ids
FROM lagodb_connectors_regress.offload_types
WHERE text_col >= 'a' COLLATE "C";
SELECT array_agg(id ORDER BY id) AS ids
FROM lagodb_connectors_regress.offload_types
WHERE char_col = 'abc';
SELECT array_agg(id ORDER BY id) AS ids
FROM lagodb_connectors_regress.offload_types
WHERE smallint_col IS NULL OR bool_col IS NOT TRUE;
SELECT array_agg(id ORDER BY id) AS ids
FROM lagodb_connectors_regress.offload_types
WHERE numeric_col > 0 AND uuid_col = '00000000-0000-0000-0000-000000000001';
SELECT count(*) AS rows, sum(measure) AS total
FROM lagodb_connectors_regress.offload_wide
WHERE id BETWEEN 95 AND 105 AND payload >= 'row-100';
-- A LIKE of a constant prefix is pushed as starts_with.
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows, sum(measure) AS total
FROM lagodb_connectors_regress.offload_wide
WHERE payload LIKE 'row-10%';
SELECT count(*) AS rows, sum(measure) AS total
FROM lagodb_connectors_regress.offload_wide
WHERE payload LIKE 'row-10%';

-- A generic parameter is bound per execution of one planned source.
SET plan_cache_mode = force_generic_plan;
PREPARE offload_by_id(integer) AS
SELECT count(*) AS rows, sum(measure) AS total
FROM lagodb_connectors_regress.offload_wide
WHERE id >= $1;
EXPLAIN (COSTS OFF) EXECUTE offload_by_id(3290);
EXECUTE offload_by_id(3290);
EXECUTE offload_by_id(1);
DEALLOCATE offload_by_id;
RESET plan_cache_mode;

-- Grouping and ordering run in one offloaded fragment.
EXPLAIN (COSTS OFF)
SELECT group_key, count(*) AS rows, sum(measure) AS total
FROM lagodb_connectors_regress.offload_wide
WHERE id > 100
GROUP BY group_key
ORDER BY group_key;
SELECT group_key, count(*) AS rows, sum(measure) AS total
FROM lagodb_connectors_regress.offload_wide
WHERE id > 100
GROUP BY group_key
ORDER BY group_key;

-- Dynamic membership row filter (key gap {0, 2}) and compact Decimal payload
-- widening under partial pre-transform filtering in serial execution.
ANALYZE lagodb_connectors_regress.offload_wide;
ANALYZE lagodb_connectors_regress.offload_keys;
SELECT count(*) AS rows, sum(w.measure) AS total
FROM lagodb_connectors_regress.offload_wide AS w
JOIN lagodb_connectors_regress.offload_keys AS k USING (group_key);

SELECT count(*) AS rows, sum(d32) AS sum_d32, sum(d64) AS sum_d64
FROM lagodb_connectors_regress.offload_decimals
WHERE id > 5;

-- Parallel workers lock the relation, rebind the leader's listing and read
-- their split groups. The execution mode, worker count, connector file
-- pruning count, and provider row-filter metrics are stable in ANALYZE output.
CREATE FUNCTION pg_temp.offload_parallelism(
    query text,
    verbose_plan boolean DEFAULT false
) RETURNS SETOF text
LANGUAGE plpgsql AS $$
DECLARE
    ln text;
BEGIN
    FOR ln IN
        EXECUTE format(
            'EXPLAIN (ANALYZE, VERBOSE %s, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF) %s',
            verbose_plan::text, query)
    LOOP
        IF ln ~ 'Execution Mode|Launched Workers|Data Files Pruned|ParallelTableScanExec:|row_filter_rows_(evaluated|pruned):' THEN
            RETURN NEXT btrim(ln);
        END IF;
    END LOOP;
END;
$$;
SET lagodb.query_offload_parallel_min_scan_rows = 0;
SELECT pg_temp.offload_parallelism($$
SELECT group_key, count(*), sum(measure)
FROM lagodb_connectors_regress.offload_wide
WHERE id > 10
GROUP BY group_key
$$);
SELECT group_key, count(*) AS rows, sum(measure) AS total
FROM lagodb_connectors_regress.offload_wide
WHERE id > 10
GROUP BY group_key
ORDER BY group_key;
SELECT pg_temp.offload_parallelism($$
SELECT count(*), sum(w.measure)
FROM lagodb_connectors_regress.offload_wide AS w
JOIN lagodb_connectors_regress.offload_keys AS k USING (group_key)
$$, verbose_plan => true);
SELECT count(*) AS rows, sum(w.measure) AS total
FROM lagodb_connectors_regress.offload_wide AS w
JOIN lagodb_connectors_regress.offload_keys AS k USING (group_key);
RESET lagodb.query_offload_parallel_min_scan_rows;
DROP FUNCTION pg_temp.offload_parallelism(text, boolean);

-- A declaration without a columnar representation keeps the foreign scan.
CREATE FOREIGN TABLE lagodb_connectors_regress.offload_unconstrained (
    id integer, numeric_col numeric
)
SERVER lagodb_connectors_regress_s3
OPTIONS (path :'offload_prefix', format 'parquet');
EXPLAIN (COSTS OFF)
SELECT count(numeric_col) FROM lagodb_connectors_regress.offload_unconstrained;
DROP FOREIGN TABLE lagodb_connectors_regress.offload_unconstrained;

RESET lagodb.query_batch_rows;
RESET lagodb.query_offload_mode;
DROP FOREIGN TABLE lagodb_connectors_regress.offload_decimals;
DROP FOREIGN TABLE lagodb_connectors_regress.offload_keys;
DROP FOREIGN TABLE lagodb_connectors_regress.offload_wide;
DROP FOREIGN TABLE lagodb_connectors_regress.offload_types;
