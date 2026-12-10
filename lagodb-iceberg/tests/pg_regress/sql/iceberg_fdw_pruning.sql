--
-- ICEBERG_FDW_PRUNING
--
-- Native FDW predicate pushdown, cross-spec physical partition pruning,
-- layout-based scan-volume cost estimation, V3 nanosecond timestamp
-- microsecond-bound translation, and foreign scalar predicate truth sets.
--
-- Scope vs. sibling regression suites:
--   * iceberg_fdw_pruning.sql covers foreign Iceberg tables under native FDW
--     with lagodb.query_offload_mode = 'off' (partition evolution pruning,
--     layout costing, V3 nanosecond bounds/parameters, and foreign scalar types
--     including Iceberg fixed-width binary, time, and evolved columns).
--   * iceberg_fdw_reads.sql covers FDW catalog/storage routing, v3 deletion
--     vectors, nested JSONB decoding, basic pushdown plan identity, and
--     stale-plan invalidation.
--   * iceberg_fdw_writes.sql covers FDW DML, COPY, transactions, and
--     write-time validation (including fixed-width binary length checks).
--   * customscan_pushdown.sql and customscan_parameters.sql cover managed
--     Iceberg table (USING iceberg) CustomScan pushdown, pruning, costing,
--     and parameter binding.
--   * query_offload_foreign_tables.sql and query_offload_predicates.sql cover
--     DataFusion query-offload foreign-table pruning and predicate adapters.
--

SELECT rest_uri AS regress_rest_uri
FROM lagodb_regress.object_storage_fixture
\gset

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA iceberg_fdw_pruning;
SET search_path = iceberg_fdw_pruning, public;

\i include/explain_text.sql

CREATE SERVER iceberg_pruning_rest
TYPE 'rest'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (uri :'regress_rest_uri');
CREATE USER MAPPING FOR CURRENT_USER SERVER iceberg_pruning_rest;

SET lagodb.query_offload_mode = 'off';
SET max_parallel_workers_per_gather = 0;

--
-- Physical partition pruning across historical and current partition specs
--

-- The immutable Spark fixture sets write.metadata.metrics.default=none so
-- column min/max bounds and null counts cannot mask a partition-projection
-- regression. Spec 0 partitions by (day(event_date), truncate(2, category));
-- spec 1 adds bucket(4, id).
CREATE FOREIGN TABLE source ()
SERVER iceberg_pruning_rest
OPTIONS (table 'fdw_reads.partition_evolution_v2');

CREATE FOREIGN TABLE inventory ()
SERVER iceberg_pruning_rest
OPTIONS (table 'fdw_reads.partition_pruning_inventory');

-- Confirm both partition specs are populated and carry no column metrics.
SELECT spec_id, file_count, metrics_absent
FROM inventory
WHERE case_name = 'all'
ORDER BY spec_id;

-- Unfiltered baseline: every data file across both specs is selected.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM source',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids FROM source;

-- Historical spec day(event_date) partition.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM source WHERE event_date = DATE ''2024-01-01''',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids
FROM source WHERE event_date = DATE '2024-01-01';

-- Current spec day(event_date) partition.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM source WHERE event_date = DATE ''2024-01-03''',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids
FROM source WHERE event_date = DATE '2024-01-03';

-- Range confined to current spec.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM source WHERE event_date >= DATE ''2024-01-03'' AND event_date < DATE ''2024-01-05''',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids
FROM source
WHERE event_date >= DATE '2024-01-03' AND event_date < DATE '2024-01-05';

-- Cross-spec range spanning historical spec 0 and current spec 1.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM source WHERE event_date >= DATE ''2024-01-02'' AND event_date < DATE ''2024-01-04''',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids
FROM source
WHERE event_date >= DATE '2024-01-02' AND event_date < DATE '2024-01-04';

-- truncate(2, category) across both specs retains truncate-prefix collisions
-- ('alpha' / 'alpine') while pruning unrelated partitions.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM source WHERE category = ''alpha''',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids
FROM source WHERE category = 'alpha';

-- bucket(4, id) exists only in spec 1: historical spec 0 files are kept while
-- non-matching spec 1 buckets are pruned.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM source WHERE id = 4',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids
FROM source WHERE id = 4;

-- NULL partition pruning.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM source WHERE event_date IS NULL',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids
FROM source WHERE event_date IS NULL;

-- A range predicate over a bucket-partitioned column must not prune any file.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM source WHERE id >= 4',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Data Files (Selected|Pruned):|Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids
FROM source WHERE id >= 4;

--
-- Foreign scan layout-only cost estimation
--

-- With PostgreSQL's CPU costs at zero, Foreign Scan run cost is seq_page_cost
-- times the pages expected to be read, so filtered run cost over unfiltered
-- run cost is the estimated scanned fraction (excluding REST startup cost).
-- Unanalyzed day(event_date) selectivity is 1/200, floored to 0.02 by
-- lagodb_iceberg.scan_min_fraction.
CREATE FUNCTION pg_temp.scan_run_cost(query text) RETURNS float8
LANGUAGE plpgsql AS $$
DECLARE
    plan json;
BEGIN
    EXECUTE 'EXPLAIN (FORMAT JSON) ' || query INTO plan;
    RETURN (plan -> 0 -> 'Plan' ->> 'Total Cost')::float8
         - (plan -> 0 -> 'Plan' ->> 'Startup Cost')::float8;
END;
$$;

SET cpu_tuple_cost = 0;
SET cpu_operator_cost = 0;
SELECT round((pg_temp.scan_run_cost(
                  'SELECT id FROM source WHERE event_date = DATE ''2024-01-03''')
              / pg_temp.scan_run_cost('SELECT id FROM source'))::numeric, 4)
       AS scanned_fraction;
RESET cpu_tuple_cost;
RESET cpu_operator_cost;
DROP FUNCTION pg_temp.scan_run_cost(text);

--
-- V3 nanosecond timestamps: microsecond-interval bounds, parameters, and limits
--

CREATE FOREIGN TABLE nanos ()
SERVER iceberg_pruning_rest
OPTIONS (table 'fdw_nanos.rows_v3');

-- Rows 5..7 hold distinct Arrow nanoseconds (0, 1, 999 ns) that all floor to
-- the same PostgreSQL microsecond (1970-01-01 00:00:00).
SELECT id, ts, tz FROM nanos WHERE id BETWEEN 5 AND 7 ORDER BY id;

-- Every comparison translates PG microsecond u to the half-open nanosecond
-- interval [u*1000, (u+1)*1000), including negative epochs (1969-12-31).
-- All rows live in one file; the absence of "Rows Removed by Filter" in text
-- EXPLAIN (ANALYZE, VERBOSE) proves storage filtering removed every excluded
-- row before the conservative PG residual ran.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM nanos WHERE ts = TIMESTAMP ''1969-12-31 23:59:59.999999''',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Filter:|Rows Removed by Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids
FROM nanos WHERE ts = TIMESTAMP '1969-12-31 23:59:59.999999';

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM nanos WHERE ts <> TIMESTAMP ''1970-01-01 00:00:00''',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Filter:|Rows Removed by Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids
FROM nanos WHERE ts <> TIMESTAMP '1970-01-01 00:00:00';

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM nanos WHERE ts < TIMESTAMP ''1970-01-01 00:00:00''',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Filter:|Rows Removed by Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids
FROM nanos WHERE ts < TIMESTAMP '1970-01-01 00:00:00';

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM nanos WHERE ts <= TIMESTAMP ''1969-12-31 23:59:59.999999''',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Filter:|Rows Removed by Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids
FROM nanos WHERE ts <= TIMESTAMP '1969-12-31 23:59:59.999999';

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM nanos WHERE ts > TIMESTAMP ''1969-12-31 23:59:59.999999''',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Filter:|Rows Removed by Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids
FROM nanos WHERE ts > TIMESTAMP '1969-12-31 23:59:59.999999';

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM nanos WHERE ts >= TIMESTAMP ''1970-01-01 00:00:00''',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Filter:|Rows Removed by Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids
FROM nanos WHERE ts >= TIMESTAMP '1970-01-01 00:00:00';

-- Representative timestamptz cases exercise the with_timezone datum path on
-- both zero and negative epochs.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'SELECT id FROM nanos WHERE tz = TIMESTAMPTZ ''1970-01-01 00:00:00+00''',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Filter:|Rows Removed by Filter:|Pushed Filter';
SELECT array_agg(id ORDER BY id) AS ids
FROM nanos WHERE tz = TIMESTAMPTZ '1970-01-01 00:00:00+00';

SELECT array_agg(id ORDER BY id) AS ids
FROM nanos WHERE tz <= TIMESTAMPTZ '1969-12-31 23:59:59.999999+00';

SELECT array_agg(id ORDER BY id) AS ids
FROM nanos WHERE tz > TIMESTAMPTZ '1969-12-31 23:59:59.999999+00';

-- Reversed operands and Boolean composition retain the exact PG truth set.
SELECT array_agg(id ORDER BY id) AS ids
FROM nanos
WHERE (TIMESTAMP '1970-01-01' > ts AND ts >= TIMESTAMP '1969-12-31 23:59:59.999999')
   OR tz >= TIMESTAMPTZ '1970-01-01 00:00:00.000001+00';

-- Generic cached plans (PARAM_EXTERN) retain nanosecond source precision
-- across plan serialization and filter at the storage layer.
SET plan_cache_mode = force_generic_plan;
PREPARE nanos_lookup(timestamp, timestamptz) AS
SELECT coalesce(array_agg(id ORDER BY id), '{}'::integer[]) AS ids
FROM nanos WHERE ts = $1 AND tz = $2;

SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text(
    'EXECUTE nanos_lookup(''1970-01-01'', ''1970-01-01 00:00:00+00'')',
    analyze_plan => true,
    verbose_plan => true
) AS ln
WHERE ln ~ 'Foreign Scan|Filter:|Rows Removed by Filter:|Pushed Filter';

EXECUTE nanos_lookup('1970-01-01', '1970-01-01 00:00:00+00');
EXECUTE nanos_lookup('1969-12-31 23:59:59.999999', '1969-12-31 23:59:59.999999+00');
EXECUTE nanos_lookup(NULL, NULL);

DEALLOCATE nanos_lookup;
RESET plan_cache_mode;

-- Parameterized rescans (PARAM_EXEC) rebind each outer timestamp value.
EXPLAIN (COSTS OFF)
SELECT wanted.label, matched.id
FROM (VALUES ('negative', TIMESTAMP '1969-12-31 23:59:59.999999'),
             ('zero', TIMESTAMP '1970-01-01')) AS wanted(label, ts)
CROSS JOIN LATERAL (
    SELECT id FROM nanos WHERE nanos.ts = wanted.ts OFFSET 0
) AS matched;

SELECT wanted.label, array_agg(matched.id ORDER BY matched.id) AS ids
FROM (VALUES ('negative', TIMESTAMP '1969-12-31 23:59:59.999999'),
             ('zero', TIMESTAMP '1970-01-01')) AS wanted(label, ts)
CROSS JOIN LATERAL (
    SELECT id FROM nanos WHERE nanos.ts = wanted.ts OFFSET 0
) AS matched
GROUP BY wanted.label ORDER BY wanted.label;

-- Out-of-range constants (outside i64 nanoseconds) and +/-infinity abandon
-- storage pruning at bind time and fall back cleanly to the PG residual Filter.
EXPLAIN (COSTS OFF)
SELECT id FROM nanos WHERE ts < TIMESTAMP '2500-01-01';
SELECT array_agg(id ORDER BY id) AS ids
FROM nanos WHERE ts < TIMESTAMP '2500-01-01';

SELECT array_agg(id ORDER BY id) AS ids
FROM nanos WHERE tz > TIMESTAMPTZ '1600-01-01 00:00:00+00';

EXPLAIN (COSTS OFF)
SELECT id FROM nanos WHERE ts > '-infinity'::timestamp AND tz < 'infinity'::timestamptz;
SELECT array_agg(id ORDER BY id) AS ids
FROM nanos WHERE ts > '-infinity'::timestamp AND tz < 'infinity'::timestamptz;

--
-- Foreign scalar predicates and Iceberg-specific types
--

-- Single-file fixture mixing matching, nonmatching, and NULL rows across
-- boolean, binary, UUID, fixed[2], fixed[16], temporal, time, and an evolved
-- optional boolean column absent from the data file.
CREATE FOREIGN TABLE scalars ()
SERVER iceberg_pruning_rest
OPTIONS (table 'fdw_predicates.rows_v2');

-- Boolean bare column, negation, and all six SQL two-valued BooleanTest kinds.
EXPLAIN (COSTS OFF)
SELECT id FROM scalars WHERE flag IS NOT TRUE;

SELECT 'flag' AS pred, array_agg(id ORDER BY id) AS ids FROM scalars WHERE flag
UNION ALL
SELECT 'not_flag', array_agg(id ORDER BY id) FROM scalars WHERE NOT flag
UNION ALL
SELECT 'is_true', array_agg(id ORDER BY id) FROM scalars WHERE flag IS TRUE
UNION ALL
SELECT 'is_not_true', array_agg(id ORDER BY id) FROM scalars WHERE flag IS NOT TRUE
UNION ALL
SELECT 'is_false', array_agg(id ORDER BY id) FROM scalars WHERE flag IS FALSE
UNION ALL
SELECT 'is_not_false', array_agg(id ORDER BY id) FROM scalars WHERE flag IS NOT FALSE
UNION ALL
SELECT 'is_unknown', array_agg(id ORDER BY id) FROM scalars WHERE flag IS UNKNOWN
UNION ALL
SELECT 'is_not_unknown', array_agg(id ORDER BY id) FROM scalars WHERE flag IS NOT UNKNOWN;

-- Variable-length binary (bytea): unsigned byte ordering and prefix length
-- across all six comparison operators plus NULL tests.
EXPLAIN (COSTS OFF)
SELECT id FROM scalars WHERE payload < '\x8000'::bytea;

SELECT '=' AS op, array_agg(id ORDER BY id) AS ids FROM scalars WHERE payload = '\x8000'::bytea
UNION ALL
SELECT '<>', array_agg(id ORDER BY id) FROM scalars WHERE payload <> '\x8000'::bytea
UNION ALL
SELECT '<', array_agg(id ORDER BY id) FROM scalars WHERE payload < '\x8000'::bytea
UNION ALL
SELECT '<=', array_agg(id ORDER BY id) FROM scalars WHERE payload <= '\x8000'::bytea
UNION ALL
SELECT '>', array_agg(id ORDER BY id) FROM scalars WHERE payload > '\x8000'::bytea
UNION ALL
SELECT '>=', array_agg(id ORDER BY id) FROM scalars WHERE payload >= '\x8000'::bytea
UNION ALL
SELECT 'is_null', array_agg(id ORDER BY id) FROM scalars WHERE payload IS NULL
UNION ALL
SELECT 'is_not_null', array_agg(id ORDER BY id) FROM scalars WHERE payload IS NOT NULL;

-- UUID: unsigned high-bit ordering, inequality, NULL, and conservative IN set.
EXPLAIN (COSTS OFF)
SELECT id FROM scalars WHERE key >= '80000000-0000-0000-0000-000000000000'::uuid;

EXPLAIN (COSTS OFF)
SELECT id FROM scalars
WHERE key IN ('80000000-0000-0000-0000-000000000000', '00000000-0000-0000-0000-000000000000');

SELECT '=' AS op, array_agg(id ORDER BY id) AS ids
FROM scalars WHERE key = '80000000-0000-0000-0000-000000000000'::uuid
UNION ALL
SELECT '<>', array_agg(id ORDER BY id)
FROM scalars WHERE key <> '80000000-0000-0000-0000-000000000000'::uuid
UNION ALL
SELECT '<', array_agg(id ORDER BY id)
FROM scalars WHERE key < '80000000-0000-0000-0000-000000000000'::uuid
UNION ALL
SELECT '>=', array_agg(id ORDER BY id)
FROM scalars WHERE key >= '80000000-0000-0000-0000-000000000000'::uuid
UNION ALL
SELECT 'is_null', array_agg(id ORDER BY id)
FROM scalars WHERE key IS NULL
UNION ALL
SELECT 'in', array_agg(id ORDER BY id)
FROM scalars
WHERE key IN ('80000000-0000-0000-0000-000000000000', '00000000-0000-0000-0000-000000000000');

-- Fixed-width binary stays Conservative (PG bytea carries no fixed width):
-- matching-width comparisons filter conservatively; mismatched-width literals
-- abandon pruning at bind time and evaluate via PG Filter. fixed[16] retains
-- binary semantics rather than UUID semantics.
EXPLAIN (VERBOSE, COSTS OFF)
SELECT id FROM scalars WHERE fixed_payload = '\x8000'::bytea;
SELECT array_agg(id ORDER BY id) AS ids
FROM scalars WHERE fixed_payload = '\x8000'::bytea;

EXPLAIN (COSTS OFF)
SELECT id FROM scalars WHERE fixed_payload < '\x80'::bytea;
SELECT array_agg(id ORDER BY id) AS ids
FROM scalars WHERE fixed_payload < '\x80'::bytea;

EXPLAIN (COSTS OFF)
SELECT id FROM scalars
WHERE fixed16_payload = '\x80000000000000000000000000000000'::bytea;
SELECT array_agg(id ORDER BY id) AS ids
FROM scalars
WHERE fixed16_payload = '\x80000000000000000000000000000000'::bytea;

-- Conservative temporal inequality (<>) and Iceberg TIME (admits only null
-- tests; ordered/equality comparisons remain residual).
EXPLAIN (COSTS OFF)
SELECT id FROM scalars WHERE day <> DATE '2000-01-01';
SELECT array_agg(id ORDER BY id) AS ids
FROM scalars WHERE day <> DATE '2000-01-01';

EXPLAIN (COSTS OFF)
SELECT id FROM scalars WHERE stamp <> TIMESTAMP '2000-01-01';
SELECT array_agg(id ORDER BY id) AS ids
FROM scalars WHERE stamp <> TIMESTAMP '2000-01-01';

EXPLAIN (COSTS OFF)
SELECT id FROM scalars WHERE instant <> TIMESTAMPTZ '2000-01-01+00';
SELECT array_agg(id ORDER BY id) AS ids
FROM scalars WHERE instant <> TIMESTAMPTZ '2000-01-01+00';

EXPLAIN (COSTS OFF)
SELECT id FROM scalars WHERE clock IS NULL;
SELECT array_agg(id ORDER BY id) AS ids FROM scalars WHERE clock IS NULL;

EXPLAIN (COSTS OFF)
SELECT id FROM scalars WHERE clock IS NOT NULL;
SELECT array_agg(id ORDER BY id) AS ids FROM scalars WHERE clock IS NOT NULL;

EXPLAIN (COSTS OFF)
SELECT id FROM scalars WHERE clock = TIME '12:00:00';
SELECT array_agg(id ORDER BY id) AS ids FROM scalars WHERE clock = TIME '12:00:00';

-- Schema-evolved optional boolean column absent from older data files reads as
-- NULL under both IS TRUE and IS NOT TRUE pushdown.
EXPLAIN (COSTS OFF)
SELECT id FROM scalars WHERE later_flag IS TRUE;
SELECT coalesce(array_agg(id ORDER BY id), '{}'::integer[]) AS ids
FROM scalars WHERE later_flag IS TRUE;

EXPLAIN (COSTS OFF)
SELECT id FROM scalars WHERE later_flag IS NOT TRUE;
SELECT array_agg(id ORDER BY id) AS ids
FROM scalars WHERE later_flag IS NOT TRUE;

--
-- Cleanup
--

RESET max_parallel_workers_per_gather;
RESET lagodb.query_offload_mode;
RESET search_path;

DROP SCHEMA iceberg_fdw_pruning CASCADE;
DROP SERVER iceberg_pruning_rest CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
