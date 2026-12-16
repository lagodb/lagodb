--
-- PARTITIONED_SCAN
--
-- Managed Iceberg partitioned-table reads, typed transform lowering and fanout
-- roundtrips, partition/metrics pruning and predicate pushdown, composite-spec
-- pruning and IN/OR residual split, generic prepared-plan rebinding, LATERAL
-- parameterized rescans, native Table AM SeqScan fallback, constraint
-- exclusion, and native-index join-cost invariance.
--
-- Scope vs. sibling regression suites:
--   * partitioned_scan.sql covers managed partitioned Iceberg tables (USING
--     iceberg with PARTITION BY) under CustomScan and native SeqScan with
--     lagodb.query_offload_mode = 'off'.
--   * partitioned_table.sql covers managed partitioned DDL, partition-spec
--     introspection, COPY routing, and DML.
--   * customscan_pushdown.sql and customscan_parameters.sql cover unpartitioned
--     managed table pushdown, costing, and parameter binding.
--   * parallel_scans.sql covers native parallel Gather/Gather Merge scans on
--     partitioned tables.
--   * iceberg_fdw_pruning.sql covers foreign Iceberg table cross-spec pruning
--     with column metrics disabled (managed counts here include both partition
--     and column-metrics pruning).
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;

CREATE SCHEMA partitioned_scan_test;
SET search_path = partitioned_scan_test, public;

SET lagodb.query_offload_mode = 'off';
SET lagodb.customscan_mode = 'force';
SET max_parallel_workers_per_gather = 0;

\i include/explain_text.sql

-- Minimal dynamic query evaluator for the 33-table data-driven matrix below;
-- EXPLAIN JSON comes from the shared include/explain_text.sql helper.
CREATE FUNCTION pg_temp.eval_jsonb(query text) RETURNS jsonb
LANGUAGE plpgsql AS $$
DECLARE
    result jsonb;
BEGIN
    EXECUTE query INTO result;
    RETURN result;
END;
$$;

--
-- Transform x type fanout write, roundtrip, and equality/residual pruning
--

CREATE TEMP TABLE partition_read_cases (
    case_name text,
    sql_type text,
    first_value text,
    second_value text,
    partition_key text,
    comparison_matrix boolean,
    null_matrix boolean
);

-- UUID identity partitions are rejected at DDL time (covered in
-- partitioned_table.sql). Every pair of bucket values hashes to two distinct
-- buckets. All 33 supported (transform, type) pairs exercise fanout write,
-- full-table roundtrip, and equality + column-filter + residual composition;
-- comparison_matrix and null_matrix select representative transform families
-- for the multi-operator pruning matrix.
INSERT INTO partition_read_cases VALUES
    ('bucket_int2', 'smallint', '-7', '9', 'HASH (part_key)', false, false),
    ('bucket_int4', 'integer', '-7', '9', 'HASH (part_key)', false, true),
    ('bucket_int8', 'bigint', '9000000000', '9000000001', 'HASH (part_key)', false, false),
    ('bucket_decimal', 'numeric(10,2)', '-12.34', '56.78', 'HASH (part_key)', false, false),
    ('bucket_text', 'text COLLATE "C"', 'north', 'south', 'HASH (part_key)', false, false),
    ('bucket_varchar', 'varchar(12) COLLATE "C"', 'north', 'south', 'HASH (part_key)', false, false),
    ('bucket_date', 'date', '1969-12-31', '2024-01-02', 'HASH (part_key)', false, false),
    ('bucket_time', 'time', '00:00:00.123456', '23:59:59.999999', 'HASH (part_key)', false, true),
    ('bucket_timestamp', 'timestamp', '1969-12-31 23:59:59.123456', '2024-01-02 12:00:00', 'HASH (part_key)', false, false),
    ('bucket_timestamptz', 'timestamptz', '2024-01-01 01:00:00+08', '2024-01-02 12:00:00-05', 'HASH (part_key)', false, false),
    ('bucket_binary', 'bytea', '\x0001', '\x00ff', 'HASH (part_key)', false, false),
    ('bucket_uuid', 'uuid', '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0000-000000000002', 'HASH (part_key)', false, true),
    ('identity_bool', 'boolean', 'true', 'false', 'LIST (part_key)', false, true),
    ('identity_int2', 'smallint', '-7', '9', 'LIST (part_key)', false, false),
    ('identity_int4', 'integer', '-7', '9', 'LIST (part_key)', true, true),
    ('identity_int8', 'bigint', '9000000000', '9000000001', 'LIST (part_key)', false, false),
    ('identity_decimal', 'numeric(10,2)', '-12.34', '56.78', 'LIST (part_key)', true, false),
    ('identity_text', 'text COLLATE "C"', 'east', 'west', 'LIST (part_key)', true, false),
    ('identity_varchar', 'varchar(12) COLLATE "C"', 'east', 'west', 'LIST (part_key)', false, false),
    ('identity_date', 'date', '1969-12-31', '2024-01-02', 'LIST (part_key)', true, false),
    ('identity_time', 'time', '00:00:00.123456', '23:59:59.999999', 'LIST (part_key)', false, true),
    ('identity_timestamp', 'timestamp', '1969-12-31 23:59:59.123456', '2024-01-02 12:00:00', 'LIST (part_key)', true, false),
    ('identity_timestamptz', 'timestamptz', '2024-01-01 01:00:00+08', '2024-01-02 12:00:00-05', 'LIST (part_key)', true, false),
    ('identity_binary', 'bytea', '\x0001', '\x00ff', 'LIST (part_key)', false, true),
    ('range_date', 'date', '1969-12-31', '2024-01-02', 'RANGE (part_key)', true, true),
    ('timestamp_year', 'timestamp', '1969-12-31 23:59:59.123456', '2024-01-02 12:00:00', 'RANGE ((date_trunc(''year'', part_key)))', true, true),
    ('timestamp_month', 'timestamp', '1969-12-31 23:59:59.123456', '2024-01-02 12:00:00', 'RANGE ((date_trunc(''month'', part_key)))', true, false),
    ('timestamp_day', 'timestamp', '1969-12-31 23:59:59.123456', '2024-01-02 12:00:00', 'RANGE ((date_trunc(''day'', part_key)))', true, false),
    ('timestamp_hour', 'timestamp', '1969-12-31 23:59:59.123456', '2024-01-02 12:00:00', 'RANGE ((date_trunc(''hour'', part_key)))', false, false),
    ('timestamptz_year', 'timestamptz', '1969-12-31 23:30:00-02', '2024-01-02 12:00:00+08', 'RANGE ((date_trunc(''year'', part_key, ''UTC'')))', false, false),
    ('timestamptz_month', 'timestamptz', '1969-12-31 23:30:00-02', '2024-01-02 12:00:00+08', 'RANGE ((date_trunc(''month'', part_key, ''UTC'')))', false, false),
    ('timestamptz_day', 'timestamptz', '1969-12-31 23:30:00-02', '2024-01-02 12:00:00+08', 'RANGE ((date_trunc(''day'', part_key, ''UTC'')))', true, false),
    ('timestamptz_hour', 'timestamptz', '1969-12-31 23:30:00-02', '2024-01-02 12:00:00+08', 'RANGE ((date_trunc(''hour'', part_key, ''UTC'')))', true, true);

-- One unsorted fanout INSERT per table, including repeated keys and NULL.
SELECT format(
    'CREATE TABLE partitioned_scan_test.%1$I (id integer, part_key %2$s, payload text)
     PARTITION BY %3$s USING iceberg;
INSERT INTO partitioned_scan_test.%1$I VALUES
    (1, %4$L::%2$s, ''first''), (2, %5$L::%2$s, ''keep2''),
    (0, %5$L::%2$s, ''keep0''), (3, %4$L::%2$s, ''keep3''),
    (5, %5$L::%2$s, ''drop''), (4, NULL, ''empty'');',
    case_name, sql_type, partition_key, second_value, first_value)
FROM partition_read_cases ORDER BY case_name
\gexec

-- Display lowered transform/source identity, unfiltered file count (3 files),
-- and exact 6-row multiset roundtrip (0 mismatches via bidirectional EXCEPT ALL)
-- for every supported (transform, type) pair.
SELECT case_name,
       metadata->'partition-specs'->0->'fields'->0->>'transform' AS transform,
       metadata->'partition-specs'->0->'fields'->0->>'source-id' AS source_id,
       jsonb_path_query_first(plan,
           '$[0].Plan.** ? (@."Node Type" == "Custom Scan" && @."Custom Plan Provider" == "lagodb-iceberg")')
           ->>'Data Files Selected' AS files,
       (mismatches #>> '{}')::integer AS mismatches
FROM partition_read_cases
CROSS JOIN LATERAL pg_temp.explain_json(format(
    'SELECT id FROM partitioned_scan_test.%I', case_name)) AS explained(plan)
CROSS JOIN LATERAL pg_temp.eval_jsonb(format(
    'WITH expected(id, part_key, payload) AS (
         VALUES
             (0, %2$L::%3$s, ''keep0''),
             (1, %4$L::%3$s, ''first''),
             (2, %2$L::%3$s, ''keep2''),
             (3, %4$L::%3$s, ''keep3''),
             (4, NULL::%3$s, ''empty''),
             (5, %2$L::%3$s, ''drop'')
     )
     SELECT to_jsonb(count(*)) FROM (
         (SELECT id, part_key, payload FROM partitioned_scan_test.%1$I EXCEPT ALL TABLE expected)
         UNION ALL
         (TABLE expected EXCEPT ALL SELECT id, part_key, payload FROM partitioned_scan_test.%1$I)
     ) AS diff',
    case_name, first_value, sql_type, second_value)) AS checked(mismatches)
JOIN iceberg.iceberg_metadata ON relid = format('partitioned_scan_test.%I', case_name)::regclass
CROSS JOIN LATERAL (SELECT pg_read_file(metadata_location)::jsonb AS metadata) AS file
ORDER BY case_name;

-- Partition-key equality, an ordinary pushed column, and a PG residual compose.
-- In the selected partition's single file, id=0 passes the residual but fails
-- id >= 2; id=5 passes id >= 2 but fails the residual; only id=2 survives.
-- PostgreSQL simplifies `boolean = true` to a bare `part_key` reference; time
-- comparisons are not pushed (3 files).
SELECT case_name, scan->>'Data Files Selected' AS files,
       strpos(pushed, 'part_key') > 0
           AND (sql_type = 'boolean' OR strpos(pushed, ' = ') > 0) AS partition_pushed,
       strpos(pushed, 'id >= 2') > 0 AS id_pushed,
       coalesce(strpos(scan->>'Filter', 'length'), 0) > 0 AS pg_residual,
       ids
FROM partition_read_cases
CROSS JOIN LATERAL pg_temp.explain_json(format(
    'SELECT id FROM partitioned_scan_test.%I
     WHERE part_key = %L::%s AND id >= 2 AND length(payload) = 5',
    case_name, first_value, sql_type)) AS explained(plan)
CROSS JOIN LATERAL jsonb_path_query_first(plan,
    '$[0].Plan.** ? (@."Node Type" == "Custom Scan" && @."Custom Plan Provider" == "lagodb-iceberg")') AS selected(scan)
CROSS JOIN LATERAL concat_ws(' ', scan #>> '{LagoDB Pushdown,Pushed Filter Exact}',
                                scan #>> '{LagoDB Pushdown,Pushed Filter Conservative}') AS filters(pushed)
CROSS JOIN LATERAL pg_temp.eval_jsonb(format(
    'SELECT jsonb_agg(id ORDER BY id) FROM partitioned_scan_test.%I
     WHERE part_key = %L::%s AND id >= 2 AND length(payload) = 5',
    case_name, first_value, sql_type)) AS results(ids)
ORDER BY case_name;

--
-- Representative operator and NULL pruning across transform families
--

-- Non-injective temporal transforms (year/month/day/hour) push <> but cannot
-- prune partitions on inequality (3 files); identity <> prunes the matching
-- partition and retains the other value plus the NULL file (2 files).
-- Ordered comparisons select 1 file; IS NULL selects 1 and IS NOT NULL selects
-- 2 (including time, whose equality is not pushed but NULL tests are).
WITH predicates AS (
    SELECT c.case_name, o.ordinal, o.operator,
           format('part_key %s %L::%s', o.operator, o.value, c.sql_type) AS predicate
    FROM partition_read_cases c
    CROSS JOIN LATERAL (VALUES
        (1, '=', first_value), (2, '<', second_value), (3, '<=', first_value),
        (4, '>', first_value), (5, '>=', second_value), (6, '<>', first_value)
    ) AS o(ordinal, operator, value)
    WHERE comparison_matrix
    UNION ALL
    SELECT c.case_name, o.ordinal, o.operator, 'part_key ' || o.operator
    FROM partition_read_cases c
    CROSS JOIN (VALUES (7, 'IS NULL'), (8, 'IS NOT NULL')) AS o(ordinal, operator)
    WHERE null_matrix
)
SELECT case_name, operator, scan->>'Data Files Selected' AS files,
       strpos(pushed, 'part_key') > 0 AS partition_pushed,
       strpos(pushed, ' ' || operator || ' ') > 0
           OR (operator IN ('IS NULL', 'IS NOT NULL') AND strpos(pushed, operator) > 0) AS operator_pushed,
       ids
FROM predicates
CROSS JOIN LATERAL pg_temp.explain_json(format(
    'SELECT id FROM partitioned_scan_test.%I WHERE %s', case_name, predicate)) AS explained(plan)
CROSS JOIN LATERAL jsonb_path_query_first(plan,
    '$[0].Plan.** ? (@."Node Type" == "Custom Scan" && @."Custom Plan Provider" == "lagodb-iceberg")') AS selected(scan)
CROSS JOIN LATERAL concat_ws(' ', scan #>> '{LagoDB Pushdown,Pushed Filter Exact}',
                                scan #>> '{LagoDB Pushdown,Pushed Filter Conservative}') AS filters(pushed)
CROSS JOIN LATERAL pg_temp.eval_jsonb(format(
    'SELECT jsonb_agg(id ORDER BY id) FROM partitioned_scan_test.%I WHERE %s',
    case_name, predicate)) AS results(ids)
ORDER BY case_name, ordinal;

--
-- Generic prepared plans, LATERAL rescans, and infinite temporal sets
--

-- Generic plans must rebind exact integer and conservative date filters.
SET plan_cache_mode = force_generic_plan;

PREPARE partition_read_int(integer) AS
SELECT id FROM identity_int4 WHERE part_key = $1 ORDER BY id;
EXPLAIN (VERBOSE, COSTS OFF) EXECUTE partition_read_int(-7);
EXECUTE partition_read_int(-7);
EXECUTE partition_read_int(9);
EXECUTE partition_read_int(NULL);
DEALLOCATE partition_read_int;

PREPARE partition_read_date(date) AS
SELECT id FROM range_date WHERE part_key = $1 ORDER BY id;
EXPLAIN (VERBOSE, COSTS OFF) EXECUTE partition_read_date(DATE '1969-12-31');
EXECUTE partition_read_date(DATE '1969-12-31');
EXECUTE partition_read_date(DATE '2024-01-02');
EXECUTE partition_read_date(NULL);
DEALLOCATE partition_read_date;

-- `= ANY` binds its whole array as one value, NULL elements and a NULL array
-- included. PostgreSQL still evaluates the exact qual on the selected files.
PREPARE partition_read_any(integer[]) AS
SELECT id FROM identity_int4 WHERE part_key = ANY ($1) ORDER BY id;
EXECUTE partition_read_any('{-7,NULL}');
EXECUTE partition_read_any(NULL);
DEALLOCATE partition_read_any;

RESET plan_cache_mode;

-- Repeated outer keys and NULL exercise parameterized LATERAL rescans.
SELECT wanted.ordinal, matched.id
FROM (VALUES (1, 9), (2, -7), (3, 9), (4, NULL)) AS wanted(ordinal, part_key)
CROSS JOIN LATERAL (
    SELECT id FROM identity_int4 AS t
    WHERE t.part_key = wanted.part_key OFFSET 0
) AS matched
ORDER BY wanted.ordinal, matched.id;

-- An infinite element cannot bind, so the set stops pruning and PostgreSQL decides.
SELECT id FROM range_date
WHERE part_key IN (DATE '1969-12-31', 'infinity')
ORDER BY id;

--
-- Composite partition pruning and IN/OR residual split
--

-- A composite spec prunes on each field and on both together. id 5 lies inside
-- the id range of the east file holding ids 1 and 10, so only the bucket field,
-- and not column metrics, excludes that file. A set prunes the same way; NOT IN
-- is not pushed and reads every file.
CREATE TABLE composite (
    id integer,
    region text COLLATE "C",
    payload text
) PARTITION BY LIST (region, iceberg.bucket(4, id)) USING iceberg;

INSERT INTO composite VALUES
    (1, 'east', 'a'), (10, 'east', 'b'), (5, 'east', 'c'),
    (1, 'west', 'd'), (5, 'west', 'e');

SELECT predicate, scan->>'Data Files Selected' AS files,
       scan->>'Data Files Pruned' AS pruned, ids
FROM (VALUES (1, 'region = ''east'''), (2, 'id = 5'),
             (3, 'region = ''east'' AND id = 5'),
             (4, 'id IN (5, 6)'), (5, 'id = ANY (ARRAY[5, NULL])'),
             (6, 'region IN (''east'', ''mid'')'),
             (7, 'id NOT IN (1, 5)')) AS p(ordinal, predicate)
CROSS JOIN LATERAL pg_temp.explain_json(format(
    'SELECT id FROM partitioned_scan_test.composite WHERE %s', predicate)) AS explained(plan)
CROSS JOIN LATERAL jsonb_path_query_first(plan,
    '$[0].Plan.** ? (@."Node Type" == "Custom Scan" && @."Custom Plan Provider" == "lagodb-iceberg")') AS selected(scan)
CROSS JOIN LATERAL pg_temp.eval_jsonb(format(
    'SELECT jsonb_agg(id ORDER BY id) FROM partitioned_scan_test.composite WHERE %s',
    predicate)) AS results(ids)
ORDER BY ordinal;

-- The Arrow reader never evaluates a set. An AND keeps its other children for
-- the reader, and an OR needs every branch. So PostgreSQL removes id 10 in the
-- first and last cases, where the reader has nothing to apply, and no row in the
-- second, where the reader applies payload = 'a' OR payload = 'e'.
SELECT predicate, (scan->>'Rows Removed by Filter')::integer AS residual_removed, ids
FROM (VALUES (1, 'id IN (1, 5)'),
             (2, '(id IN (1, 6) AND payload = ''a'') OR (id IN (5, 6) AND payload = ''e'')'),
             (3, 'id IN (1, 5) OR payload = ''e''')) AS p(ordinal, predicate)
CROSS JOIN LATERAL pg_temp.explain_json(format(
    'SELECT id FROM partitioned_scan_test.composite WHERE %s', predicate)) AS explained(plan)
CROSS JOIN LATERAL jsonb_path_query_first(plan,
    '$[0].Plan.** ? (@."Node Type" == "Custom Scan" && @."Custom Plan Provider" == "lagodb-iceberg")') AS selected(scan)
CROSS JOIN LATERAL pg_temp.eval_jsonb(format(
    'SELECT jsonb_agg(id ORDER BY id) FROM partitioned_scan_test.composite WHERE %s',
    predicate)) AS results(ids)
ORDER BY ordinal;

--
-- Native Table AM SeqScan fallback, constraint exclusion, and join costing
--

-- A partitioned table plans like an ordinary one: with optional CustomScan off,
-- SeqScan reads it through the table AM and no Custom Scan selects files.
SET lagodb.customscan_mode = 'off';
EXPLAIN (COSTS OFF)
SELECT id FROM identity_int4 WHERE part_key = -7;
SELECT id FROM identity_int4 WHERE part_key = -7 ORDER BY id;

RESET max_parallel_workers_per_gather;
RESET lagodb.customscan_mode;

CREATE TABLE part_t (
    id integer,
    region text,
    label text
) PARTITION BY LIST (region) USING iceberg;
INSERT INTO part_t
VALUES (10, 'east', 'a'), (20, 'west', 'b'), (40, 'west', 'd');

-- Constraint exclusion returns no rows and leaves UPDATE/DELETE unchanged.
SELECT id FROM part_t WHERE FALSE;
UPDATE part_t SET label = 'unexpected' WHERE FALSE RETURNING id;
DELETE FROM part_t WHERE FALSE RETURNING id;
SELECT id, label FROM part_t ORDER BY id;

-- A native index's parameterized cost must not depend on whether the managed
-- partitioned table is sized before or after it in range-table order.
CREATE TABLE native_lookup (id integer PRIMARY KEY, payload text);
INSERT INTO native_lookup
SELECT id, 'native-' || id FROM generate_series(1, 10000) AS id;
ANALYZE native_lookup;

BEGIN;
SET LOCAL enable_seqscan = off;
SET LOCAL enable_bitmapscan = off;
SET LOCAL enable_indexonlyscan = off;
SET LOCAL enable_hashjoin = off;
SET LOCAL enable_mergejoin = off;

-- Compare original JSON costs without putting unstable estimates in expected.
SELECT native_index->>'Index Cond' IS NOT NULL AS native_first_parameterized,
       partitioned_index->>'Index Cond' IS NOT NULL AS partitioned_first_parameterized,
       native_index->'Total Cost' = partitioned_index->'Total Cost' AS costs_match
FROM pg_temp.explain_json(
    'SELECT n.payload
     FROM partitioned_scan_test.native_lookup n JOIN partitioned_scan_test.part_t r
     ON n.id = r.id', '') AS native_first(plan)
CROSS JOIN pg_temp.explain_json(
    'SELECT n.payload
     FROM partitioned_scan_test.part_t r JOIN partitioned_scan_test.native_lookup n
     ON n.id = r.id', '') AS partitioned_first(plan)
CROSS JOIN LATERAL jsonb_path_query_first(native_first.plan,
    '$[0].Plan.** ? (@."Node Type" == "Index Scan" && @."Alias" == "n")') AS native_scan(native_index)
CROSS JOIN LATERAL jsonb_path_query_first(partitioned_first.plan,
    '$[0].Plan.** ? (@."Node Type" == "Index Scan" && @."Alias" == "n")') AS partitioned_scan(partitioned_index);

ROLLBACK;

--
-- Cleanup
--

RESET lagodb.query_offload_mode;
RESET search_path;

DROP TABLE partition_read_cases;
DROP FUNCTION pg_temp.eval_jsonb(text);
DROP FUNCTION pg_temp.explain_json(text, text);
DROP FUNCTION pg_temp.explain_text(text, boolean, boolean, boolean, boolean, boolean);
DROP SCHEMA partitioned_scan_test CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
