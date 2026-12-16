--
-- TYPE_CONVERSION
--
-- Managed Iceberg read/write type conversion: primitive scalars, TOAST
-- detoasting and binary edge cases, specialized flat arrays (NativeList) and
-- linear-array guards, fixed-precision numeric boundaries and canonical
-- storage layout, negative and scale-exceeds-precision numeric typmods,
-- double-precision numeric fallback with domain/composite preservation,
-- temporal epoch/timezone/end-of-day/infinity boundaries, nested composites
-- and portable text-I/O adapters across native and query-offload output paths,
-- multi-batch reuse, object-ID stability, and extension-owned hstore.
--
-- Scope vs. sibling regression suites:
--   * type_conversion.sql covers managed Iceberg scalar, array, composite,
--     domain, extension, temporal, numeric, and binary read/write codecs,
--     value-range write rejections, and query-offload nested output conversion.
--   * table_ddl.sql covers managed DDL column-type admission guards
--     (int2vector, oidvector, money, incompatible composites) and
--     LIKE/inheritance numeric normalization.
--   * schema_ddl.sql covers managed schema evolution and enum/composite type
--     dependency DDL guards.
--   * iceberg_fdw_reads.sql, iceberg_fdw_writes.sql, and
--     iceberg_fdw_schema.sql cover foreign Iceberg type contracts, JSONB-mapped
--     nested types, and V3 nanosecond timestamps.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA type_conversion_test;
SET search_path = type_conversion_test, public;

--
-- Primitive scalar types, binary edge cases, and TOAST detoasting
--

CREATE TABLE iceberg_all_primitives (
    id integer,
    b boolean,
    si smallint,
    i integer,
    bi bigint,
    r real,
    dp double precision,
    num_spec numeric(12, 4),
    t text,
    vc varchar(20),
    c char(10),
    n name,
    j json,
    jb jsonb,
    d date,
    tm time,
    ts timestamp,
    tstz timestamptz,
    u uuid,
    by bytea
) USING iceberg;

INSERT INTO iceberg_all_primitives VALUES
    (
        1,
        true,
        32767,
        2147483647,
        9223372036854775807,
        3.14159,
        2.718281828459,
        12345678.1234,
        'text value',
        'varchar value',
        'char val',
        'name_value',
        '{"json_key": "val", "json_key": "dup"}',
        '{"jsonb_key": "val"}',
        '2024-01-01',
        '12:34:56.789',
        '2024-01-01 12:34:56.789',
        '2024-01-01 12:34:56.789+00',
        'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11',
        '\xdeadbeef'
    ),
    (
        2,
        false,
        -32768,
        -2147483648,
        -9223372036854775808,
        '-0',
        '-Infinity',
        -12345678.1234,
        '',
        '',
        '',
        '',
        '[]',
        '{}',
        '1969-12-31',
        '00:00:00',
        '1970-01-01 00:00:00',
        '1970-01-01 00:00:00+00',
        '00000000-0000-0000-0000-000000000000',
        '\x'
    ),
    (
        3,
        NULL,
        0,
        0,
        0,
        'Infinity',
        'NaN',
        0,
        NULL,
        NULL,
        NULL,
        NULL,
        NULL,
        NULL,
        NULL,
        NULL,
        NULL,
        NULL,
        NULL,
        NULL
    );

INSERT INTO iceberg_all_primitives (id) VALUES (4);

-- Distinguish NULL from empty string and empty bytea (as in PG18 strings.sql).
\pset null '\\N'

SELECT id, b, si, i, bi, r, dp, num_spec
FROM iceberg_all_primitives
ORDER BY id;

SELECT id, t, vc, c, n, j::text AS j, jb::text AS jb
FROM iceberg_all_primitives
ORDER BY id;

SELECT id, d, tm, ts, tstz, u, encode(by, 'hex') AS by_hex
FROM iceberg_all_primitives
ORDER BY id;

DROP TABLE iceberg_all_primitives;

-- Binary payloads with empty strings, NUL bytes, and high bytes round-trip cleanly.
CREATE TABLE iceberg_binary_round_trip (
    label text,
    payload bytea
) USING iceberg;

INSERT INTO iceberg_binary_round_trip VALUES
    ('empty',           '\x'),
    ('null_payload',    NULL),
    ('one_byte',        '\x00'),
    ('with_nul_middle', '\x01020003fe'),
    ('all_high',        '\xfffefdfcfb');

SELECT label, encode(payload, 'hex') AS payload_hex
FROM iceberg_binary_round_trip
ORDER BY label;

\pset null ''

DROP TABLE iceberg_binary_round_trip;

-- Out-of-line heap values are detoasted before they are written.
CREATE TABLE toast_source (b bytea);
ALTER TABLE toast_source ALTER COLUMN b SET STORAGE EXTERNAL;
INSERT INTO toast_source VALUES (decode(repeat('ab', 8000), 'hex'));
CREATE TABLE iceberg_toast_target (b bytea) USING iceberg;
INSERT INTO iceberg_toast_target SELECT b FROM toast_source;
SELECT octet_length(t.b) AS bytes, md5(t.b) AS digest, t.b = s.b AS same
FROM iceberg_toast_target AS t, toast_source AS s;
DROP TABLE iceberg_toast_target, toast_source;

--
-- Specialized flat arrays (NativeList) and linear-array guards
--

CREATE TABLE iceberg_all_arrays (
    id integer,
    b_arr boolean[],
    i2_arr smallint[],
    i4_arr integer[],
    i8_arr bigint[],
    f4_arr real[],
    f8_arr double precision[],
    t_arr text[],
    vc_arr varchar(20)[],
    c_arr char(6)[],
    n_arr name[],
    j_arr json[]
) USING iceberg;

INSERT INTO iceberg_all_arrays VALUES
    (
        1,
        '{true, false, NULL}',
        '{-32768, 32767, NULL}',
        '{-2147483648, 2147483647, NULL}',
        '{-9223372036854775808, 9223372036854775807, NULL}',
        '{1.1, 3.14, NULL}',
        '{1.111, 2.718281828, NULL}',
        '{"first", "second", NULL}',
        '{"vc_one", "vc_two", NULL}',
        '{"ab", "abcdef", NULL}',
        '{"name_a", "name_b", NULL}',
        ARRAY['{"k": 1, "k": 2}'::json, NULL, 'null'::json]
    ),
    -- Consecutive non-empty, NULL-free variable-length arrays exercise
    -- NativeList offset slicing and ArrayDatumBuffer reuse across rows.
    (
        2,
        '{true, false, true}',
        '{1, 2, 3, 4}',
        '{10, 20, 30, 40}',
        '{1000000000000, 2000000000000}',
        '{1.1, 2.2, 3.3}',
        '{1.111, 2.222}',
        '{"apple", "banana", "cherry"}',
        '{"v1", "v2", "v3"}',
        '{"x", "yy"}',
        '{"n1", "n2", "n3"}',
        ARRAY['{"a":1}'::json, '{"b":2}'::json]
    ),
    (
        3,
        '{false}',
        '{7}',
        '{100}',
        '{1, 2, 3, 4, 5}',
        '{3.14}',
        '{2.718281828, 3.141592653}',
        '{"dog", "cat"}',
        '{"solo"}',
        '{"z"}',
        '{"only"}',
        ARRAY['[1,2,3]'::json]
    ),
    (4, '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}');

INSERT INTO iceberg_all_arrays (id) VALUES (5);

\pset null '\\N'
SELECT id, b_arr, i2_arr, i4_arr, i8_arr, f4_arr, f8_arr
FROM iceberg_all_arrays
ORDER BY id;

SELECT id, t_arr, vc_arr, c_arr, n_arr, j_arr::text AS j_arr
FROM iceberg_all_arrays
ORDER BY id;

-- Exercise PostgreSQL array element subscripting and ANY predicates over read arrays.
SELECT id, i4_arr[1] AS first_i4, t_arr[2] AS second_text
FROM iceberg_all_arrays
ORDER BY id;
\pset null ''

SELECT id
FROM iceberg_all_arrays
WHERE 'apple' = ANY (t_arr)
ORDER BY id;

-- Arrow lists require 1-D PostgreSQL arrays with lower bound 1 (NativeList path).
INSERT INTO iceberg_all_arrays (id, i4_arr) VALUES (6, ARRAY[[1, 2], [3, 4]]);
INSERT INTO iceberg_all_arrays (id, i4_arr) VALUES (7, '[0:1]={10,20}'::integer[]);

DROP TABLE iceberg_all_arrays;

-- Generic List path enforces the same 1-D lower-bound-1 contract.
CREATE TABLE iceberg_generic_array_guard (dates date[]) USING iceberg;
INSERT INTO iceberg_generic_array_guard
VALUES (ARRAY[[DATE '2024-01-01'], [DATE '2024-01-02']]);
INSERT INTO iceberg_generic_array_guard
VALUES ('[0:1]={2024-01-01,2024-01-02}'::date[]);
DROP TABLE iceberg_generic_array_guard;

--
-- Fixed-precision numeric boundaries and canonical storage layout
--

-- Cover 38-digit maxima/minima, non-zero NBASE scale padding, smallest scale
-- magnitudes, and 10+1 partial NBASE groups (numeric(38, 1)).
CREATE TABLE iceberg_numeric_edge (
    label text,
    n38_18 numeric(38, 18),
    n38_0  numeric(38, 0),
    n38_37 numeric(38, 37),
    n38_1  numeric(38, 1)
) USING iceberg;

INSERT INTO iceberg_numeric_edge VALUES
    (
        'pos_max',
        12345678901234567890.123456789012345678,
        12345678901234567890123456789012345678,
        0.1234567890123456789012345678901234567,
        9999999999999999999999999999999999999.9
    ),
    (
        'neg_max',
        -12345678901234567890.123456789012345678,
        -99999999999999999999999999999999999999,
        -0.1234567890123456789012345678901234567,
        -9999999999999999999999999999999999999.9
    ),
    (
        'pos_smallest_scale',
        0.000000000000000001,
        0,
        0.0000000000000000000000000000000000001,
        0.1
    ),
    (
        'neg_smallest_scale',
        -0.000000000000000001,
        -1,
        -0.0000000000000000000000000000000000001,
        -0.1
    );

SELECT label, n38_18, n38_0
FROM iceberg_numeric_edge
ORDER BY label;

SELECT label, n38_37, n38_1
FROM iceberg_numeric_edge
ORDER BY label;

-- PostgreSQL accepts NaN for constrained numeric typmods, so the Decimal128
-- writer rejects non-finite values explicitly.
INSERT INTO iceberg_numeric_edge (label, n38_18) VALUES ('nan', 'NaN');

DROP TABLE iceberg_numeric_edge;

-- Directly constructed NUMERIC values match PostgreSQL's canonical layout
-- (no trailing zero NBASE digits).
CREATE TABLE iceberg_numeric_codec_canonical (
    label text,
    n     numeric(15, 2)
) USING iceberg;

INSERT INTO iceberg_numeric_codec_canonical VALUES
    ('integral', 1.00),
    ('negative', -12.50),
    ('trailing_zero', 100.00),
    ('zero', 0.00);

SELECT label,
       n,
       pg_column_size(n) AS actual_bytes,
       pg_column_size(n::text::numeric) AS pg_bytes
FROM iceberg_numeric_codec_canonical
ORDER BY label;

DROP TABLE iceberg_numeric_codec_canonical;

--
-- Negative scale and scale > precision numeric typmods
--

-- numeric(p, -k) maps to Iceberg decimal(p+k, 0) without loss.
CREATE TABLE iceberg_numeric_negscale (
    id integer,
    n_neg numeric(2, -3)
) USING iceberg;

INSERT INTO iceberg_numeric_negscale VALUES
    (1, 0),
    (2, 1000),
    (3, -99000),
    (4, 12000);

SELECT * FROM iceberg_numeric_negscale ORDER BY id;

-- Query offload computes over the normalized decimal(5, 0) type.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT sum(n_neg * 2) AS doubled FROM iceberg_numeric_negscale;

SELECT sum(n_neg * 2) AS doubled FROM iceberg_numeric_negscale;
RESET lagodb.query_offload_mode;

DROP TABLE iceberg_numeric_negscale;

-- numeric(p, s) with s > p stores values below 10^(p-s) via decimal(s, s).
CREATE TABLE iceberg_numeric_wide_scale (
    id integer,
    n_tiny numeric(2, 5)
) USING iceberg;

INSERT INTO iceberg_numeric_wide_scale VALUES
    (1, 0),
    (2, 0.00012),
    (3, -0.00099),
    (4, NULL);

SELECT * FROM iceberg_numeric_wide_scale ORDER BY id;

DROP TABLE iceberg_numeric_wide_scale;

--
-- Numeric fallback to double precision, domains, and composites
--

-- Unbounded numeric, precision > 38, negative-scale width > 38, and scale > 38
-- normalize to SQL double precision.
SET client_min_messages = notice;
CREATE TABLE iceberg_numeric_fallback (
    id integer,
    n_unbounded numeric,
    n_huge numeric(40, 2),
    n_neg_wide numeric(20, -20),
    n_scale_wide numeric(2, 40)
) USING iceberg;
RESET client_min_messages;

INSERT INTO iceberg_numeric_fallback VALUES
    (1, 123456789.0123456789, 12.5, 1e20, 1e-39);

SELECT attname, format_type(atttypid, atttypmod) AS type
FROM pg_attribute
WHERE attrelid = 'iceberg_numeric_fallback'::regclass
  AND attnum > 0
  AND NOT attisdropped
ORDER BY attnum;

SELECT * FROM iceberg_numeric_fallback;

DROP TABLE iceberg_numeric_fallback;

-- Scalar/array numeric normalization preserves compatible domains and composites.
CREATE DOMAIN iceberg_bounded AS numeric(12,2) DEFAULT 7 NOT NULL CHECK (VALUE > 0);
CREATE DOMAIN iceberg_bounded_array AS numeric(12,2)[];
CREATE TYPE iceberg_numeric_member AS (amount double precision, bounded numeric(12,2));
SET client_min_messages = notice;
CREATE TABLE iceberg_numeric_types (
    amounts numeric[],
    domain_value iceberg_bounded,
    entry iceberg_numeric_member,
    entries iceberg_numeric_member[],
    elements iceberg_bounded[],
    container iceberg_bounded_array
) USING iceberg;
ALTER TABLE iceberg_numeric_types ADD COLUMN extra numeric;
RESET client_min_messages;

INSERT INTO iceberg_numeric_types VALUES (
    ARRAY[2.5, NULL],
    3.75,
    ROW(4.5, 6.25),
    '{"(7.5,8.25)"}',
    ARRAY[1, 2],
    ARRAY[3, NULL],
    9.5
);

SELECT attname, format_type(atttypid, atttypmod) AS type
FROM pg_attribute
WHERE attrelid = 'iceberg_numeric_types'::regclass
  AND attname IN ('amounts', 'domain_value', 'extra')
ORDER BY attnum;

SELECT amounts, domain_value, (entry).amount AS member_amount,
       ((entries)[1]).bounded AS bounded, extra,
       pg_typeof((entry).amount) AS member_type
FROM iceberg_numeric_types;

SELECT elements,
       pg_typeof(elements) AS elements_type,
       container,
       pg_typeof(container) AS container_type
FROM iceberg_numeric_types;

-- Domain defaults and constraints remain PostgreSQL semantics, not float8 semantics.
INSERT INTO iceberg_numeric_types DEFAULT VALUES;
SELECT domain_value FROM iceberg_numeric_types ORDER BY domain_value;
INSERT INTO iceberg_numeric_types (domain_value) VALUES (-1);
INSERT INTO iceberg_numeric_types (domain_value) VALUES (NULL);

-- Reject declarations that would discard domain identity, including array domains.
CREATE DOMAIN iceberg_unbounded AS numeric DEFAULT 7 NOT NULL CHECK (VALUE > 0);
CREATE DOMAIN iceberg_unbounded_array AS numeric[];
CREATE TABLE iceberg_rejected_domain (value iceberg_unbounded) USING iceberg;
ALTER TABLE iceberg_numeric_types ADD COLUMN rejected iceberg_unbounded_array;

DROP DOMAIN iceberg_unbounded_array, iceberg_unbounded;
DROP TABLE iceberg_numeric_types;
DROP TYPE iceberg_numeric_member;
DROP DOMAIN iceberg_bounded_array;
DROP DOMAIN iceberg_bounded;

--
-- Temporal epoch, timezone, end-of-day, and infinity boundaries
--

-- Timestamp round-trip across Unix (1970) and PG (2000) epochs with us precision.
CREATE TABLE iceberg_ts_round_trip (
    label text,
    ts    timestamp
) USING iceberg;

INSERT INTO iceberg_ts_round_trip VALUES
    ('pre_unix_epoch',  '1900-01-01 00:00:00'),
    ('unix_epoch',      '1970-01-01 00:00:00'),
    ('pre_pg_epoch',    '1999-12-31 23:59:59.999999'),
    ('pg_epoch',        '2000-01-01 00:00:00'),
    ('post_pg_epoch',   '2024-06-15 12:34:56.789012'),
    ('microsecond_max', '2024-06-15 12:34:56.999999');

SELECT label, ts
FROM iceberg_ts_round_trip
ORDER BY label;

DROP TABLE iceberg_ts_round_trip;

-- Timestamptz preserves absolute instants independent of input offset or session TZ.
CREATE TABLE iceberg_tstz_round_trip (
    label text,
    tstz  timestamptz
) USING iceberg;

INSERT INTO iceberg_tstz_round_trip VALUES
    ('utc_input',    '2024-06-15 12:34:56.789012+00'),
    ('east_input',   '2024-06-15 12:34:56.789012+09'),
    ('west_input',   '2024-06-15 12:34:56.789012-08'),
    ('pre_unix_utc', '1900-01-01 00:00:00+00');

SELECT label, tstz, tstz AT TIME ZONE 'UTC' AS utc_ts
FROM iceberg_tstz_round_trip
ORDER BY label;

DROP TABLE iceberg_tstz_round_trip;

-- Infinite dates and timestamps have no Arrow value; writes reject both signs.
CREATE TABLE iceberg_infinity_write (
    d date,
    ts timestamp,
    tstz timestamptz
) USING iceberg;

INSERT INTO iceberg_infinity_write (d) VALUES ('-infinity');
INSERT INTO iceberg_infinity_write (d) VALUES ('infinity');
INSERT INTO iceberg_infinity_write (ts) VALUES ('-infinity');
INSERT INTO iceberg_infinity_write (ts) VALUES ('infinity');
INSERT INTO iceberg_infinity_write (tstz) VALUES ('-infinity');
INSERT INTO iceberg_infinity_write (tstz) VALUES ('infinity');

DROP TABLE iceberg_infinity_write;

-- Time storage preserves [00:00:00, 23:59:59.999999] and rejects 24:00:00 in
-- both scalar and nested composite-array positions.
CREATE DOMAIN storage_time AS time;
CREATE TYPE storage_time_record AS (value storage_time);
CREATE TABLE iceberg_time_bounds (
    id integer,
    value time,
    entries storage_time_record[]
) USING iceberg;

INSERT INTO iceberg_time_bounds VALUES
    (1, '00:00:00', ARRAY[ROW('00:00:00')::storage_time_record]),
    (2, '23:59:59.999999', ARRAY[ROW('23:59:59.999999')::storage_time_record]),
    (3, '12:34:56.123456', ARRAY[ROW(NULL)::storage_time_record, NULL]),
    (4, NULL, NULL);

INSERT INTO iceberg_time_bounds (id, value) VALUES (5, '24:00:00');
INSERT INTO iceberg_time_bounds (id, entries)
VALUES (6, ARRAY[ROW('24:00:00')::storage_time_record]);

SELECT id, value, entries
FROM iceberg_time_bounds
ORDER BY id;

DROP TABLE iceberg_time_bounds;
DROP TYPE storage_time_record;
DROP DOMAIN storage_time;

--
-- Nested composites, domains, arrays, text-I/O adapters, and offload output
--

CREATE DOMAIN iceberg_positive AS integer CHECK (VALUE > 0);
CREATE TYPE iceberg_leaf AS (
    removed text,
    amount numeric(12,2),
    ids uuid[],
    flags iceberg_positive[],
    document jsonb
);
ALTER TYPE iceberg_leaf DROP ATTRIBUTE removed;
CREATE TYPE iceberg_branch AS (
    leaf iceberg_leaf,
    leaves iceberg_leaf[],
    dates date[]
);

CREATE TABLE iceberg_type_source (
    id integer,
    dates date[],
    times time[],
    stamps timestamp[],
    zoned timestamptz[],
    decimals numeric(12,2)[],
    ids uuid[],
    blobs bytea[],
    documents jsonb[],
    oids oid[],
    elapsed interval,
    positive iceberg_positive,
    entry iceberg_branch,
    entries iceberg_branch[],
    document jsonb,
    address inet,
    network cidr,
    mac macaddr,
    mac8 macaddr8,
    bits bit(5),
    varbits varbit(8),
    lsn pg_lsn,
    vector tsvector,
    query tsquery
);

INSERT INTO iceberg_type_source VALUES (
    1,
    ARRAY[DATE '1960-01-02', NULL],
    ARRAY[TIME '12:34:56.123456', NULL],
    ARRAY[TIMESTAMP '1960-01-02 03:04:05.123456', NULL],
    ARRAY[TIMESTAMPTZ '2024-01-02 03:04:05.123456+08', NULL],
    ARRAY[12.34, NULL]::numeric(12,2)[],
    ARRAY['a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', NULL]::uuid[],
    ARRAY['\x0001ff', NULL, '\x']::bytea[],
    ARRAY['{"a":[1,null]}', NULL, 'null']::jsonb[],
    ARRAY[0, 4294967295, NULL]::oid[],
    INTERVAL '2 months -3 days 04:05:06.123456',
    7,
    ROW(
        ROW(12.34, ARRAY[]::uuid[], ARRAY[1, NULL]::iceberg_positive[], '{"x":1}')::iceberg_leaf,
        ARRAY[NULL]::iceberg_leaf[],
        ARRAY[DATE '2000-01-01']
    )::iceberg_branch,
    ARRAY[ROW(NULL, ARRAY[]::iceberg_leaf[], ARRAY[]::date[])::iceberg_branch, NULL],
    '{"nested":{"list":[1,null,"x"]}}',
    '192.0.2.1/24',
    '192.0.2.0/24',
    '08:00:2b:01:02:03',
    '08:00:2b:01:02:03:04:05',
    B'10101',
    B'101',
    '0/16B6C50',
    'cat:1 dog:2',
    'cat & dog'
);
INSERT INTO iceberg_type_source (id, dates, times, stamps, zoned, decimals, ids, blobs, documents, oids, entries)
VALUES (2, '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}');
INSERT INTO iceberg_type_source (id) VALUES (3);

CREATE TABLE iceberg_type_target (LIKE iceberg_type_source) USING iceberg;
INSERT INTO iceberg_type_target SELECT * FROM iceberg_type_source;

-- Native scan decode: array_out prints SQL NULL vs JSON null directly.
SET lagodb.query_offload_mode = 'off';

SELECT id, dates, times, stamps, zoned, decimals
FROM iceberg_type_target
ORDER BY id;

SELECT id, ids, blobs, documents, oids
FROM iceberg_type_target
ORDER BY id;

SELECT id, elapsed, positive, entry, entries, document
FROM iceberg_type_target
ORDER BY id;

SELECT id, address, network, mac, mac8, bits, varbits, lsn, vector, query
FROM iceberg_type_target
ORDER BY id;

-- The same nested values must survive query-offload output conversion.
SET lagodb.query_offload_mode = 'force';

EXPLAIN (COSTS OFF)
SELECT a.id, a.entry, b.entries, a.document, a.documents, a.elapsed
FROM iceberg_type_target a JOIN iceberg_type_target b USING (id)
ORDER BY a.id;

SELECT a.id, a.entry, b.entries, a.document, a.documents, a.elapsed
FROM iceberg_type_target a JOIN iceberg_type_target b USING (id)
ORDER BY a.id;

-- Reuse populated, empty, and NULL values across multiple Arrow batches.
SET lagodb.query_offload_mode = 'off';

INSERT INTO iceberg_type_target
SELECT source.* FROM iceberg_type_source source CROSS JOIN generate_series(1, 7000);

SELECT a.id,
       count(*) AS rows,
       count(*) FILTER (
           WHERE to_jsonb(a) IS DISTINCT FROM to_jsonb(b)
              OR a.documents IS DISTINCT FROM b.documents
       ) AS mismatches
FROM iceberg_type_target a
JOIN iceberg_type_source b USING (id)
GROUP BY a.id
ORDER BY a.id;

RESET lagodb.query_offload_mode;

DROP TABLE iceberg_type_target, iceberg_type_source;
DROP TYPE iceberg_branch;
DROP TYPE iceberg_leaf;
DROP DOMAIN iceberg_positive;

--
-- Object-ID stability across search_path and DDL changes
--

CREATE SCHEMA storage_identity_a;
CREATE SCHEMA storage_identity_b;
CREATE TABLE storage_identity_a.target (id integer);
CREATE TABLE storage_identity_b.target (id integer);
CREATE TABLE storage_identity (
    object regclass,
    kind regtype,
    objects regclass[]
) USING iceberg;

SET search_path = storage_identity_a, public;
INSERT INTO type_conversion_test.storage_identity VALUES (
    'target'::regclass, 'target'::regtype, ARRAY['target'::regclass, NULL]
);

ALTER TABLE storage_identity_a.target RENAME TO renamed;

SET search_path = storage_identity_b, public;
SELECT object, kind, objects
FROM type_conversion_test.storage_identity;

SET search_path = type_conversion_test, public;
DROP TABLE storage_identity;
DROP SCHEMA storage_identity_a, storage_identity_b CASCADE;

--
-- Extension-owned hstore scalar and array text storage
--

CREATE SCHEMA storage_hstore_extension;
CREATE EXTENSION hstore WITH SCHEMA storage_hstore_extension;
CREATE TABLE storage_hstore (
    value storage_hstore_extension.hstore,
    entries storage_hstore_extension.hstore[]
) USING iceberg;

INSERT INTO storage_hstore VALUES (
    '"key"=>"value", "absent"=>NULL'::storage_hstore_extension.hstore,
    ARRAY['"key"=>"value"'::storage_hstore_extension.hstore, NULL]
);

SELECT value, entries FROM storage_hstore;

DROP TABLE storage_hstore;
DROP EXTENSION hstore;
DROP SCHEMA storage_hstore_extension;

--
-- Cleanup
--

RESET search_path;
DROP SCHEMA type_conversion_test CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
