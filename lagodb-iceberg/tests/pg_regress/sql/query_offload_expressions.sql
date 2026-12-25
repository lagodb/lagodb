--
-- QUERY_OFFLOAD_EXPRESSIONS
--
-- Scalar expression pushdown, PostgreSQL expression fallback, 9-OID fallback
-- converter boundaries, lazy evaluation, integer/float/date/numeric arithmetic,
-- and NUMERIC InitPlan parameter binding for managed Iceberg query offload.
--
-- Scope vs. sibling regression suites:
--   * query_offload_expressions.sql covers scalar expressions, arithmetic, and
--     PostgreSQL fallback converter contracts on managed Iceberg tables.
--   * query_offload_aggregates.sql and query_offload_distinct.sql cover
--     aggregate families, FILTER/HAVING, and DISTINCT semantics.
--   * query_offload_grouping_sets.sql, query_offload_windows.sql,
--     query_offload_setops.sql, and query_offload_ctes.sql cover upper-stage
--     and multi-level query shapes.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA query_offload_expressions;
SET search_path = query_offload_expressions, public;
\i include/explain_text.sql

SET lagodb.query_batch_rows = 2;

CREATE TABLE expression_basic (
    id integer,
    value_i2 smallint,
    value_i4 integer,
    value_i8 bigint,
    value_f4 real,
    value_f8 double precision,
    value_bool boolean,
    value_text text,
    value_varchar varchar(16),
    value_name name,
    value_timestamp timestamp
) USING iceberg;

INSERT INTO expression_basic VALUES
    (1,  1,  10,  100,  1.0,  10.0, true,  'alpha', 'alpha', 'alpha',
     TIMESTAMP '2024-01-01 10:00:00'),
    (2,  2,  20,  200,  2.0,  20.0, false, 'beta',  'beta',  'beta',
     TIMESTAMP '2024-01-02 11:00:00'),
    (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
    (4, -2, -20, -200, -2.0, -20.0, true,  'alpha', 'alpha', 'alpha',
     TIMESTAMP '2023-12-31 09:00:00'),
    (5,  3,  30,  300,  3.0,  30.0, false, 'gamma', 'gamma', 'gamma',
     TIMESTAMP '2024-01-03 12:00:00');

-- ============================================================================
-- Provider pruning and exact PostgreSQL fallback remain independent.
-- ============================================================================

-- Each OR branch contributes its safe integer conjunct to provider pruning;
-- the exact residual retains both PostgreSQL text expressions.
SET lagodb.customscan_mode = 'off';
SET lagodb.query_offload_mode = 'force';
EXPLAIN (VERBOSE, COSTS OFF)
SELECT count(*) AS rows
FROM expression_basic
WHERE (id >= 2 AND quote_ident(value_text) = 'alpha')
   OR (id <= 1 AND quote_literal(value_text) = '''alpha''');

SELECT count(*) AS rows
FROM expression_basic
WHERE (id >= 2 AND quote_ident(value_text) = 'alpha')
   OR (id <= 1 AND quote_literal(value_text) = '''alpha''');

-- A pure-prefix LIKE becomes starts_with, which the scan prunes on; the NULL
-- row fails it.
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows
FROM expression_basic
WHERE value_text LIKE 'al%';

SELECT count(*) AS rows
FROM expression_basic
WHERE value_text LIKE 'al%';

-- A pure-prefix NOT LIKE runs as one negated LIKE in the engine and does not
-- prune the scan; the NULL row fails it.
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows
FROM expression_basic
WHERE value_text NOT LIKE 'al%';

SELECT count(*) AS rows
FROM expression_basic
WHERE value_text NOT LIKE 'al%';

-- varchar -> text relabel keeps pure-prefix LIKE lowering and scan pruning.
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows
FROM expression_basic
WHERE value_varchar LIKE 'al%';

SELECT count(*) AS rows
FROM expression_basic
WHERE value_varchar LIKE 'al%';

-- A volatile subtree blocks pruning of the complete OR clause. Forced serial
-- query offload still evaluates the complete expression through PostgreSQL.
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows
FROM expression_basic
WHERE (id >= 2 AND random() >= 0)
   OR id <= 1;

SELECT count(*) AS rows
FROM expression_basic
WHERE (id >= 2 AND random() >= 0)
   OR id <= 1;

-- A PG-only exact filter remains force-offloadable without a pushed filter.
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows
FROM expression_basic
WHERE quote_ident(value_text) = 'alpha';

SELECT count(*) AS rows
FROM expression_basic
WHERE quote_ident(value_text) = 'alpha';

-- Per-row PostgreSQL fallback remains isolated from auto mode until a measured
-- fallback cost model justifies selecting it.
SET lagodb.query_offload_mode = 'auto';
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows
FROM expression_basic
WHERE quote_ident(value_text) = 'alpha';

-- ============================================================================
-- Representative native and PostgreSQL-fallback expression shapes.
-- ============================================================================

-- This compact matrix crosses BooleanTest, searched CASE, COALESCE, NULLIF,
-- native scalar-array comparison, LIKE, text and numeric scalar functions.
SET lagodb.query_offload_mode = 'force';
EXPLAIN (COSTS OFF)
SELECT count(*) FILTER (WHERE value_bool IS NOT FALSE) AS boolean_test_rows,
       count(*) FILTER (
           WHERE CASE WHEN id <= 3 THEN true ELSE false END
       ) AS searched_case_rows,
       sum(coalesce(value_i4, 0)) AS coalesce_sum,
       count(*) FILTER (WHERE nullif(id, 3) IS NOT NULL) AS nullif_rows,
       count(*) FILTER (
           WHERE id = ANY (ARRAY[1, 3, NULL]::integer[])
       ) AS any_rows,
       count(*) FILTER (WHERE starts_with(value_text, 'a')) AS prefix_rows,
       count(*) FILTER (WHERE value_text LIKE '%ph%') AS like_rows,
       count(*) FILTER (WHERE value_text NOT LIKE '_eta') AS not_like_rows,
       count(replace(value_text, 'a', 'A')) AS replaced_rows,
       string_agg(replace(value_text, 'a', 'A') || repeat(value_text, 2), ','
                  ORDER BY id) AS replaced_text,
       sum(abs(value_i8)) AS abs_i8_sum,
       sum(abs(value_f8)) AS abs_f8_sum
FROM expression_basic;

SELECT count(*) FILTER (WHERE value_bool IS NOT FALSE) AS boolean_test_rows,
       count(*) FILTER (
           WHERE CASE WHEN id <= 3 THEN true ELSE false END
       ) AS searched_case_rows,
       sum(coalesce(value_i4, 0)) AS coalesce_sum,
       count(*) FILTER (WHERE nullif(id, 3) IS NOT NULL) AS nullif_rows,
       count(*) FILTER (
           WHERE id = ANY (ARRAY[1, 3, NULL]::integer[])
       ) AS any_rows,
       count(*) FILTER (WHERE starts_with(value_text, 'a')) AS prefix_rows,
       count(*) FILTER (WHERE value_text LIKE '%ph%') AS like_rows,
       count(*) FILTER (WHERE value_text NOT LIKE '_eta') AS not_like_rows,
       count(replace(value_text, 'a', 'A')) AS replaced_rows,
       string_agg(replace(value_text, 'a', 'A') || repeat(value_text, 2), ','
                  ORDER BY id) AS replaced_text,
       sum(abs(value_i8)) AS abs_i8_sum,
       sum(abs(value_f8)) AS abs_f8_sum
FROM expression_basic;

-- octet_length counts bytes, while strpos and position search bytes and
-- report the 1-based character position: 'éa' has 3 bytes and 'a' at 2.
CREATE TABLE expression_text (
    id integer,
    value text
) USING iceberg;

INSERT INTO expression_text VALUES
    (1, 'éa'), (2, 'alpha'), (3, NULL);

EXPLAIN (COSTS OFF)
SELECT id, sum(octet_length(value)) AS bytes, sum(strpos(value, 'a')) AS strpos_a,
       sum(position('a' IN value)) AS position_a
FROM expression_text
GROUP BY id
ORDER BY id;

SELECT id, sum(octet_length(value)) AS bytes, sum(strpos(value, 'a')) AS strpos_a,
       sum(position('a' IN value)) AS position_a
FROM expression_text
GROUP BY id
ORDER BY id;

DROP TABLE expression_text;

-- `> ANY` and complex-argument simple CASE stay complete PostgreSQL fallback
-- expressions.
EXPLAIN (COSTS OFF)
SELECT count(*) FILTER (WHERE id > ANY (ARRAY[2, 5]::integer[])) AS any_gt_rows,
       count(*) FILTER (
           WHERE CASE id + 0 WHEN 1 THEN true WHEN 2 THEN false ELSE true END
       ) AS simple_case_rows
FROM expression_basic;

SELECT count(*) FILTER (WHERE id > ANY (ARRAY[2, 5]::integer[])) AS any_gt_rows,
       count(*) FILTER (
           WHERE CASE id + 0 WHEN 1 THEN true WHEN 2 THEN false ELSE true END
       ) AS simple_case_rows
FROM expression_basic;

-- Simple CASE over a simple reference lowers natively with scoped CaseTestExpr
-- (including nested simple CASE); when a WHEN clause requires PostgreSQL
-- fallback, CaseTestExpr never escapes into a detached fallback and the whole
-- CASE falls back as one self-contained expression.
EXPLAIN (COSTS OFF)
SELECT count(*) FILTER (
           WHERE CASE id WHEN 1 THEN true WHEN 2 THEN false ELSE true END
       ) AS native_simple_case,
       count(*) FILTER (
           WHERE CASE id
               WHEN 1 THEN CASE value_i4 WHEN 10 THEN true ELSE false END
               WHEN 2 THEN false
               ELSE true
           END
       ) AS nested_simple_case,
       count(*) FILTER (
           WHERE CASE value_name WHEN 'alpha'::name THEN false ELSE true END
       ) AS whole_case_fallback
FROM expression_basic;

SELECT count(*) FILTER (
           WHERE CASE id WHEN 1 THEN true WHEN 2 THEN false ELSE true END
       ) AS native_simple_case,
       count(*) FILTER (
           WHERE CASE id
               WHEN 1 THEN CASE value_i4 WHEN 10 THEN true ELSE false END
               WHEN 2 THEN false
               ELSE true
           END
       ) AS nested_simple_case,
       count(*) FILTER (
           WHERE CASE value_name WHEN 'alpha'::name THEN false ELSE true END
       ) AS whole_case_fallback
FROM expression_basic;

-- Native division by zero in non-selected branches proves lazy CASE/COALESCE
-- evaluation, as in PostgreSQL.
EXPLAIN (COSTS OFF)
SELECT count(*) FILTER (
           WHERE CASE WHEN id >= 0 THEN true ELSE 1 / (id - id) > 0 END
       ) AS lazy_case_rows,
       sum(coalesce(value_i4, 1 / (id - id))) AS lazy_coalesce_sum
FROM expression_basic
WHERE value_i4 IS NOT NULL;

SELECT count(*) FILTER (
           WHERE CASE WHEN id >= 0 THEN true ELSE 1 / (id - id) > 0 END
       ) AS lazy_case_rows,
       sum(coalesce(value_i4, 1 / (id - id))) AS lazy_coalesce_sum
FROM expression_basic
WHERE value_i4 IS NOT NULL;

-- One matrix covers all nine fallback converter OIDs (int2, int4, int8,
-- float4, float8, bool, text, varchar, name) on both input (reader) and result
-- (writer) boundaries, including NULLs. Each expression stays a PostgreSQL
-- fallback root of its exact OID regardless of cluster LC_CTYPE.
EXPLAIN (COSTS OFF)
SELECT sum(-value_i2) AS udf_i2,
       sum(-value_i4) AS udf_i4,
       sum(-value_i8) AS udf_i8,
       sum(-value_f4) AS udf_f4,
       sum(degrees(value_f8)) AS udf_f8,
       bool_and(CASE NOT value_bool WHEN true THEN true WHEN false THEN false END) AS udf_bool,
       string_agg(quote_ident(value_text), ',' ORDER BY id) AS udf_text,
       array_agg(value_varchar::varchar(4) ORDER BY id) AS udf_varchar,
       array_agg(quote_ident(value_name::text)::name ORDER BY id) AS udf_name
FROM expression_basic;

SELECT sum(-value_i2) AS udf_i2,
       sum(-value_i4) AS udf_i4,
       sum(-value_i8) AS udf_i8,
       sum(-value_f4) AS udf_f4,
       sum(degrees(value_f8)) AS udf_f8,
       bool_and(CASE NOT value_bool WHEN true THEN true WHEN false THEN false END) AS udf_bool,
       string_agg(quote_ident(value_text), ',' ORDER BY id) AS udf_text,
       array_agg(value_varchar::varchar(4) ORDER BY id) AS udf_varchar,
       array_agg(quote_ident(value_name::text)::name ORDER BY id) AS udf_name
FROM expression_basic;

-- ============================================================================
-- Compact capability boundary, integer/float, date, and numeric arithmetic.
-- ============================================================================

-- A fallback result outside the converter matrix declines the complete
-- query-offload path even in force mode.
EXPLAIN (COSTS OFF)
SELECT count(date_trunc('day', value_timestamp))
FROM expression_basic;

SELECT count(date_trunc('day', value_timestamp))
FROM expression_basic;

-- PostgreSQL integer ABS raises 22003 at the declared int2 minimum. This one
-- case locks the widening adapter without repeating the same negative for all
-- integer widths in SQL regression.
CREATE TABLE expression_abs_edge (
    value_i2 smallint
) USING iceberg;

INSERT INTO expression_abs_edge VALUES ('-32768'::smallint);

EXPLAIN (COSTS OFF)
SELECT count(*) FILTER (WHERE abs(value_i2) >= 0::smallint)
FROM expression_abs_edge;

SELECT count(*) FILTER (WHERE abs(value_i2) >= 0::smallint)
FROM expression_abs_edge;

DROP TABLE expression_abs_edge;

-- Integer and floating-point arithmetic runs in the engine in grouping keys,
-- filters and aggregate arguments, so auto mode keeps the offload path. The
-- query crosses widths, constants on either side, NULL operands, mod(), the
-- int4 cast PostgreSQL places over an int2 expression for `%` and COALESCE,
-- and the float casts of integer operands.
SET lagodb.query_offload_mode = 'auto';
SET lagodb.query_offload_setup_cost = 0;
SET lagodb.query_offload_cpu_cost_multiplier = 0;
EXPLAIN (COSTS OFF)
SELECT id % 2 AS parity,
       sum(2::smallint * value_i2 - value_i2 / 2::smallint) AS smallint_ops,
       sum(value_i2 * value_i4 - value_i8 / 3) AS mixed_widths,
       sum((value_i2 + value_i2) % value_i4) AS widened_modulo,
       sum(coalesce(value_i2 + 1::smallint, value_i4)) AS widened_coalesce,
       sum(mod(value_i8, 7) + (100 - value_i4)) AS mod_function,
       sum(value_i4 * value_f8 + value_f4) AS float8_mixed,
       sum(value_f4 / 2::real) AS float4_divide
FROM expression_basic
WHERE id * 2 <= 8
GROUP BY id % 2
ORDER BY parity;

SELECT id % 2 AS parity,
       sum(2::smallint * value_i2 - value_i2 / 2::smallint) AS smallint_ops,
       sum(value_i2 * value_i4 - value_i8 / 3) AS mixed_widths,
       sum((value_i2 + value_i2) % value_i4) AS widened_modulo,
       sum(coalesce(value_i2 + 1::smallint, value_i4)) AS widened_coalesce,
       sum(mod(value_i8, 7) + (100 - value_i4)) AS mod_function,
       sum(value_i4 * value_f8 + value_f4) AS float8_mixed,
       sum(value_f4 / 2::real) AS float4_divide
FROM expression_basic
WHERE id * 2 <= 8
GROUP BY id % 2
ORDER BY parity;

RESET lagodb.query_offload_setup_cost;
RESET lagodb.query_offload_cpu_cost_multiplier;

-- PostgreSQL folds a NULL constant operand away, but a NULL parameter of a
-- generic plan reaches the int2 kernel as a NULL scalar on either side.
SET lagodb.query_offload_mode = 'force';
SET plan_cache_mode = force_generic_plan;
PREPARE expression_null_operand (smallint) AS
SELECT count(value_i2 + $1) AS right_operand,
       count($1 - value_i2) AS left_operand
FROM expression_basic;
EXPLAIN (COSTS OFF) EXECUTE expression_null_operand(NULL);
EXECUTE expression_null_operand(NULL);
EXECUTE expression_null_operand(1);
DEALLOCATE expression_null_operand;
RESET plan_cache_mode;

-- Integer errors match PostgreSQL: int2 results are checked in the int2
-- range, MIN / -1 overflows, MIN % -1 is 0, and division by zero raises.
-- Float arithmetic follows IEEE: overflow gives Infinity, underflow 0 and
-- division by zero Infinity, where PostgreSQL raises.
CREATE TABLE expression_arithmetic_edge (
    value_i2 smallint,
    value_i4 integer,
    value_i8 bigint,
    value_f8 double precision
) USING iceberg;

INSERT INTO expression_arithmetic_edge VALUES
    ('-32768'::smallint, '-2147483648'::integer,
     '-9223372036854775808'::bigint, 1e308);

SELECT sum(value_i2 % '-1'::smallint) AS i2_modulo,
       sum(value_i4 % -1) AS i4_modulo,
       sum(value_i8 % -1) AS i8_modulo
FROM expression_arithmetic_edge;

SELECT sum(value_i2 * 2::smallint) FROM expression_arithmetic_edge;
SELECT sum(value_i2 / '-1'::smallint) FROM expression_arithmetic_edge;
SELECT sum(value_i2 / (value_i2 - value_i2))
FROM expression_arithmetic_edge;
SELECT sum(value_i4 - 1) FROM expression_arithmetic_edge;
SELECT sum(value_i8 / -1) FROM expression_arithmetic_edge;
SELECT sum(value_i4 / (value_i4 - value_i4))
FROM expression_arithmetic_edge;

SELECT max(value_f8 * 10) AS overflow,
       max(1 / value_f8 / value_f8) AS underflow,
       max(value_f8 / (value_f8 - value_f8)) AS divide_by_zero
FROM expression_arithmetic_edge;

DROP TABLE expression_arithmetic_edge;

-- Date arithmetic counts days, computed under aggregates: date + integer
-- over columns or a constant, the integer + date PostgreSQL inlines into
-- it, date - integer and date - date. Row 3's NULL date with the largest
-- day count is NULL, not out of range. Past the first and the last
-- PostgreSQL date both raise.
CREATE TABLE expression_date (
    id integer,
    value_date date,
    days integer
) USING iceberg;

INSERT INTO expression_date VALUES
    (1, DATE '2000-02-27', 3),
    (2, DATE '2000-01-01', -1),
    (3, NULL, 2147483647),
    (4, DATE '4714-11-24 BC', 0),
    (5, DATE '5874897-12-31', 0);

EXPLAIN (COSTS OFF)
SELECT id, min(value_date + days) AS plus_days,
       min(value_date - 30) AS minus_constant,
       min(DATE '2000-01-01' + id) AS constant_plus,
       min(id + value_date) AS integer_plus,
       min(value_date - DATE '2000-01-01') AS days_between
FROM expression_date
WHERE id <= 3
GROUP BY id
ORDER BY id;

SELECT id, min(value_date + days) AS plus_days,
       min(value_date - 30) AS minus_constant,
       min(DATE '2000-01-01' + id) AS constant_plus,
       min(id + value_date) AS integer_plus,
       min(value_date - DATE '2000-01-01') AS days_between
FROM expression_date
WHERE id <= 3
GROUP BY id
ORDER BY id;

SELECT max(value_date - 1) FROM expression_date WHERE id = 4;
SELECT max(value_date + 1) FROM expression_date WHERE id = 5;

DROP TABLE expression_date;

CREATE TABLE expression_numeric (
    id integer,
    qty integer,
    price numeric(15, 2),
    discount numeric(15, 2),
    tax numeric(15, 2),
    wide numeric(20, 0)
) USING iceberg;

INSERT INTO expression_numeric VALUES
    (1, 2, 1234.56, 0.05, 0.08, 1e19),
    (2, 3, 99.99, 0.10, 0.00, NULL),
    (3, NULL, NULL, NULL, NULL, NULL),
    (4, 1, -10.00, 0.00, 0.04, NULL);

-- +, - and * keep PostgreSQL's result scales. The three-factor product's
-- type is capped at 38 digits as in DataFusion; CASE and COALESCE take the
-- common type of their branches.
EXPLAIN (COSTS OFF)
SELECT sum(price * (1 - discount)) AS revenue,
       sum(price * (1 - discount) * (1 + tax)) AS charge,
       sum(price + qty) AS price_plus_qty,
       sum(CASE WHEN qty >= 2 THEN price ELSE coalesce(discount, 0) END)
           AS conditional
FROM expression_numeric;

SELECT sum(price * (1 - discount)) AS revenue,
       sum(price * (1 - discount) * (1 + tax)) AS charge,
       sum(price + qty) AS price_plus_qty,
       sum(CASE WHEN qty >= 2 THEN price ELSE coalesce(discount, 0) END)
           AS conditional
FROM expression_numeric;

-- Products compute in 128-bit integers under a type capped at 38 digits:
-- 10^38 has 39 digits and stays exact, while 10^57 raises instead of
-- wrapping.
SELECT sum(wide * wide) AS squared
FROM expression_numeric;

SELECT sum(wide * wide * wide) AS cubed
FROM expression_numeric;

-- Operands of two scales compute in the larger one, whichever side holds it
-- and whether it is a column or a constant. Rows with a NULL operand stay
-- NULL and never raise.
EXPLAIN (COSTS OFF)
SELECT sum(price - wide) AS below, sum(wide - price) AS above,
       sum(wide + price) AS total, sum(0.005 - price) AS constant_left,
       sum(price * discount - 1) AS constant_right,
       sum(wide * discount) AS wide_product
FROM expression_numeric;

SELECT sum(price - wide) AS below, sum(wide - price) AS above,
       sum(wide + price) AS total, sum(0.005 - price) AS constant_left,
       sum(price * discount - 1) AS constant_right,
       sum(wide * discount) AS wide_product
FROM expression_numeric;

-- Bringing 10^38 to one fractional digit leaves 128-bit integers, which
-- raises as the product above does.
SELECT sum(wide * wide - 0.5) AS shifted
FROM expression_numeric;

-- Division keeps DataFusion's type, the dividend's scale plus 4, and
-- truncates toward zero where PostgreSQL rounds to at least 16 significant
-- digits; comparisons read the truncated quotient. Division by zero raises.
EXPLAIN (COSTS OFF)
SELECT sum(price / qty) AS unit_price,
       sum(discount / 3) AS truncated,
       count(*) FILTER (WHERE price / qty > 50) AS large_units
FROM expression_numeric;

SELECT sum(price / qty) AS unit_price,
       sum(discount / 3) AS truncated,
       count(*) FILTER (WHERE price / qty > 50) AS large_units
FROM expression_numeric;

SELECT sum(price / (qty - qty)) AS divide_by_zero
FROM expression_numeric;

-- Comparisons run in the engine: a constant is bound exactly in the other
-- operand's fixed type, and operands of two fixed types compare in their
-- lossless common type.
EXPLAIN (COSTS OFF)
SELECT count(*) FILTER (WHERE price * (1 - discount) >= 1172.83) AS bound,
       count(*) FILTER (WHERE price < wide) AS mixed,
       count(*) FILTER (WHERE price * (1 - discount) > tax * 10000) AS derived
FROM expression_numeric;

SELECT count(*) FILTER (WHERE price * (1 - discount) >= 1172.83) AS bound,
       count(*) FILTER (WHERE price < wide) AS mixed,
       count(*) FILTER (WHERE price * (1 - discount) > tax * 10000) AS derived
FROM expression_numeric;

-- A constant finer than the other operand's scale stays in PostgreSQL.
EXPLAIN (COSTS OFF)
SELECT count(*) FILTER (WHERE price + tax >= 100.005)
FROM expression_numeric;

-- ============================================================================
-- NUMERIC InitPlan parameter binding across fixed-decimal scales.
-- ============================================================================

-- Query offload places a NUMERIC InitPlan result in the compared
-- expression's decimal(32, 4) type when execution begins. For > the bound
-- 2/3 rounds down to 0.6666, so 0.59 * 1.13 = 0.6667 still qualifies.
CREATE TABLE numeric_initplan (
    price numeric(15, 2),
    discount numeric(15, 2)
) USING iceberg;
INSERT INTO numeric_initplan VALUES
    (0.59, -0.13), (1.01, 0.34), (3.00, 0.00);

SELECT pg_temp.explain_text($$
SELECT count(*) FROM numeric_initplan
WHERE price * (1 - discount)
    > (SELECT max(value) FROM (VALUES (2::numeric / 3)) AS input(value))
$$);
SELECT count(*) FROM numeric_initplan
WHERE price * (1 - discount)
    > (SELECT max(value) FROM (VALUES (2::numeric / 3)) AS input(value));
DROP TABLE numeric_initplan;

-- A product with a decimal(40, 6) average computes in decimal(76, 12), whose
-- values are every 256-bit coefficient at scale 12. For >= the bound 2/3
-- rounds up to 0.666666666667, which the truncated average 0.333333 doubled
-- does not reach; a bound beyond 256 bits lies above every value.
CREATE TABLE wide_numeric_initplan (
    group_id integer,
    value numeric(36, 2)
) USING iceberg;
INSERT INTO wide_numeric_initplan VALUES
    (1, 0.33), (1, 0.34), (2, 0.33), (2, 0.33), (2, 0.34),
    (3, 9999999999999999999999999999999999.99);

SELECT pg_temp.explain_text($$
SELECT group_id FROM wide_numeric_initplan
GROUP BY group_id
HAVING avg(value) * 2
    >= (SELECT max(value) FROM (VALUES (2::numeric / 3)) AS input(value))
ORDER BY group_id
$$);
SELECT group_id FROM wide_numeric_initplan
GROUP BY group_id
HAVING avg(value) * 2
    >= (SELECT max(value) FROM (VALUES (2::numeric / 3)) AS input(value))
ORDER BY group_id;
SELECT group_id FROM wide_numeric_initplan
GROUP BY group_id
HAVING avg(value) * 2
    < (SELECT max(value) FROM (VALUES (1e80)) AS input(value))
ORDER BY group_id;
DROP TABLE wide_numeric_initplan;

-- A 38-digit execution type holds any i128 coefficient, so the bound 1e38
-- binds exactly; a numeric(38, 0) column's scan predicate holds only 38
-- digits, so the comparison stays a DataFusion filter instead of pruning.
CREATE TABLE numeric38_initplan (
    id integer,
    amount numeric(38, 0)
) USING iceberg;
INSERT INTO numeric38_initplan VALUES (1, 100), (2, 200), (3, NULL);

SELECT pg_temp.explain_text($$
SELECT id FROM numeric38_initplan
WHERE amount < (SELECT max(value) FROM (VALUES (1e38)) AS input(value))
GROUP BY id
ORDER BY id
$$);
SELECT id FROM numeric38_initplan
WHERE amount < (SELECT max(value) FROM (VALUES (1e38)) AS input(value))
GROUP BY id
ORDER BY id;
DROP TABLE numeric38_initplan;

-- Compound uncorrelated InitPlan NUMERIC bounds (a constant times an InitPlan,
-- and COALESCE) evaluate once at bind time, preserve NULL bounds, reuse serial
-- plans on unchanged-parameter rescans, and rebind fresh Datums on plan
-- rebuilds. The 0.5 factor selects rows the bare InitPlan value would not.
-- Indirectly correlated InitPlans stay out of runtime bound pushdown.
CREATE TABLE compound_initplan (
    id integer,
    grp integer,
    qty integer,
    amount numeric(7, 2)
) USING iceberg;
INSERT INTO compound_initplan VALUES
    (1, 1, 2, 10.00),
    (2, 1, 3, 20.00),
    (3, 2, 4, 30.00),
    (4, 2, 1, 40.00),
    (5, 3, 2, NULL);

SELECT pg_temp.explain_text($$
SELECT grp, avg(amount) AS avg_amount
FROM compound_initplan
GROUP BY grp
HAVING avg(amount) > 0.5 * (SELECT avg(amount) FROM compound_initplan WHERE grp <= 2)
ORDER BY grp
$$);
SELECT grp, avg(amount) AS avg_amount
FROM compound_initplan
GROUP BY grp
HAVING avg(amount) > 0.5 * (SELECT avg(amount) FROM compound_initplan WHERE grp <= 2)
ORDER BY grp;

SELECT pg_temp.explain_text($$
SELECT id FROM compound_initplan
WHERE amount > coalesce(0.5 * (SELECT max(amount) FROM compound_initplan), 0)
GROUP BY id
ORDER BY id
$$);
SELECT id FROM compound_initplan
WHERE amount > coalesce(0.5 * (SELECT max(amount) FROM compound_initplan), 0)
GROUP BY id
ORDER BY id;

-- NULL InitPlan bound yields empty result under `>`.
SELECT id FROM compound_initplan
WHERE amount > 0.9 * (SELECT avg(amount) FROM compound_initplan WHERE id < 0)
GROUP BY id
ORDER BY id;

-- Rescans of an offload inside a Nested Loop: LEFT JOIN ON true pins the
-- two-row VALUES scan as outer on PG15-18 so the CustomScan is always inner
-- and rescanned twice. The plain aggregate reuses its physical plan, while the
-- join's HashJoin carries a dynamic filter, so each rescan rebuilds the
-- physical plan and rebinds the bound first. EXPLAIN does not count
-- compilations; the dynamic filter metrics show the rebuild rule applies.
SET enable_material = off;
SELECT pg_temp.explain_text($$
SELECT v.n, s.cnt
FROM (VALUES (1), (2)) AS v(n)
LEFT JOIN (
    SELECT count(*) AS cnt
    FROM compound_initplan
    WHERE amount > 0.5 * (SELECT avg(amount) FROM compound_initplan WHERE grp <= 2)
) AS s ON true
ORDER BY v.n
$$);
SELECT v.n, s.cnt
FROM (VALUES (1), (2)) AS v(n)
LEFT JOIN (
    SELECT count(*) AS cnt
    FROM compound_initplan
    WHERE amount > 0.5 * (SELECT avg(amount) FROM compound_initplan WHERE grp <= 2)
) AS s ON true
ORDER BY v.n;

SELECT pg_temp.explain_text($$
SELECT v.n, s.cnt
FROM (VALUES (1), (2)) AS v(n)
LEFT JOIN (
    SELECT count(*) AS cnt
    FROM compound_initplan AS a
    JOIN compound_initplan AS b ON a.id = b.id
    WHERE a.amount > 0.5 * (SELECT avg(amount) FROM compound_initplan WHERE grp <= 2)
      AND b.grp <= 2
) AS s ON true
ORDER BY v.n
$$);
SELECT v.n, s.cnt
FROM (VALUES (1), (2)) AS v(n)
LEFT JOIN (
    SELECT count(*) AS cnt
    FROM compound_initplan AS a
    JOIN compound_initplan AS b ON a.id = b.id
    WHERE a.amount > 0.5 * (SELECT avg(amount) FROM compound_initplan WHERE grp <= 2)
      AND b.grp <= 2
) AS s ON true
ORDER BY v.n;
SELECT DISTINCT trim(regexp_replace(line, ':\s*\d+$', '')) AS dynamic_filter_metric
FROM pg_temp.explain_text($$
SELECT v.n, s.cnt
FROM (VALUES (1), (2)) AS v(n)
LEFT JOIN (
    SELECT count(*) AS cnt
    FROM compound_initplan AS a
    JOIN compound_initplan AS b ON a.id = b.id
    WHERE a.amount > 0.5 * (SELECT avg(amount) FROM compound_initplan WHERE grp <= 2)
      AND b.grp <= 2
) AS s ON true
$$, analyze_plan => true, verbose_plan => true) AS line
WHERE line ~ 'Metric: dynamic_filter_'
ORDER BY dynamic_filter_metric;
RESET enable_material;

-- Indirectly correlated InitPlan `(SELECT o.amount)` must not enter
-- DecimalBound::Runtime on the inner query (avoids per-row replan expansion).
SELECT pg_temp.explain_text($$
SELECT o.id,
       (SELECT count(*)
        FROM compound_initplan AS i
        HAVING sum(i.amount) > 0.9 * (SELECT o.amount)) AS matched
FROM compound_initplan AS o
ORDER BY o.id
$$);
SELECT o.id,
       (SELECT count(*)
        FROM compound_initplan AS i
        HAVING sum(i.amount) > 0.9 * (SELECT o.amount)) AS matched
FROM compound_initplan AS o
ORDER BY o.id;

-- A HAVING comparing a 38-digit sum with a fraction of a 38-digit max widens
-- Decimal128(38,2) vs Decimal128(38,22) to a temporary Decimal256(58,22) for
-- the comparison only (comparison_type()), while FixedDecimalType::common()
-- stays unchanged so full-width i128 products in CASE never violate
-- <76-digit Decimal256 domain bounds.
-- Uses explain_text filtering so PG15 vs PG16+ cross-join side order does not
-- require a separate expected variant.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
WITH max_sales AS (
    SELECT max(csales) AS max_total
    FROM (
        SELECT grp, sum(qty * amount) AS csales
        FROM compound_initplan
        GROUP BY grp
    ) AS sq
)
SELECT grp, sum(qty * amount) AS total
FROM compound_initplan, max_sales
GROUP BY grp
HAVING sum(qty * amount) > (50 / 100.0) * max(max_total)
ORDER BY grp
$$) AS ln
WHERE ln ~ 'LagoDB Query Offload|Filter:|Aggregates:';

WITH max_sales AS (
    SELECT max(csales) AS max_total
    FROM (
        SELECT grp, sum(qty * amount) AS csales
        FROM compound_initplan
        GROUP BY grp
    ) AS sq
)
SELECT grp, sum(qty * amount) AS total
FROM compound_initplan, max_sales
GROUP BY grp
HAVING sum(qty * amount) > (50 / 100.0) * max(max_total)
ORDER BY grp;

CREATE TABLE decimal_domain_guard (
    grp integer,
    wide numeric(20, 0)
) USING iceberg;
INSERT INTO decimal_domain_guard VALUES (1, 10000000000000000000), (2, 1);

SELECT grp
FROM decimal_domain_guard
GROUP BY grp
HAVING CASE WHEN grp = 1 THEN sum(wide * wide) ELSE 0.0 END
    = (SELECT max(value) FROM (VALUES (1e38::numeric)) AS v(value))
ORDER BY grp;

DROP TABLE decimal_domain_guard;
DROP TABLE compound_initplan;

-- ============================================================================
-- character(n) / bpchar LIKE, equal-width comparisons, width propagation, and concat.
-- ============================================================================

CREATE TABLE expression_bpchar (
    id integer,
    code character(4) COLLATE "C",
    alt character(4) COLLATE "C",
    wide character(8) COLLATE "C",
    raw bpchar COLLATE "C"
) USING iceberg;

INSERT INTO expression_bpchar VALUES
    (1, 'ab',   'ab  ', 'ab',   'ab'),
    (2, 'ab  ', 'xy',   'ab  ', 'ab  '),
    (3, '   ',  '    ', '   ',  '   '),
    (4, 'é',    'é   ', 'é',    'é'),
    (5, 'xy',   'xy',   'xy',   'xy'),
    (6, NULL,   'ab',   NULL,   NULL);

-- bpchar LIKE matches raw blank-padded bytes without stripping trailing spaces:
-- pure-prefix LIKE lowers to starts_with with scan pruning, 'ab' matches no
-- padded 'ab  ' row, '%b %' matches padded rows, NOT LIKE runs natively without
-- pruning, and unconstrained bpchar needs no declared width.
EXPLAIN (COSTS OFF)
SELECT count(*) AS rows FROM expression_bpchar WHERE code LIKE 'ab%';
SELECT count(*) AS rows FROM expression_bpchar WHERE code LIKE 'ab%';

EXPLAIN (COSTS OFF)
SELECT count(*) FILTER (WHERE code LIKE 'ab') AS exact_short,
       count(*) FILTER (WHERE code LIKE '%b %') AS padded_match,
       count(*) FILTER (WHERE code NOT LIKE 'ab%') AS not_prefix,
       count(*) FILTER (WHERE raw LIKE 'ab%') AS raw_prefix
FROM expression_bpchar;

SELECT count(*) FILTER (WHERE code LIKE 'ab') AS exact_short,
       count(*) FILTER (WHERE code LIKE '%b %') AS padded_match,
       count(*) FILTER (WHERE code NOT LIKE 'ab%') AS not_prefix,
       count(*) FILTER (WHERE raw LIKE 'ab%') AS raw_prefix
FROM expression_bpchar;

-- A LIKE pattern ending in the escape character stays out of offload and raises
-- PostgreSQL's error.
SELECT count(*) FROM expression_bpchar WHERE code LIKE 'ab\';

-- Equal-width character(4) expressions compare bytewise for = and <> (handling
-- trailing blanks, all-blank values, multibyte padding, and NULLs).
EXPLAIN (COSTS OFF)
SELECT count(*) FILTER (WHERE code = alt) AS eq_rows,
       count(*) FILTER (WHERE code <> alt) AS ne_rows
FROM expression_bpchar;

SELECT count(*) FILTER (WHERE code = alt) AS eq_rows,
       count(*) FILTER (WHERE code <> alt) AS ne_rows
FROM expression_bpchar;

-- Mixed character(n) widths and unconstrained bpchar comparisons stay in PG.
EXPLAIN (COSTS OFF)
SELECT count(*) FROM expression_bpchar WHERE code = wide;
SELECT count(*) FROM expression_bpchar WHERE code = wide;

EXPLAIN (COSTS OFF)
SELECT count(*) FROM expression_bpchar WHERE code = raw;
SELECT count(*) FROM expression_bpchar WHERE code = raw;

-- Proven character(4) width propagates through derived Output, CASE with
-- implicit NULL::bpchar (erased typmod -1), and COALESCE(NULL::bpchar, code)
-- into =, IN, over-width StrictTrue/StrictFalse folding, and compound GROUP BY.
EXPLAIN (COSTS OFF)
SELECT CASE WHEN d.id <= 4 THEN d.maybe_code END AS bucket,
       count(*) AS rows,
       count(*) FILTER (WHERE d.code = 'abcdef') AS over_eq,
       count(*) FILTER (WHERE d.code <> 'abcdef') AS over_ne,
       count(*) FILTER (WHERE d.maybe_code = 'ab') AS case_eq,
       count(*) FILTER (WHERE d.maybe_code IN ('ab', 'abcdef')) AS case_in
FROM (
    SELECT id, code, CASE WHEN id <= 4 THEN code END AS maybe_code
    FROM expression_bpchar
    GROUP BY id, code
) AS d
GROUP BY CASE WHEN d.id <= 4 THEN d.maybe_code END
ORDER BY bucket NULLS LAST;

SELECT CASE WHEN d.id <= 4 THEN d.maybe_code END AS bucket,
       count(*) AS rows,
       count(*) FILTER (WHERE d.code = 'abcdef') AS over_eq,
       count(*) FILTER (WHERE d.code <> 'abcdef') AS over_ne,
       count(*) FILTER (WHERE d.maybe_code = 'ab') AS case_eq,
       count(*) FILTER (WHERE d.maybe_code IN ('ab', 'abcdef')) AS case_in
FROM (
    SELECT id, code, CASE WHEN id <= 4 THEN code END AS maybe_code
    FROM expression_bpchar
    GROUP BY id, code
) AS d
GROUP BY CASE WHEN d.id <= 4 THEN d.maybe_code END
ORDER BY bucket NULLS LAST;

-- Multi-branch COALESCE where the first branch is a CASE with erased typmod -1
-- retains the common character(4) width across both runtime branches.
EXPLAIN (COSTS OFF)
SELECT coalesce(CASE WHEN id <= 4 THEN code END, alt) AS kept, count(*) AS rows
FROM expression_bpchar
GROUP BY 1
ORDER BY kept NULLS LAST;

SELECT coalesce(CASE WHEN id <= 4 THEN code END, alt) AS kept, count(*) AS rows
FROM expression_bpchar
GROUP BY 1
ORDER BY kept NULLS LAST;

-- Proven character(4) width propagates into DISTINCT aggregates, while mixed
-- widths stay in PostgreSQL.
EXPLAIN (COSTS OFF)
SELECT count(DISTINCT CASE WHEN id <= 4 THEN code END) AS distinct_c4
FROM expression_bpchar;

SELECT count(DISTINCT CASE WHEN id <= 4 THEN code END) AS distinct_c4
FROM expression_bpchar;

-- Uses explain_text filtering to avoid PG15 vs PG16+ presorted-aggregate Sort.
SELECT btrim(ln) AS plan_line
FROM pg_temp.explain_text($$
SELECT count(DISTINCT CASE WHEN id <= 4 THEN code ELSE wide END) AS mixed_distinct
FROM expression_bpchar
$$) AS ln
WHERE ln ~ 'LagoDB Query Offload|Aggregate|Seq Scan';

SELECT count(DISTINCT CASE WHEN id <= 4 THEN code ELSE wide END) AS mixed_distinct
FROM expression_bpchar;

-- concat() normalizes untyped unknown literals to text at planning time, skips
-- NULLs (returning '' rather than NULL for concat(NULL)), keeps character(n)
-- padding bytes, and evaluates natively inside GROUP BY.
EXPLAIN (COSTS OFF)
SELECT concat('p:', code, NULL, '!') AS tag,
       octet_length(concat('p:', code, NULL, '!')) AS tag_bytes,
       concat('a', 'b') AS literals_only,
       concat(NULL) IS NULL AS null_only_is_null,
       octet_length(concat(NULL)) AS null_only_bytes,
       count(*) AS rows
FROM expression_bpchar
GROUP BY 1, 2, 3, 4, 5
ORDER BY tag;

SELECT concat('p:', code, NULL, '!') AS tag,
       octet_length(concat('p:', code, NULL, '!')) AS tag_bytes,
       concat('a', 'b') AS literals_only,
       concat(NULL) IS NULL AS null_only_is_null,
       octet_length(concat(NULL)) AS null_only_bytes,
       count(*) AS rows
FROM expression_bpchar
GROUP BY 1, 2, 3, 4, 5
ORDER BY tag;

-- BPCHAR equality in HAVING remains admitted after unifying scalar domains.
EXPLAIN (COSTS OFF)
SELECT code, count(*) AS rows
FROM expression_bpchar
GROUP BY code
HAVING CASE WHEN count(*) > 0 THEN code END = 'ab'
ORDER BY code;
SELECT code, count(*) AS rows
FROM expression_bpchar
GROUP BY code
HAVING CASE WHEN count(*) > 0 THEN code END = 'ab'
ORDER BY code;

DROP TABLE expression_bpchar;

RESET lagodb.query_batch_rows;
RESET lagodb.query_offload_mode;
RESET lagodb.customscan_mode;
RESET search_path;
DROP FUNCTION pg_temp.explain_text(text, boolean, boolean, boolean, boolean, boolean);
DROP SCHEMA query_offload_expressions CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
