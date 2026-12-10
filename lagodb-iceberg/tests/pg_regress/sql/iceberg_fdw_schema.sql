--
-- ICEBERG_FDW_SCHEMA
--
-- Foreign Iceberg table schema contracts, schema_id evolution, local foreign
-- DDL, remote table provisioning (create_remote_if_missing), IMPORT FOREIGN
-- SCHEMA (LIMIT TO / EXCEPT / strict), write-contract and NOT NULL validation,
-- decimal precision evolution, and foreign ANALYZE.
--
-- Scope vs. sibling regression suites:
--   * iceberg_fdw_schema.sql covers foreign schema contracts, local foreign
--     DDL, IMPORT FOREIGN SCHEMA, and foreign ANALYZE under native FDW with
--     lagodb.query_offload_mode = 'off'.
--   * iceberg_fdw_reads.sql covers native FDW read routing, v3 deletion
--     vectors, pushdown/parameter plan identity, nested JSONB, and decode error
--     recovery.
--   * iceberg_fdw_pruning.sql covers cross-spec physical partition pruning,
--     layout costing, V3 nanosecond predicate pushdown, and foreign scalar
--     predicate truth sets.
--   * iceberg_fdw_writes.sql covers writable foreign DML, COPY, and
--     transactions.
--   * iceberg_fdw_sqlite.sql covers SQLite catalog privileges, staged creation
--     DDL/savepoint lifecycle, and local catalog publication.
--   * query_offload_foreign_tables.sql and parallel_scans.sql cover
--     DataFusion offload and parallel worker execution over foreign tables.
--   * schema_ddl.sql covers managed Iceberg table schema evolution and
--     AlterTableHook/RenameColumnHook non-interference with native tables,
--     indexes, and foreign tables.
--

SELECT rest_uri AS regress_rest_uri
FROM lagodb_regress.object_storage_fixture
\gset

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA iceberg_fdw_schema;
SET search_path = iceberg_fdw_schema, public;

SET lagodb.query_offload_mode = 'off';
SET max_parallel_workers_per_gather = 0;

CREATE SERVER iceberg_schema_rest
TYPE 'rest'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (uri :'regress_rest_uri');

--
-- Foreign table definition, schema_id evolution, and local DDL
--

-- A column subset accepts PG type aliases and a different column order.
CREATE FOREIGN TABLE evolving (id int4, body pg_catalog.text)
SERVER iceberg_schema_rest OPTIONS (table 'fdw_schema.evolving');
SELECT * FROM evolving ORDER BY id;

-- Bind the historical definition while retaining the current data snapshot.
ALTER FOREIGN TABLE evolving OPTIONS (ADD schema_id '1');

-- DROP/ADD leaves a dropped attno; the local rename must not retarget the table.
ALTER FOREIGN TABLE evolving DROP COLUMN id;
ALTER FOREIGN TABLE evolving ADD COLUMN id integer;
ALTER FOREIGN TABLE evolving RENAME TO renamed;
SELECT * FROM renamed ORDER BY id;
ANALYZE renamed;
SELECT reltuples FROM pg_class WHERE oid = 'renamed'::regclass;

-- SET can select the current definition; DROP returns to the default.
ALTER FOREIGN TABLE renamed OPTIONS (SET schema_id '4');
SELECT * FROM renamed ORDER BY id;
ALTER FOREIGN TABLE renamed OPTIONS (DROP schema_id);
SELECT count(*) FROM renamed;

-- Changing table invalidates the cached plan and resolves the new target.
CREATE FOREIGN TABLE retargeted (id integer)
SERVER iceberg_schema_rest OPTIONS (table 'fdw_schema.evolving');
PREPARE iceberg_retarget AS
SELECT array_agg(id ORDER BY id) AS ids FROM retargeted;
EXECUTE iceberg_retarget;
ALTER FOREIGN TABLE retargeted OPTIONS (SET table 'fdw_schema.decimals');
EXECUTE iceberg_retarget;
DEALLOCATE iceberg_retarget;
DROP FOREIGN TABLE retargeted;

-- Unknown columns and incompatible explicit types are rejected during CREATE.
CREATE FOREIGN TABLE invalid_column (missing integer)
SERVER iceberg_schema_rest OPTIONS (table 'fdw_schema.evolving');
CREATE FOREIGN TABLE invalid_type (id bigint, body text)
SERVER iceberg_schema_rest OPTIONS (table 'fdw_schema.evolving');

-- IF NOT EXISTS leaves the existing definition intact without remote I/O for
-- both explicit-column and inferred-schema forms.
CREATE FOREIGN TABLE IF NOT EXISTS renamed (invalid_column bigint)
SERVER iceberg_schema_rest OPTIONS (table 'absent.remote');
CREATE FOREIGN TABLE IF NOT EXISTS renamed ()
SERVER iceberg_schema_rest OPTIONS (table 'absent.remote');

-- The removed mode option rejects the whole ALTER, including the ADD COLUMN.
ALTER FOREIGN TABLE renamed
    ADD COLUMN extra integer,
    OPTIONS (ADD mode 'read_write');
SELECT * FROM renamed ORDER BY id;

--
-- Remote table provisioning and inferred CREATE
--

-- Remote creation requires explicit provisioning intent.
CREATE FOREIGN TABLE created_without_definition ()
SERVER iceberg_schema_rest OPTIONS (table 'fdw_schema.created_by_lagodb');

-- A complete declaration plus explicit intent provisions the remote table.
CREATE FOREIGN TABLE created_by_lagodb (
    id bigint NOT NULL,
    body text,
    amount numeric(8,2),
    labels text[]
)
SERVER iceberg_schema_rest
OPTIONS (table 'fdw_schema.created_by_lagodb', create_remote_if_missing 'true');
INSERT INTO created_by_lagodb
VALUES (1, 'created', 12.34, ARRAY['one', 'two']);
SELECT * FROM created_by_lagodb;
DROP FOREIGN TABLE created_by_lagodb;

CREATE FOREIGN TABLE created_inferred ()
SERVER iceberg_schema_rest OPTIONS (table 'fdw_schema.created_by_lagodb');
SELECT attname, format_type(atttypid, atttypmod) AS type, attnotnull
FROM pg_attribute
WHERE attrelid = 'created_inferred'::regclass
  AND attnum > 0 AND NOT attisdropped
ORDER BY attnum;
DROP FOREIGN TABLE created_inferred;

-- A same-name temporary table must not intercept inferred foreign CREATE.
CREATE TEMP TABLE shadowed (local_only integer) USING heap;
CREATE FOREIGN TABLE shadowed ()
SERVER iceberg_schema_rest OPTIONS (table 'fdw_reads.filter_rows_v2');
SELECT c.relkind, array_agg(a.attname ORDER BY a.attnum) AS columns
FROM pg_class c
JOIN pg_attribute a ON a.attrelid = c.oid
WHERE c.oid = 'iceberg_fdw_schema.shadowed'::regclass
  AND a.attnum > 0 AND NOT a.attisdropped
GROUP BY c.relkind;
DROP FOREIGN TABLE iceberg_fdw_schema.shadowed;
DROP TABLE pg_temp.shadowed;

--
-- IMPORT FOREIGN SCHEMA and declaration compatibility
--

-- IMPORT splits namespace levels and preserves case without nested SQL quoting.
-- The generated table option also preserves the dotted table name.
-- Default import skips unsupported fields even when their names exceed PG
-- limits, whole lists with unsupported elements, and unsupported-only tables.
-- Inferred CREATE agrees on the resulting column set.
IMPORT FOREIGN SCHEMA "fdw_import.MixedCase" LIMIT TO ("rows.v3", unsupported_only)
FROM SERVER iceberg_schema_rest INTO iceberg_fdw_schema;
SELECT relname
FROM pg_class
WHERE relnamespace = 'iceberg_fdw_schema'::regnamespace
  AND relname IN ('rows.v3', 'unsupported_only')
ORDER BY relname;

CREATE FOREIGN TABLE inferred ()
SERVER iceberg_schema_rest OPTIONS (table 'FDW_IMPORT."MixedCase"."rows.v3"');
SELECT c.relname, a.attname, a.attnotnull
FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
WHERE a.attrelid IN ('"rows.v3"'::regclass, 'inferred'::regclass)
  AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY c.relname, a.attnum;
SELECT count(*) FROM "rows.v3";

-- Explicit subsets need not convert unsupported, undeclared remote fields;
-- a required remote field may be declared nullable for reads.
CREATE FOREIGN TABLE explicit (id integer)
SERVER iceberg_schema_rest OPTIONS (table 'fdw_import."MixedCase"."rows.v3"');
SELECT count(*) FROM explicit;

-- SERIAL is compared as integer; PG still creates its sequence and default.
CREATE FOREIGN TABLE serial_definition (id serial)
SERVER iceberg_schema_rest OPTIONS (table 'fdw_import."MixedCase"."rows.v3"');
SELECT pg_get_serial_sequence('serial_definition', 'id') AS serial_sequence;
DROP FOREIGN TABLE serial_definition;

-- Strict import succeeds for supported schemas and rejects unsupported types.
IMPORT FOREIGN SCHEMA fdw_schema LIMIT TO (evolving)
FROM SERVER iceberg_schema_rest INTO iceberg_fdw_schema OPTIONS (strict 'true');
SELECT option_value AS imported_schema_id
FROM pg_foreign_table, LATERAL pg_options_to_table(ftoptions)
WHERE ftrelid = 'evolving'::regclass
  AND option_name = 'schema_id';

IMPORT FOREIGN SCHEMA "fdw_import.MixedCase" LIMIT TO ("rows.v3")
FROM SERVER iceberg_schema_rest INTO iceberg_fdw_schema OPTIONS (strict 'true');

-- IMPORT EXCEPT excludes the named remote tables while importing the rest.
CREATE SCHEMA iceberg_fdw_schema_import;
IMPORT FOREIGN SCHEMA fdw_reads
EXCEPT (
    deletion_vectors_v3,
    partition_evolution_v2,
    dropped_partition_source_v2
)
FROM SERVER iceberg_schema_rest
INTO iceberg_fdw_schema_import;
SELECT foreign_table_name
FROM information_schema.foreign_tables
WHERE foreign_table_schema = 'iceberg_fdw_schema_import'
ORDER BY foreign_table_name;
SELECT * FROM iceberg_fdw_schema_import.import_rows_v2 ORDER BY id;

--
-- Schema drift, write contract, and NOT NULL validation
--

-- Writes bind the complete current schema even with an older definition ID
-- and reordered local columns. Roll back to leave the shared remote fixture intact.
CREATE FOREIGN TABLE writable (
    added integer, id integer, body text
)
SERVER iceberg_schema_rest
OPTIONS (table 'fdw_schema.evolving');
ALTER FOREIGN TABLE writable OPTIONS (ADD schema_id '1');
BEGIN;
INSERT INTO writable VALUES (30, 3, 'three');
SELECT body, id FROM writable WHERE id = 3;
ROLLBACK;

-- Unused historical columns do not prevent reading valid columns.
CREATE FOREIGN TABLE old_name (id integer, payload text)
SERVER iceberg_schema_rest OPTIONS (table 'fdw_schema.evolving', schema_id '0');
SELECT id FROM old_name WHERE id > 0 ORDER BY id;
-- Actually reading the old name still fails; it does not follow the rename.
SELECT payload FROM old_name;

-- Local RENAME COLUMN and schema selection repair the definition.
ALTER FOREIGN TABLE old_name RENAME COLUMN payload TO body;
ALTER FOREIGN TABLE old_name OPTIONS (SET schema_id '1');
SELECT body FROM old_name ORDER BY body;

-- Reading a subset is allowed; writing still needs all columns.
CREATE FOREIGN TABLE incomplete (id integer)
SERVER iceberg_schema_rest
OPTIONS (table 'fdw_reads.filter_rows_v2');
SELECT id FROM incomplete WHERE id = 2;
INSERT INTO incomplete VALUES (5);

-- The planner trusts a local NOT NULL before any scan can check it, so it
-- must name a required Iceberg field when the table is created.
CREATE FOREIGN TABLE invalid_required (id integer NOT NULL)
SERVER iceberg_schema_rest OPTIONS (table 'fdw_reads.filter_rows_v2');

-- An absent schema ID must fail even on an empty table and COUNT(*).
ALTER FOREIGN TABLE explicit OPTIONS (ADD schema_id '2147483647');
SELECT count(*) FROM explicit;

--
-- Decimal precision evolution and ANALYZE
--

-- Decimal declarations may differ in precision from the selected schema;
-- conversion uses the local numeric typmod as the remote precision evolves.
-- The promoted integer remains unused in these successful decimal reads.
CREATE FOREIGN TABLE decimals (
    id integer, amount numeric(6,2), promoted integer
)
SERVER iceberg_schema_rest OPTIONS (table 'fdw_schema.decimals', schema_id '0');
SELECT id, amount FROM decimals WHERE id < 3 ORDER BY id;
SELECT amount FROM decimals
WHERE id = 1 AND amount > 10 ORDER BY amount;
SELECT promoted FROM decimals WHERE id = 1;

-- ANALYZE reads every declared column. Remove the incompatible integer
-- before checking numeric overflow and MemoryContext cleanup in this backend.
-- Enable DETAIL only here to verify the local numeric(6,2) typmod message.
ALTER FOREIGN TABLE decimals DROP COLUMN promoted;
\set VERBOSITY default
ANALYZE decimals;
\set VERBOSITY terse

-- Native local type ALTER repairs the definition without narrowing values.
ALTER FOREIGN TABLE decimals ALTER COLUMN amount TYPE numeric;
SELECT amount FROM decimals WHERE id = 3;
ANALYZE decimals;
SELECT reltuples FROM pg_class WHERE oid = 'decimals'::regclass;

-- ANALYZE copies each sample with heap_form_tuple, which also reads dropped
-- attributes. A dropped varlena (text) column must read as NULL.
CREATE FOREIGN TABLE dropped_text (id integer, body text)
SERVER iceberg_schema_rest OPTIONS (table 'fdw_schema.evolving');
ALTER FOREIGN TABLE dropped_text DROP COLUMN body;
ANALYZE dropped_text;
SELECT reltuples FROM pg_class WHERE oid = 'dropped_text'::regclass;
DROP FOREIGN TABLE dropped_text;

--
-- Cleanup
--

RESET max_parallel_workers_per_gather;
RESET lagodb.query_offload_mode;
RESET search_path;

DROP SCHEMA iceberg_fdw_schema_import CASCADE;
DROP SCHEMA iceberg_fdw_schema CASCADE;
DROP SERVER iceberg_schema_rest CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
