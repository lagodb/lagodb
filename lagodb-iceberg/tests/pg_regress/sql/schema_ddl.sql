--
-- SCHEMA_DDL
--
-- Managed Iceberg table schema evolution (ADD COLUMN, DROP NOT NULL, RENAME
-- COLUMN, DROP COLUMN, multi-command and same-statement column replacement,
-- partitioned tables, transactional/savepoint lifecycle), domain-default and
-- unsupported ALTER guards, AlterTableHook/RenameColumnHook non-interference
-- with native indexes and non-owner lock ordering, dependency-driven column
-- drop protection, and enum/composite type dependency guards.
--
-- Scope vs. sibling regression suites:
--   * schema_ddl.sql covers managed Iceberg schema evolution, DDL hook
--     non-interference, dependency-drop protection, and enum/composite guards.
--   * table_ddl.sql covers managed CREATE TABLE, unlogged tables, table
--     options, LIKE/inheritance normalization, and storage lifecycle.
--   * partitioned_table.sql covers managed partitioned table DDL, partition
--     key renames, and routing.
--   * iceberg_fdw_schema.sql covers foreign Iceberg table schema contracts,
--     schema_id evolution, and IMPORT FOREIGN SCHEMA.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA schema_ddl_test;
SET search_path = schema_ddl_test, public;

--
-- Core schema evolution
--

CREATE TABLE evolution_t (
    id integer NOT NULL,
    payload text NOT NULL
) USING iceberg;

INSERT INTO evolution_t VALUES (1, 'one'), (2, 'two');

SELECT metadata_location AS loc0
FROM iceberg.iceberg_metadata
WHERE relid = 'evolution_t'::regclass \gset

ALTER TABLE evolution_t ADD COLUMN extra bigint;

SELECT metadata_location <> :'loc0' AS changed
FROM iceberg.iceberg_metadata
WHERE relid = 'evolution_t'::regclass;

INSERT INTO evolution_t (id, payload, extra) VALUES (3, 'three', 30);
SELECT count(*) AS rows, count(extra) AS extra_values, sum(extra) AS extra_sum
FROM evolution_t;

SELECT metadata_location AS loc_after_add
FROM iceberg.iceberg_metadata
WHERE relid = 'evolution_t'::regclass \gset

ALTER TABLE evolution_t ALTER COLUMN payload DROP NOT NULL;

SELECT metadata_location <> :'loc_after_add' AS changed
FROM iceberg.iceberg_metadata
WHERE relid = 'evolution_t'::regclass;

INSERT INTO evolution_t (id, payload, extra) VALUES (4, NULL, 40);
SELECT count(*) FILTER (WHERE payload IS NULL) AS null_payloads
FROM evolution_t;

SELECT metadata_location AS loc_after_drop_not_null
FROM iceberg.iceberg_metadata
WHERE relid = 'evolution_t'::regclass \gset

ALTER TABLE evolution_t RENAME COLUMN payload TO body;

SELECT metadata_location <> :'loc_after_drop_not_null' AS changed
FROM iceberg.iceberg_metadata
WHERE relid = 'evolution_t'::regclass;

INSERT INTO evolution_t (id, body, extra) VALUES (5, 'five', 50);
SELECT count(*) FILTER (WHERE body = 'five') AS renamed_reads
FROM evolution_t;

SELECT metadata_location AS loc_after_rename
FROM iceberg.iceberg_metadata
WHERE relid = 'evolution_t'::regclass \gset

ALTER TABLE evolution_t DROP COLUMN extra;

SELECT metadata_location <> :'loc_after_rename' AS changed
FROM iceberg.iceberg_metadata
WHERE relid = 'evolution_t'::regclass;

INSERT INTO evolution_t (id, body) VALUES (6, 'six');

SELECT string_agg(attname, ',' ORDER BY attnum) AS live_columns
FROM pg_attribute
WHERE attrelid = 'evolution_t'::regclass
  AND attnum > 0
  AND NOT attisdropped;

SELECT count(*) AS rows, count(body) AS body_values FROM evolution_t;

-- Multi-command ALTER combines ADD and DROP in one schema update.
CREATE TABLE multicmd_t (
    id integer NOT NULL,
    old_value integer
) USING iceberg;

ALTER TABLE multicmd_t
    ADD COLUMN added_optional integer,
    DROP COLUMN old_value;

INSERT INTO multicmd_t (id, added_optional) VALUES (1, NULL), (2, 20);

SELECT string_agg(attname, ',' ORDER BY attnum) AS live_columns
FROM pg_attribute
WHERE attrelid = 'multicmd_t'::regclass
  AND attnum > 0
  AND NOT attisdropped;

SELECT count(*) AS rows,
       count(added_optional) AS added_values,
       sum(added_optional) AS added_sum
FROM multicmd_t;

-- Same-statement DROP and ADD reusing a column name applies DROP before ADD.
CREATE TABLE replace_same_stmt_t (
    id integer NOT NULL,
    a text
) USING iceberg;

INSERT INTO replace_same_stmt_t (id, a) VALUES (1, 'old');

ALTER TABLE replace_same_stmt_t
    ADD COLUMN a integer,
    DROP COLUMN a;

INSERT INTO replace_same_stmt_t (id, a) VALUES (2, 20);

SELECT string_agg(attname || ':' || atttypid::regtype::text, ',' ORDER BY attnum) AS live_columns
FROM pg_attribute
WHERE attrelid = 'replace_same_stmt_t'::regclass
  AND attnum > 0
  AND NOT attisdropped;

SELECT count(*) AS rows, count(a) AS a_values, sum(a) AS a_sum
FROM replace_same_stmt_t;

-- Dropping a NOT NULL column preserves historical rows and live columns.
CREATE TABLE drop_required_t (
    id integer NOT NULL,
    dropped_required integer NOT NULL,
    keep_value text
) USING iceberg;

INSERT INTO drop_required_t VALUES (1, 10, 'before');
ALTER TABLE drop_required_t DROP COLUMN dropped_required;
INSERT INTO drop_required_t (id, keep_value) VALUES (2, 'after');

SELECT string_agg(attname, ',' ORDER BY attnum) AS live_columns
FROM pg_attribute
WHERE attrelid = 'drop_required_t'::regclass
  AND attnum > 0
  AND NOT attisdropped;

SELECT count(*) AS rows, string_agg(keep_value, ',' ORDER BY id) AS kept
FROM drop_required_t;

-- Schema evolution across partitioned Iceberg tables spans historical and new files.
CREATE TABLE part_root_t (
    id integer NOT NULL,
    region text NOT NULL,
    payload text
) PARTITION BY LIST (region) USING iceberg;

INSERT INTO part_root_t VALUES (1, 'east', 'one'), (101, 'west', 'one hundred one');
ALTER TABLE part_root_t ADD COLUMN extra integer;
INSERT INTO part_root_t (id, region, payload, extra)
VALUES (2, 'east', 'two', 20),
       (102, 'west', 'one hundred two', 120);

SELECT count(*) AS rows, count(extra) AS extra_values, sum(extra) AS extra_sum
FROM part_root_t;

ALTER TABLE part_root_t DROP COLUMN extra;
ALTER TABLE part_root_t RENAME COLUMN payload TO body;

INSERT INTO part_root_t (id, region, body)
VALUES (3, 'east', 'three'), (103, 'west', 'one hundred three');

SELECT string_agg(attname, ',' ORDER BY attnum) AS live_columns
FROM pg_attribute
WHERE attrelid = 'part_root_t'::regclass
  AND attnum > 0
  AND NOT attisdropped;

SELECT count(*) AS rows, count(body) AS body_values FROM part_root_t;

--
-- Transactional schema evolution, name-reuse epochs, and savepoints
--

CREATE TABLE tx_t (
    id integer NOT NULL
) USING iceberg;

BEGIN;
ALTER TABLE tx_t ADD COLUMN tx_value integer;
INSERT INTO tx_t (id, tx_value) VALUES (1, 100);
SELECT count(*) AS rows, sum(tx_value) AS tx_sum FROM tx_t;
COMMIT;

SELECT count(*) AS rows, sum(tx_value) AS tx_sum FROM tx_t;

-- Adding, writing, dropping, and later re-adding a column name starts a fresh field ID.
CREATE TABLE epoch_t (
    id integer NOT NULL
) USING iceberg;

BEGIN;
ALTER TABLE epoch_t ADD COLUMN transient integer;
INSERT INTO epoch_t (id, transient) VALUES (1, 10);
ALTER TABLE epoch_t DROP COLUMN transient;
SELECT string_agg(attname, ',' ORDER BY attnum) AS live_columns
FROM pg_attribute
WHERE attrelid = 'epoch_t'::regclass
  AND attnum > 0
  AND NOT attisdropped;
COMMIT;

SELECT count(*) AS rows FROM epoch_t;

ALTER TABLE epoch_t ADD COLUMN transient integer;
INSERT INTO epoch_t (id, transient) VALUES (2, 20);

SELECT count(*) AS rows,
       count(transient) AS transient_values,
       sum(transient) AS transient_sum
FROM epoch_t;

-- Savepoint rollback and release preserve exact staged schema states.
CREATE TABLE savepoint_t (
    id integer NOT NULL,
    must_keep integer NOT NULL
) USING iceberg;

BEGIN;
ALTER TABLE savepoint_t ADD COLUMN keep_col integer;
SAVEPOINT sp_rollback_add;
ALTER TABLE savepoint_t ADD COLUMN rolled_col integer;
ROLLBACK TO sp_rollback_add;
INSERT INTO savepoint_t (id, must_keep, keep_col) VALUES (1, 1, 10);
COMMIT;

ALTER TABLE savepoint_t ADD COLUMN rolled_col integer;
INSERT INTO savepoint_t (id, must_keep, keep_col, rolled_col)
VALUES (2, 2, 20, 200);

BEGIN;
SAVEPOINT sp_release;
ALTER TABLE savepoint_t ADD COLUMN released_col integer;
RELEASE SAVEPOINT sp_release;
SAVEPOINT sp_release_sibling;
ALTER TABLE savepoint_t ADD COLUMN sibling_rolled integer;
ROLLBACK TO sp_release_sibling;
INSERT INTO savepoint_t (id, must_keep, keep_col, rolled_col, released_col)
VALUES (3, 3, 30, 300, 3000);
COMMIT;

ALTER TABLE savepoint_t ADD COLUMN sibling_rolled integer;

BEGIN;
SAVEPOINT sp_rename;
ALTER TABLE savepoint_t RENAME COLUMN keep_col TO keep_renamed;
ROLLBACK TO sp_rename;
INSERT INTO savepoint_t
    (id, must_keep, keep_col, rolled_col, released_col, sibling_rolled)
VALUES (4, 4, 40, 400, 4000, 40000);
COMMIT;

BEGIN;
SAVEPOINT sp_drop;
ALTER TABLE savepoint_t DROP COLUMN rolled_col;
ROLLBACK TO sp_drop;
INSERT INTO savepoint_t
    (id, must_keep, keep_col, rolled_col, released_col, sibling_rolled)
VALUES (5, 5, 50, 500, 5000, 50000);
COMMIT;

BEGIN;
SAVEPOINT sp_drop_not_null;
ALTER TABLE savepoint_t ALTER COLUMN must_keep DROP NOT NULL;
ROLLBACK TO sp_drop_not_null;
INSERT INTO savepoint_t
    (id, must_keep, keep_col, rolled_col, released_col, sibling_rolled)
VALUES (6, 6, 60, 600, 6000, 60000);
COMMIT;

SELECT string_agg(attname, ',' ORDER BY attnum) AS live_columns
FROM pg_attribute
WHERE attrelid = 'savepoint_t'::regclass
  AND attnum > 0
  AND NOT attisdropped;

SELECT * FROM savepoint_t ORDER BY id;

--
-- Domain defaults and unsupported ALTER TABLE / RENAME guards
--

-- Type defaults require the same old-file backfill as an explicit DEFAULT.
CREATE DOMAIN schema_default_int AS integer DEFAULT 7;
CREATE DOMAIN schema_default_child AS schema_default_int;
CREATE TABLE domain_default_t (
    id integer, created_value schema_default_int
) USING iceberg;

-- Empty tables and inherited domain defaults follow the same admission policy.
ALTER TABLE domain_default_t ADD COLUMN added_value schema_default_child;
INSERT INTO domain_default_t (id) VALUES (1);
ALTER TABLE domain_default_t ADD COLUMN added_value schema_default_int;

-- Removing the type default makes ADD COLUMN valid; CREATE/INSERT kept it.
ALTER DOMAIN schema_default_int DROP DEFAULT;
ALTER TABLE domain_default_t ADD COLUMN added_value schema_default_int;
SELECT id, created_value, added_value FROM domain_default_t;

-- Representative unsupported ALTER TABLE subcommands across each rejection path.
ALTER TABLE evolution_t ADD COLUMN bad_required integer NOT NULL;
ALTER TABLE evolution_t ADD COLUMN bad_default integer DEFAULT 1;
ALTER TABLE evolution_t ADD COLUMN bad_serial serial;
ALTER TABLE evolution_t ADD COLUMN IF NOT EXISTS maybe_bad integer;
ALTER TABLE evolution_t ALTER COLUMN id TYPE bigint;
ALTER TABLE evolution_t ALTER COLUMN id SET NOT NULL;
ALTER TABLE evolution_t ALTER COLUMN id SET DEFAULT 1;
ALTER TABLE evolution_t DROP COLUMN IF EXISTS maybe_bad;
ALTER TABLE evolution_t DROP COLUMN body CASCADE;

-- Renaming a column on a missing relation must leave PG's native ERROR / NOTICE intact.
ALTER TABLE missing_t RENAME COLUMN id TO renamed_id;
SET client_min_messages = notice;
ALTER TABLE IF EXISTS missing_t RENAME COLUMN id TO renamed_id;
RESET client_min_messages;
ALTER FOREIGN TABLE missing_t RENAME COLUMN id TO renamed_id;

--
-- Managed ALTER/RENAME hook non-interference with native tables and indexes
--

-- Managed ALTER/RENAME hooks must preserve PG's weaker index-rename lock
-- (including partitioned indexes and ALTER INDEX renaming a plain table) and
-- must not interfere with index attribute renames.
CREATE TABLE rename_target (id integer) USING heap;
CREATE INDEX rename_index ON rename_target (id);
CREATE TABLE rename_partitioned (id integer) PARTITION BY RANGE (id);
CREATE INDEX rename_partitioned_index ON rename_partitioned (id);

BEGIN;
ALTER INDEX rename_index RENAME TO renamed_index;
ALTER INDEX rename_partitioned_index RENAME TO renamed_partitioned_index;
SELECT relation::regclass, mode
FROM pg_locks
WHERE pid = pg_backend_pid() AND granted AND locktype = 'relation'
  AND relation IN ('renamed_index'::regclass,
                   'renamed_partitioned_index'::regclass)
ORDER BY relation::regclass::text COLLATE "C", mode COLLATE "C";
ALTER INDEX rename_target RENAME TO renamed_target;
SELECT mode
FROM pg_locks
WHERE pid = pg_backend_pid() AND granted AND locktype = 'relation'
  AND relation = 'renamed_target'::regclass;
COMMIT;

ALTER TABLE renamed_index RENAME COLUMN id TO renamed_id;
SELECT attname
FROM pg_attribute
WHERE attrelid = 'renamed_index'::regclass AND attnum = 1;

-- A reader holds AccessShareLock in another backend. Unauthorized ALTER and
-- RENAME through managed DDL hooks must report ownership errors before waiting
-- for an exclusive lock on both native heap and foreign tables.
DROP EXTENSION IF EXISTS dblink;
CREATE EXTENSION dblink;
CREATE TABLE ddl_heap (id integer) USING heap;
CREATE FOREIGN DATA WRAPPER schema_ddl_dummy_fdw;
CREATE SERVER schema_ddl_dummy_server FOREIGN DATA WRAPPER schema_ddl_dummy_fdw;
CREATE FOREIGN TABLE ddl_foreign (id integer, body text)
SERVER schema_ddl_dummy_server;
CREATE ROLE regress_iceberg_ddl_nonowner;
GRANT USAGE ON SCHEMA schema_ddl_test TO regress_iceberg_ddl_nonowner;

SELECT dblink_connect('ddl_reader', format(
    'host=localhost port=%s dbname=%I',
    current_setting('port'), current_database()));
SELECT dblink_exec('ddl_reader', 'BEGIN');
SELECT dblink_exec('ddl_reader',
    'PREPARE hold_locks AS
     SELECT id FROM schema_ddl_test.ddl_heap
     UNION ALL SELECT id FROM schema_ddl_test.ddl_foreign');
SELECT DISTINCT relation::regclass::text COLLATE "C" AS relation,
                mode COLLATE "C" AS mode
FROM pg_locks
WHERE pid <> pg_backend_pid() AND granted AND locktype = 'relation'
  AND relation IN ('ddl_heap'::regclass, 'ddl_foreign'::regclass)
ORDER BY 1, 2;

SET lock_timeout = '500ms';
SET ROLE regress_iceberg_ddl_nonowner;
ALTER TABLE ddl_heap ADD COLUMN extra integer;
ALTER TABLE ddl_heap RENAME TO ddl_heap_renamed;
ALTER FOREIGN TABLE ddl_foreign ADD COLUMN extra integer;
ALTER FOREIGN TABLE ddl_foreign RENAME COLUMN body TO renamed_body;
ALTER FOREIGN TABLE ddl_foreign RENAME TO ddl_foreign_renamed;
RESET ROLE;
RESET lock_timeout;

SELECT dblink_exec('ddl_reader', 'ROLLBACK');
SELECT dblink_disconnect('ddl_reader');
REVOKE USAGE ON SCHEMA schema_ddl_test FROM regress_iceberg_ddl_nonowner;
DROP ROLE regress_iceberg_ddl_nonowner;
DROP FOREIGN TABLE ddl_foreign;
DROP SERVER schema_ddl_dummy_server;
DROP FOREIGN DATA WRAPPER schema_ddl_dummy_fdw;
DROP EXTENSION dblink;

--
-- Dependency-driven column-drop guard
--

-- Only the supported ALTER TABLE DROP COLUMN path may drop an Iceberg column.
CREATE COLLATION drop_me FROM "C";
CREATE TABLE dependency_t (
    id integer,
    value text COLLATE drop_me
) USING iceberg;
INSERT INTO dependency_t VALUES (1, 'kept');

DROP COLLATION drop_me CASCADE;

SELECT string_agg(attname, ',' ORDER BY attnum) AS live_columns
FROM pg_attribute
WHERE attrelid = 'dependency_t'::regclass
  AND attnum > 0
  AND NOT attisdropped;
SELECT count(*) AS rows_after_rejected_dependency_drop FROM dependency_t;

--
-- Enum and composite type dependency guards
--

-- Enum labels are stored as text; ADD VALUE preserves existing data.
CREATE TYPE storage_label AS ENUM ('red', 'green');
CREATE TABLE storage_label_heap (value storage_label);
INSERT INTO storage_label_heap VALUES ('red');
CREATE TABLE storage_label_direct (value storage_label) USING iceberg;
INSERT INTO storage_label_direct VALUES ('red');
ALTER TYPE storage_label ADD VALUE 'blue';
INSERT INTO storage_label_direct VALUES ('blue');

-- Direct managed columns must prevent enum label renames.
ALTER TYPE storage_label RENAME VALUE 'red' TO 'scarlet';
SELECT value FROM storage_label_direct ORDER BY value;
DROP TABLE storage_label_direct;

-- A heap dependency alone does not restrict native enum DDL.
-- Inspect locks before COMMIT can release them automatically.
BEGIN;
ALTER TYPE storage_label RENAME VALUE 'red' TO 'scarlet';
SELECT count(*) AS retained_inspection_locks
FROM pg_locks
WHERE pid = pg_backend_pid()
  AND relation = 'storage_label_heap'::regclass
  AND mode = 'AccessShareLock';
COMMIT;
SELECT value FROM storage_label_heap;

-- Nested managed columns through domains and composite arrays must prevent
-- composite attribute DDL (PostCreate/Drop/PostAlter) and enum label renames.
CREATE DOMAIN storage_label_domain AS storage_label;
CREATE TYPE storage_label_record AS (labels storage_label_domain[]);
CREATE DOMAIN storage_label_records AS storage_label_record[];
ALTER TABLE storage_label_heap ADD COLUMN records storage_label_records;
UPDATE storage_label_heap SET records =
    ARRAY[ROW(ARRAY[value::storage_label_domain, NULL])::storage_label_record, NULL];
CREATE TABLE storage_label_nested (records storage_label_records) USING iceberg;
INSERT INTO storage_label_nested SELECT records FROM storage_label_heap;

ALTER TYPE storage_label_record ADD ATTRIBUTE extra integer;
ALTER TYPE storage_label_record DROP ATTRIBUTE labels;
ALTER TYPE storage_label_record RENAME ATTRIBUTE labels TO renamed_labels;
ALTER TYPE storage_label RENAME VALUE 'scarlet' TO 'crimson';
SELECT (records[1]).labels AS labels FROM storage_label_nested;
DROP TABLE storage_label_nested;

-- Ordinary stored columns permit attribute and enum DDL once managed dependencies are gone.
ALTER TYPE storage_label_record ADD ATTRIBUTE extra integer;
ALTER TYPE storage_label_record DROP ATTRIBUTE extra;
ALTER TYPE storage_label_record RENAME ATTRIBUTE labels TO renamed_labels;
ALTER TYPE storage_label RENAME VALUE 'scarlet' TO 'crimson';
SELECT value, (records[1]).renamed_labels AS labels FROM storage_label_heap;

--
-- Cleanup
--

RESET search_path;

DROP SCHEMA schema_ddl_test CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
