--
-- JDBC_CATALOG
--
-- Read-only Iceberg JDBC Catalog v1 projection (pg_catalog.iceberg_tables and
-- pg_catalog.iceberg_namespace_properties) over managed Iceberg metadata rows:
-- object-tablespace filtering, partitioned and mixed-case table discovery,
-- implicit pg_catalog lookup, MVCC pointer visibility, prepared varchar
-- parameter binding, PUBLIC/schema/table privilege isolation, security_barrier
-- enforcement, read-only guards, and PostgreSQL rename/drop lifecycle.
--
-- Scope vs. sibling regression suites:
--   * jdbc_catalog.sql covers managed-table JDBC v1 discovery views in
--     PostgreSQL without starting an external query engine.
--   * spark_interop_v1.sql, spark_interop_v2.sql, and spark_interop_v3.sql
--     cover end-to-end Spark reads through the JDBC catalog.
--   * metadata_tracking.sql covers underlying iceberg.iceberg_metadata
--     transaction and savepoint state.
--   * iceberg_fdw_sqlite.sql covers foreign Iceberg tables against a SQLite
--     catalog; foreign tables are outside this managed-table projection.
--

\setenv PGDATABASE :DBNAME

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;

\set object_tablespace regress_jdbc
\i include/object_tablespace.sql

--
-- Catalog and namespace discovery
--

CREATE SCHEMA "JDBC Catalog";
CREATE TABLE "JDBC Catalog"."Events Mixed" (id integer)
USING iceberg TABLESPACE :"object_tablespace";
CREATE TABLE "JDBC Catalog".partitioned (id integer)
PARTITION BY LIST (id) USING iceberg TABLESPACE :"object_tablespace";
CREATE TABLE "JDBC Catalog".local_table (id integer) USING iceberg;
CREATE TABLE "JDBC Catalog".heap_table (id integer) USING heap;

-- Empty object-backed tables (including partitioned roots) are published and
-- resolve through implicit pg_catalog lookup even with an empty search_path.
SET search_path = '';

SELECT table_name,
       iceberg_type,
       metadata_location IS NOT NULL AS has_metadata,
       previous_metadata_location IS NULL AS has_no_previous
FROM iceberg_tables
WHERE catalog_name = current_database() AND table_namespace = 'JDBC Catalog'
ORDER BY table_name;

SELECT namespace, property_key, property_value
FROM iceberg_namespace_properties
WHERE catalog_name = current_database() AND namespace = 'JDBC Catalog';

RESET search_path;

--
-- MVCC pointer visibility and prepared lookup
--

-- The JDBC pointer is the existing catalog pointer, not a second publication.
SELECT metadata_location AS jdbc_initial
FROM iceberg_tables
WHERE table_namespace = 'JDBC Catalog' AND table_name = 'Events Mixed'
\gset

BEGIN;
INSERT INTO "JDBC Catalog"."Events Mixed" VALUES (1);
SELECT metadata_location = :'jdbc_initial' AS pointer_unchanged
FROM iceberg_tables
WHERE table_namespace = 'JDBC Catalog' AND table_name = 'Events Mixed';
COMMIT;

-- JDBC binds string parameters when loading a table by its native PG names.
PREPARE jdbc_load_table (varchar, varchar) AS
SELECT metadata_location <> :'jdbc_initial' AS pointer_advanced,
       previous_metadata_location = :'jdbc_initial' AS previous_matches
FROM iceberg_tables
WHERE table_namespace = $1 AND table_name = $2;
EXECUTE jdbc_load_table('JDBC Catalog', 'Events Mixed');
DEALLOCATE jdbc_load_table;

SELECT metadata_location AS jdbc_committed
FROM iceberg_tables
WHERE table_namespace = 'JDBC Catalog' AND table_name = 'Events Mixed'
\gset

BEGIN;
INSERT INTO "JDBC Catalog"."Events Mixed" VALUES (2);
ROLLBACK;

SELECT metadata_location = :'jdbc_committed' AS rollback_preserves_pointer
FROM iceberg_tables
WHERE table_namespace = 'JDBC Catalog' AND table_name = 'Events Mixed';

--
-- Privileges, security_barrier, and read-only protection
--

-- PUBLIC has no access to either catalog view until explicitly granted.
CREATE ROLE regress_jdbc_reader;

SET ROLE regress_jdbc_reader;
SELECT count(*) FROM iceberg_tables;
SELECT count(*) FROM iceberg_namespace_properties;
RESET ROLE;

-- Table SELECT alone does not expose a table or namespace without schema USAGE,
-- and view access must not expose the internal metadata table.
GRANT SELECT ON pg_catalog.iceberg_tables,
                pg_catalog.iceberg_namespace_properties TO regress_jdbc_reader;
GRANT SELECT ON "JDBC Catalog"."Events Mixed" TO regress_jdbc_reader;

SET ROLE regress_jdbc_reader;
SELECT count(*) AS visible_tables
FROM iceberg_tables WHERE table_namespace = 'JDBC Catalog';

SELECT count(*) AS visible_namespaces
FROM iceberg_namespace_properties WHERE namespace = 'JDBC Catalog';

SELECT count(*) FROM iceberg.iceberg_metadata;
RESET ROLE;

-- With schema USAGE, only the granted table is exposed, and security_barrier
-- prevents a non-leakproof predicate from probing hidden tables.
GRANT USAGE ON SCHEMA "JDBC Catalog" TO regress_jdbc_reader;

SET ROLE regress_jdbc_reader;
SELECT table_name FROM iceberg_tables
WHERE table_namespace = 'JDBC Catalog';

SELECT table_name FROM iceberg_tables
WHERE table_namespace = 'JDBC Catalog'
  AND 1 / CASE WHEN table_name = 'partitioned' THEN 0 ELSE 1 END = 1;

SELECT namespace FROM iceberg_namespace_properties
WHERE namespace = 'JDBC Catalog';

SELECT has_table_privilege('pg_catalog.iceberg_tables', 'INSERT,UPDATE,DELETE')
           AS tables_writable,
       has_table_privilege('pg_catalog.iceberg_namespace_properties', 'INSERT,UPDATE,DELETE')
           AS namespaces_writable;
RESET ROLE;

-- Even the view owner cannot mutate this projection.
UPDATE iceberg_tables SET metadata_location = 's3://invalid/metadata.json'
WHERE table_namespace = 'JDBC Catalog' AND table_name = 'Events Mixed';

--
-- Rename and drop lifecycle
--

-- PostgreSQL renames change discovery names without changing the pointer.
ALTER TABLE "JDBC Catalog"."Events Mixed" RENAME TO renamed;
ALTER SCHEMA "JDBC Catalog" RENAME TO jdbc_renamed;

SELECT metadata_location = :'jdbc_committed' AS rename_preserves_pointer
FROM iceberg_tables
WHERE table_namespace = 'jdbc_renamed' AND table_name = 'renamed';

SELECT count(*) AS old_namespace_entries
FROM iceberg_namespace_properties WHERE namespace = 'JDBC Catalog';

-- Dropping the object-backed tables removes both table and namespace entries
-- even while local Iceberg and heap tables remain in the schema. Wait for the
-- asynchronous DeleteTree maintenance items so later suites start with an
-- empty queue.
SELECT regexp_replace(value, '^[^:]+://[^/]+/', '') || '/' AS renamed_object_path
FROM lagodb.table_option_values
WHERE relid = 'jdbc_renamed.renamed'::regclass AND name = 'location'
\gset
SELECT regexp_replace(value, '^[^:]+://[^/]+/', '') || '/' AS partitioned_object_path
FROM lagodb.table_option_values
WHERE relid = 'jdbc_renamed.partitioned'::regclass AND name = 'location'
\gset

DROP TABLE jdbc_renamed.renamed;
DROP TABLE jdbc_renamed.partitioned;

SELECT count(*) AS remaining_catalog_tables
FROM iceberg_tables WHERE table_namespace = 'jdbc_renamed';

SELECT count(*) AS remaining_catalog_namespaces
FROM iceberg_namespace_properties WHERE namespace = 'jdbc_renamed';

\setenv LAGODB_REGRESS_OBJECT_PATH :renamed_object_path
\! bin/wait_for_maintenance_item 30
\setenv LAGODB_REGRESS_OBJECT_PATH :partitioned_object_path
\! bin/wait_for_maintenance_item 30

--
-- Cleanup
--

DROP SCHEMA jdbc_renamed CASCADE;
DROP OWNED BY regress_jdbc_reader;
DROP ROLE regress_jdbc_reader;
DROP TABLESPACE :"object_tablespace";
DROP EXTENSION lagodb_iceberg CASCADE;
\! rmdir "$LAGODB_REGRESS_TABLESPACE_PATH"
