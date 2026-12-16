--
-- DATABASE_STORAGE_POLICY
--
-- Database-level storage ownership guards for managed Iceberg tables:
--   * CREATE DATABASE ... TEMPLATE (ManagedDatabaseClonePolicy)
--   * ALTER DATABASE ... SET TABLESPACE (ManagedDatabaseRelocationGuard)
--
-- Scope vs. sibling regression suites:
--   * database_storage_policy.sql covers managed Iceberg storage inventory
--     and guards across local and object-backed tablespaces.
--   * storage_volume.sql covers lagodb_base storage-volume tablespace binding
--     and database-directory placement rules (CREATE/ALTER DATABASE ...
--     TABLESPACE <object_tablespace>).
--   * object_cleanup.sql covers table-level asynchronous remote DROP cleanup
--     and maintenance_queue transaction semantics.
--   * worker.sql covers template-database background-worker exclusion and
--     runtime worker lifecycles.
--
-- Managed vs. foreign tables:
--   Only managed Iceberg tables own database-scoped local (_iceberg) or
--   object-backed storage. Plain heap tables and foreign Iceberg tables do
--   not trigger these guards.
--

\set regress_database :DBNAME
\setenv PGDATABASE :DBNAME

--
-- Fixture setup: object-backed tablespace, local tablespaces, and template DB
--
\set object_tablespace regress_db_policy_object
\i include/object_tablespace.sql

-- Two local tablespaces: local_a holds explicit non-default Iceberg tables;
-- local_b serves as an empty relocation target for ALTER DATABASE SET TABLESPACE.
SELECT '/tmp/iceberg_regress_db_policy_local_a_' || gen_random_uuid()
           AS local_a_dir,
       '/tmp/iceberg_regress_db_policy_local_b_' || gen_random_uuid()
           AS local_b_dir
\gset
\setenv LAGODB_REGRESS_LOCAL_A_DIR :local_a_dir
\setenv LAGODB_REGRESS_LOCAL_B_DIR :local_b_dir
\! mkdir -p "$LAGODB_REGRESS_LOCAL_A_DIR" "$LAGODB_REGRESS_LOCAL_B_DIR"
CREATE TABLESPACE regress_db_policy_local_a
    LOCATION :'local_a_dir';
CREATE TABLESPACE regress_db_policy_local_b
    LOCATION :'local_b_dir';

-- Template status prevents background workers from connecting during clone
-- and relocation checks.
CREATE DATABASE iceberg_policy_source TEMPLATE template0 IS_TEMPLATE true;
\connect iceberg_policy_source
CREATE EXTENSION lagodb_base;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA policy_test;

CREATE TABLE policy_test.heap_control (id integer, label text);
INSERT INTO policy_test.heap_control VALUES (1, 'keep');

--
-- CREATE DATABASE ... TEMPLATE: baseline, local storage, and object storage
--

-- Positive baseline: a database without managed Iceberg storage clones cleanly
-- and preserves non-managed tables.
\connect :regress_database
CREATE DATABASE iceberg_policy_copy
    TEMPLATE iceberg_policy_source IS_TEMPLATE true;
SELECT datname, datistemplate
FROM pg_database
WHERE datname = 'iceberg_policy_copy';

\connect iceberg_policy_copy
SELECT id, label FROM policy_test.heap_control ORDER BY id;

\connect :regress_database
ALTER DATABASE iceberg_policy_copy IS_TEMPLATE false;
DROP DATABASE iceberg_policy_copy WITH (FORCE);

-- Local managed Iceberg table in pg_default blocks cloning.
\connect iceberg_policy_source
CREATE TABLE policy_test.local_default (id integer) USING iceberg;
INSERT INTO policy_test.local_default VALUES (10), (20);

\connect :regress_database
CREATE DATABASE iceberg_policy_copy
    TEMPLATE iceberg_policy_source IS_TEMPLATE true;

-- Local managed Iceberg table in an explicit non-default local tablespace
-- also blocks cloning.
\connect iceberg_policy_source
DROP TABLE policy_test.local_default;
CREATE TABLE policy_test.local_explicit (id integer)
    USING iceberg TABLESPACE regress_db_policy_local_a;
INSERT INTO policy_test.local_explicit VALUES (30);

\connect :regress_database
CREATE DATABASE iceberg_policy_copy
    TEMPLATE iceberg_policy_source IS_TEMPLATE true;

-- Dropping the last local managed table removes its _iceberg directory
-- synchronously on commit, immediately unblocking cloning without CHECKPOINT.
\connect iceberg_policy_source
DROP TABLE policy_test.local_explicit;

\connect :regress_database
CREATE DATABASE iceberg_policy_copy
    TEMPLATE iceberg_policy_source IS_TEMPLATE true;
SELECT datname, datistemplate
FROM pg_database
WHERE datname = 'iceberg_policy_copy';
ALTER DATABASE iceberg_policy_copy IS_TEMPLATE false;
DROP DATABASE iceberg_policy_copy WITH (FORCE);

-- Object-backed managed Iceberg table writes real objects and blocks cloning.
\connect iceberg_policy_source
CREATE TABLE policy_test.clone_remote (id integer)
    USING iceberg TABLESPACE :"object_tablespace";
INSERT INTO policy_test.clone_remote VALUES (40), (50);
SELECT regexp_replace(value, '^[^:]+://[^/]+/', '') || '/' AS clone_remote_path
FROM lagodb.table_option_values
WHERE relid = 'policy_test.clone_remote'::regclass AND name = 'location'
\gset
SELECT objects AS clone_remote_objects_before
FROM lagodb.observe_object_tree(
    :'object_volume_id', :'object_bucket', :'clone_remote_path'
);

\connect :regress_database
CREATE DATABASE iceberg_policy_copy
    TEMPLATE iceberg_policy_source IS_TEMPLATE true;

-- Do not issue CHECKPOINT: the clone guard must flush pending main-fork unlinks
-- before treating remaining files in object-backed tablespaces as live storage.
\connect iceberg_policy_source
DROP TABLE policy_test.clone_remote;

\connect :regress_database
CREATE DATABASE iceberg_policy_copy
    TEMPLATE iceberg_policy_source IS_TEMPLATE true;
SELECT datname, datistemplate
FROM pg_database
WHERE datname = 'iceberg_policy_copy';
ALTER DATABASE iceberg_policy_copy IS_TEMPLATE false;
DROP DATABASE iceberg_policy_copy WITH (FORCE);

--
-- ALTER DATABASE ... SET TABLESPACE: default vs. non-default and object tables
--
\connect iceberg_policy_source
CREATE TABLE policy_test.reloc_default (id integer) USING iceberg;
INSERT INTO policy_test.reloc_default VALUES (100);
CREATE TABLE policy_test.reloc_local_a (id integer)
    USING iceberg TABLESPACE regress_db_policy_local_a;
INSERT INTO policy_test.reloc_local_a VALUES (200);
CREATE TABLE policy_test.reloc_remote (id integer)
    USING iceberg TABLESPACE :"object_tablespace";
INSERT INTO policy_test.reloc_remote VALUES (300);
SELECT regexp_replace(value, '^[^:]+://[^/]+/', '') || '/' AS reloc_remote_path
FROM lagodb.table_option_values
WHERE relid = 'policy_test.reloc_remote'::regclass AND name = 'location'
\gset
SELECT objects AS reloc_remote_objects_before
FROM lagodb.observe_object_tree(
    :'object_volume_id', :'object_bucket', :'reloc_remote_path'
);

-- A local managed Iceberg table in the current default tablespace blocks
-- relocation to a different tablespace, while same-tablespace SET TABLESPACE
-- remains a PostgreSQL no-op.
\connect :regress_database
ALTER DATABASE iceberg_policy_source
    SET TABLESPACE regress_db_policy_local_b;
ALTER DATABASE iceberg_policy_source
    SET TABLESPACE pg_default;

-- Dropping the default-tablespace managed table unblocks relocation even while
-- managed Iceberg tables remain in explicit non-default local and object-backed
-- tablespaces (which movedb() does not move).
\connect iceberg_policy_source
DROP TABLE policy_test.reloc_default;

\connect :regress_database
ALTER DATABASE iceberg_policy_source
    SET TABLESPACE regress_db_policy_local_b;
SELECT d.datname, t.spcname
FROM pg_database AS d
JOIN pg_tablespace AS t ON t.oid = d.dattablespace
WHERE d.datname = 'iceberg_policy_source';

-- All surviving relations (moved heap table, non-default local Iceberg table,
-- and object-backed Iceberg table) remain readable after relocation.
\connect iceberg_policy_source
SELECT id, label FROM policy_test.heap_control ORDER BY id;
SELECT id FROM policy_test.reloc_local_a ORDER BY id;
SELECT id FROM policy_test.reloc_remote ORDER BY id;
DROP TABLE policy_test.reloc_local_a, policy_test.reloc_remote;

--
-- Background remote cleanup verification and cleanup
--
\connect :regress_database
ALTER DATABASE iceberg_policy_source IS_TEMPLATE false;

\connect iceberg_policy_source
\setenv PGDATABASE :DBNAME
SELECT lagodb.request_worker_wakeup('lagodb_base', 'maintenance');

\setenv LAGODB_REGRESS_OBJECT_PATH :clone_remote_path
\! bin/wait_for_maintenance_item 30
\setenv LAGODB_REGRESS_OBJECT_PATH :reloc_remote_path
\! bin/wait_for_maintenance_item 30

SELECT 'clone_remote' AS table_name, objects
FROM lagodb.observe_object_tree(
    :'object_volume_id', :'object_bucket', :'clone_remote_path'
)
UNION ALL
SELECT 'reloc_remote' AS table_name, objects
FROM lagodb.observe_object_tree(
    :'object_volume_id', :'object_bucket', :'reloc_remote_path'
)
ORDER BY table_name;

\connect :regress_database
\setenv PGDATABASE :DBNAME
DROP DATABASE iceberg_policy_source WITH (FORCE);
DROP TABLESPACE regress_db_policy_local_b;
DROP TABLESPACE regress_db_policy_local_a;
DROP TABLESPACE :"object_tablespace";
\! rmdir "$LAGODB_REGRESS_TABLESPACE_PATH" "$LAGODB_REGRESS_LOCAL_A_DIR" "$LAGODB_REGRESS_LOCAL_B_DIR"
