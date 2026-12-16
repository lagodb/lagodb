--
-- TRANSACTION_RESOURCES
--
-- Physical storage-resource lifecycle managed by StorageTransactionResource on
-- both local and object-backed Iceberg tablespaces: transaction abort cleanup
-- of newly written data and delete files, committed file retention, savepoint
-- rollback isolation, RELEASE SAVEPOINT resource promotion on outer abort, and
-- nested savepoint cleanup.
--
-- Scope vs. sibling regression suites:
--   * transaction_resources.sql covers physical local file and remote S3
--     object cleanup driven by StorageTransactionResource across transaction
--     and savepoint boundaries.
--   * metadata_tracking.sql covers logical iceberg.iceberg_metadata catalog
--     pointer transitions, savepoint action-log history, isolation guards, and
--     2PC rejection.
--   * transactional_writes.sql covers DML/COPY frame aborts, same-transaction
--     RowDelta visibility, cursors, and nested SPI command-ID ordering.
--   * object_cleanup.sql covers table-level DROP/TRUNCATE cleanup and
--     lagodb.maintenance_queue semantics.
--   * table_ddl.sql covers subtransaction CREATE/DROP directory lifecycles.
--
-- Managed vs. foreign tables:
--   Only managed Iceberg tables track local files and uploaded remote objects
--   through StorageTransactionResource. Foreign Iceberg table transactions are
--   covered in iceberg_fdw_writes.sql.
--

-- Export PGDATABASE for include/object_tablespace.sql and wait scripts.
\setenv PGDATABASE :DBNAME

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA transaction_resources_test;
SET search_path = transaction_resources_test, public;

-- ============================================================================
-- Local tablespace: DML abort, commit retention, and UPDATE/DELETE rollback.
-- ============================================================================

CREATE TABLE abort_insert (id integer) USING iceberg;
SELECT pg_relation_filepath('abort_insert'::regclass) || '_iceberg' AS tbl_dir \gset

SELECT count(*) AS data_files_before_insert
FROM pg_ls_dir(:'tbl_dir' || '/data', true, false);

-- Rolled-back INSERT writes a data file during the transaction and unlinks it
-- on ROLLBACK.
BEGIN;
INSERT INTO abort_insert SELECT g FROM generate_series(1, 100) AS g;
SELECT count(*) AS data_files_before_abort
FROM pg_ls_dir(:'tbl_dir' || '/data', true, false);
ROLLBACK;

SELECT count(*) AS data_files_after_abort
FROM pg_ls_dir(:'tbl_dir' || '/data', true, false);
SELECT count(*) AS rows_after_abort FROM abort_insert;

-- Committed INSERT preserves its data file on disk.
INSERT INTO abort_insert SELECT g FROM generate_series(1, 10) AS g;
SELECT count(*) AS data_files_after_commit
FROM pg_ls_dir(:'tbl_dir' || '/data', true, false);
SELECT count(*) AS rows_after_commit FROM abort_insert;

-- Rolled-back UPDATE and DELETE clean up their new data/delete files without
-- touching the committed file.
BEGIN;
UPDATE abort_insert SET id = id + 100 WHERE id <= 3;
DELETE FROM abort_insert WHERE id = 10;
SELECT count(*) AS data_files_before_mutation_abort
FROM pg_ls_dir(:'tbl_dir' || '/data', true, false);
ROLLBACK;

SELECT count(*) AS data_files_after_mutation_abort
FROM pg_ls_dir(:'tbl_dir' || '/data', true, false);
SELECT count(*) AS rows_after_mutation_abort,
       min(id) AS min_id,
       max(id) AS max_id
FROM abort_insert;

-- ============================================================================
-- Local tablespace: savepoint rollback, RELEASE promotion, and nesting.
-- ============================================================================

-- Savepoint rollback removes only the subtransaction's physical files.
CREATE TABLE savepoint_cleanup (id integer) USING iceberg;
SELECT pg_relation_filepath('savepoint_cleanup'::regclass) || '_iceberg' AS sp_dir \gset

BEGIN;
INSERT INTO savepoint_cleanup VALUES (1), (2), (3);
SELECT count(*) AS files_in_outer
FROM pg_ls_dir(:'sp_dir' || '/data', true, false);
SAVEPOINT s1;
INSERT INTO savepoint_cleanup VALUES (10), (20), (30);
SELECT count(*) AS files_in_savepoint
FROM pg_ls_dir(:'sp_dir' || '/data', true, false);
ROLLBACK TO SAVEPOINT s1;
SELECT count(*) AS files_after_sp_rollback
FROM pg_ls_dir(:'sp_dir' || '/data', true, false);
COMMIT;

SELECT count(*) AS files_after_sp_commit
FROM pg_ls_dir(:'sp_dir' || '/data', true, false);
SELECT id FROM savepoint_cleanup ORDER BY id;

-- RELEASE SAVEPOINT promotes subtransaction resources so outer ROLLBACK cleans
-- them up.
CREATE TABLE release_abort (id integer) USING iceberg;
SELECT pg_relation_filepath('release_abort'::regclass) || '_iceberg' AS ra_dir \gset

BEGIN;
SAVEPOINT s2;
INSERT INTO release_abort VALUES (100), (200);
RELEASE SAVEPOINT s2;
SELECT count(*) AS files_after_release
FROM pg_ls_dir(:'ra_dir' || '/data', true, false);
ROLLBACK;

SELECT count(*) AS files_after_release_abort
FROM pg_ls_dir(:'ra_dir' || '/data', true, false);
SELECT count(*) AS rows_after_release_abort FROM release_abort;

-- Nested savepoints remove only the innermost rolled-back level's files.
CREATE TABLE nested_sp (id integer) USING iceberg;
SELECT pg_relation_filepath('nested_sp'::regclass) || '_iceberg' AS nested_dir \gset

BEGIN;
INSERT INTO nested_sp VALUES (1);
SAVEPOINT sp_outer;
INSERT INTO nested_sp VALUES (2);
SAVEPOINT sp_inner;
INSERT INTO nested_sp VALUES (3);
SELECT count(*) AS files_before_inner_rollback
FROM pg_ls_dir(:'nested_dir' || '/data', true, false);
ROLLBACK TO SAVEPOINT sp_inner;
SELECT count(*) AS files_after_inner_rollback
FROM pg_ls_dir(:'nested_dir' || '/data', true, false);
INSERT INTO nested_sp VALUES (4);
COMMIT;

SELECT count(*) AS files_after_nested_commit
FROM pg_ls_dir(:'nested_dir' || '/data', true, false);
SELECT id FROM nested_sp ORDER BY id;

-- ============================================================================
-- Object-backed tablespace: remote ObjectFile abort and savepoint cleanup.
-- ============================================================================

\set object_tablespace regress_tx_resources
\i include/object_tablespace.sql

CREATE TABLE remote_tx (id integer)
    USING iceberg TABLESPACE :"object_tablespace";

SELECT regexp_replace(value, '^[^:]+://[^/]+/', '') || '/' AS remote_object_path
FROM lagodb.table_option_values
WHERE relid = 'remote_tx'::regclass AND name = 'location'
\gset

SELECT objects AS remote_objects_initial
FROM lagodb.observe_object_tree(
    :'object_volume_id', :'object_bucket', :'remote_object_path'
);

-- Uploaded objects are deleted on ROLLBACK TO SAVEPOINT and on outer ROLLBACK
-- after RELEASE SAVEPOINT.
BEGIN;
INSERT INTO remote_tx VALUES (1), (2);
SELECT objects AS remote_objects_in_outer
FROM lagodb.observe_object_tree(
    :'object_volume_id', :'object_bucket', :'remote_object_path'
);

SAVEPOINT rs1;
INSERT INTO remote_tx VALUES (10), (20);
SELECT objects AS remote_objects_in_savepoint
FROM lagodb.observe_object_tree(
    :'object_volume_id', :'object_bucket', :'remote_object_path'
);

ROLLBACK TO SAVEPOINT rs1;
SELECT objects AS remote_objects_after_sp_rollback
FROM lagodb.observe_object_tree(
    :'object_volume_id', :'object_bucket', :'remote_object_path'
);
SELECT id FROM remote_tx ORDER BY id;

SAVEPOINT rs2;
INSERT INTO remote_tx VALUES (30);
RELEASE SAVEPOINT rs2;
SELECT objects AS remote_objects_after_release
FROM lagodb.observe_object_tree(
    :'object_volume_id', :'object_bucket', :'remote_object_path'
);
SELECT id FROM remote_tx ORDER BY id;
ROLLBACK;

SELECT objects AS remote_objects_after_abort
FROM lagodb.observe_object_tree(
    :'object_volume_id', :'object_bucket', :'remote_object_path'
);
SELECT count(*) AS remote_rows_after_abort FROM remote_tx;

-- A committed write preserves the remote objects cleanly.
INSERT INTO remote_tx VALUES (100), (200);
SELECT objects AS remote_objects_after_commit
FROM lagodb.observe_object_tree(
    :'object_volume_id', :'object_bucket', :'remote_object_path'
);
SELECT id FROM remote_tx ORDER BY id;

-- Clean up remote objects via asynchronous DROP before removing the tablespace.
DROP TABLE remote_tx;
\setenv LAGODB_REGRESS_OBJECT_PATH :remote_object_path
\! bin/wait_for_maintenance_item 30
SELECT objects AS remote_objects_after_drop
FROM lagodb.observe_object_tree(
    :'object_volume_id', :'object_bucket', :'remote_object_path'
);

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET search_path;
DROP SCHEMA transaction_resources_test CASCADE;
DROP TABLESPACE :"object_tablespace";
\! rmdir "$LAGODB_REGRESS_TABLESPACE_PATH"
DROP EXTENSION lagodb_iceberg CASCADE;
