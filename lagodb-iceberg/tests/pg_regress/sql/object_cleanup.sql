--
-- OBJECT CLEANUP
--
-- Synchronous local DROP vs. asynchronous remote-object DROP through
-- lagodb.maintenance_queue, object-backed table location layout, remote
-- TRUNCATE/CREATE/DROP main-fork lifecycle and rollback semantics, and
-- maintenance_queue transactional catalog / retry semantics.
--
-- Scope vs. sibling regression suites:
--   * object_cleanup.sql tests remote DROP cleanup, object-backed main-fork
--     and TRUNCATE/DROP rollback lifecycle, and maintenance_queue semantics.
--   * table_ddl.sql and truncate.sql test local managed-table DDL, storage
--     subtransactions, and local TRUNCATE lifecycle.
--   * storage_volume.sql tests storage-volume registry reload, probing,
--     tablespace binding guards, and retirement lifecycle.
--   * vacuum.sql tests foreground VACUUM / VACUUM (FULL) object reclamation.
--   * worker.sql tests lagodb_base worker supervision and cancellation.
--   * database_storage_policy.sql tests CREATE/ALTER DATABASE storage policies.
--

-- Export PGDATABASE for \! wait scripts (pg_regress passes the DB via psql -d).
\setenv PGDATABASE :DBNAME

SELECT endpoint AS lagodb_regress_endpoint,
       bucket AS lagodb_regress_bucket,
       region AS lagodb_regress_region,
       access_key_id AS lagodb_regress_access_key_id,
       secret_access_key AS lagodb_regress_secret_access_key
FROM lagodb_regress.object_storage_fixture
\gset

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;

CREATE SCHEMA object_cleanup_test;
SET search_path = object_cleanup_test, public;

--
-- Local DROP synchronous cleanup baseline
--

-- Dropping a local managed table removes its _iceberg directory synchronously
-- and enqueues zero remote maintenance items.
CREATE TABLE test_lifecycle (id integer) USING iceberg;
INSERT INTO test_lifecycle VALUES (1), (2), (3);

SELECT pg_relation_filepath('test_lifecycle'::regclass) || '_iceberg' AS local_root \gset
SELECT (pg_stat_file(:'local_root')).isdir AS directory_found;
SELECT pg_ls_dir AS artifact_dir
FROM pg_ls_dir(:'local_root', true, false)
ORDER BY 1;

DROP TABLE test_lifecycle;
SELECT (pg_stat_file(:'local_root', true)).isdir AS directory_after_drop;
SELECT count(*) AS local_drop_remote_items
FROM lagodb.maintenance_queue
WHERE producer = 'iceberg-drop';

--
-- Object-backed table location, TRUNCATE, and asynchronous remote DROP
--

DROP TABLESPACE IF EXISTS regress_object;
SELECT '/tmp/iceberg_regress_object_' || gen_random_uuid()
       AS regress_object_dir
\gset
\setenv LAGODB_REGRESS_OBJECT_DIR :regress_object_dir
\! mkdir -p "$LAGODB_REGRESS_OBJECT_DIR"

CREATE TABLESPACE regress_object
LOCATION :'regress_object_dir';

-- Populate this backend's negative (local) tablespace-route cache before
-- publishing the first storage-volume binding, verifying cache invalidation.
CREATE TABLE binding_local_route (id integer)
    USING iceberg TABLESPACE regress_object;
DROP TABLE binding_local_route;

SELECT 'regress-object-' || gen_random_uuid() AS volume_name \gset
SELECT lagodb.create_storage_volume(
    :'volume_name',
    'regress_object',
    format('s3://%s', :'lagodb_regress_bucket'),
    jsonb_build_object(
        'type', 's3_access_key',
        'access_key_id', :'lagodb_regress_access_key_id',
        'secret_access_key', :'lagodb_regress_secret_access_key'
    ),
    jsonb_build_object(
        'region', :'lagodb_regress_region',
        'endpoint', :'lagodb_regress_endpoint',
        'allow_http', true
    )
) AS created_volume \gset

SELECT internal_volume_id AS volume_id,
       regexp_replace(effective_location, '^[^:]+://[^/]+/', '') AS effective_root
FROM lagodb.storage_volumes
WHERE storage_volume_name = :'volume_name'
\gset

\setenv LAGODB_REGRESS_VOLUME_ID :volume_id
\setenv LAGODB_REGRESS_OBJECT_NAMESPACE :lagodb_regress_bucket
\! bin/wait_for_object_store 30

CREATE TABLE remote_cleanup_drop (id integer)
    USING iceberg TABLESPACE regress_object;
INSERT INTO remote_cleanup_drop
SELECT generate_series(1, 1000);

-- A remote table keeps a relfilenode, so it needs no tablespace shared dependency.
SELECT count(*) AS object_tablespace_dependencies
FROM pg_shdepend
WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND classid = 'pg_class'::regclass
  AND objid = 'remote_cleanup_drop'::regclass
  AND refclassid = 'pg_tablespace'::regclass;

SELECT value AS remote_location,
       regexp_replace(value, '^[^:]+://[^/]+/', '') || '/' AS object_path
FROM lagodb.table_option_values
WHERE relid = 'remote_cleanup_drop'::regclass AND name = 'location'
\gset

SELECT :'object_path' = :'effective_root' || '/' || current_database()
           || '/object_cleanup_test/remote_cleanup_drop/'
           || 'remote_cleanup_drop'::regclass::oid || '/'
           AS readable_oid_remote_location;

-- Remote TRUNCATE rotates the relfilenode/main fork while keeping the table's
-- object-store location stable.
SELECT relfilenode::text AS remote_old_relfilenode
FROM pg_class WHERE oid = 'remote_cleanup_drop'::regclass \gset
SELECT pg_relation_filepath('remote_cleanup_drop'::regclass) AS remote_old_main_fork \gset

TRUNCATE remote_cleanup_drop;
SELECT count(*) AS rows_after_truncate,
       (SELECT value
        FROM lagodb.table_option_values
        WHERE relid = 'remote_cleanup_drop'::regclass
          AND name = 'location') = :'remote_location'
           AS remote_location_unchanged,
       (SELECT relfilenode FROM pg_class
        WHERE oid = 'remote_cleanup_drop'::regclass)
           <> :'remote_old_relfilenode'::oid AS remote_relfilenode_changed
FROM remote_cleanup_drop;

SELECT pg_relation_filepath('remote_cleanup_drop'::regclass) AS remote_main_fork \gset
CHECKPOINT;
SELECT (pg_stat_file(:'remote_old_main_fork', true)).size AS old_fork_size,
       (pg_stat_file(:'remote_main_fork', true)).size AS new_fork_size;

SELECT objects AS objects_before_drop
FROM lagodb.observe_object_tree(
    :'volume_id', :'lagodb_regress_bucket', :'object_path'
);

-- Committed DROP removes the main fork on checkpoint and enqueues async S3 cleanup.
DROP TABLE remote_cleanup_drop;
CHECKPOINT;
SELECT (pg_stat_file(:'remote_main_fork', true)).size AS fork_size_after_drop;

\setenv LAGODB_REGRESS_OBJECT_PATH :object_path
\! bin/wait_for_maintenance_item 30

SELECT objects AS objects_after_drop
FROM lagodb.observe_object_tree(
    :'volume_id', :'lagodb_regress_bucket', :'object_path'
);
SELECT to_regclass('remote_cleanup_drop') AS relation_after_drop;

--
-- Transactional rollback of remote TRUNCATE, DROP, and CREATE
--

CREATE TABLE remote_cleanup_rollback (id integer)
    USING iceberg TABLESPACE regress_object;
INSERT INTO remote_cleanup_rollback VALUES (1), (2);
SELECT pg_relation_filepath('remote_cleanup_rollback'::regclass) AS rollback_main_fork \gset

BEGIN;
TRUNCATE remote_cleanup_rollback;
SELECT pg_relation_filepath('remote_cleanup_rollback'::regclass) AS aborted_main_fork \gset
ROLLBACK;
CHECKPOINT;
SELECT pg_relation_filepath('remote_cleanup_rollback'::regclass) = :'rollback_main_fork'
           AS fork_path_preserved,
       (pg_stat_file(:'rollback_main_fork', true)).size AS kept_fork_size,
       (pg_stat_file(:'aborted_main_fork', true)).size AS aborted_fork_size;

BEGIN;
DROP TABLE remote_cleanup_rollback;
ROLLBACK;
CHECKPOINT;
SELECT (pg_stat_file(:'rollback_main_fork', true)).size AS fork_size_after_drop_rollback;
SELECT array_agg(id ORDER BY id) AS rows_after_drop_rollback
FROM remote_cleanup_rollback;

SELECT regexp_replace(value, '^[^:]+://[^/]+/', '') || '/' AS object_path
FROM lagodb.table_option_values
WHERE relid = 'remote_cleanup_rollback'::regclass AND name = 'location'
\gset
DROP TABLE remote_cleanup_rollback;
\setenv LAGODB_REGRESS_OBJECT_PATH :object_path
\! bin/wait_for_maintenance_item 30

SELECT objects AS objects_after_rollback_drop
FROM lagodb.observe_object_tree(
    :'volume_id', :'lagodb_regress_bucket', :'object_path'
);

-- Native main-fork creation is visible before commit, kept across in-place
-- TRUNCATE in the creating transaction, and removed on abort.
BEGIN;
CREATE TABLE remote_create_abort (id integer)
    USING iceberg TABLESPACE regress_object;
SELECT pg_relation_filepath('remote_create_abort'::regclass) AS created_main_fork \gset
SELECT (pg_stat_file(:'created_main_fork', true)).size AS created_fork_size;
TRUNCATE remote_create_abort;
SELECT pg_relation_filepath('remote_create_abort'::regclass) = :'created_main_fork'
           AS in_place_truncate_keeps_fork,
       (pg_stat_file(:'created_main_fork', true)).size AS fork_size_after_in_place_truncate;
ROLLBACK;
CHECKPOINT;
SELECT (pg_stat_file(:'created_main_fork', true)).size AS fork_size_after_create_abort;

--
-- Maintenance queue catalog transactions and retry_maintenance_item
--

-- All synthetic rows remain uncommitted so the background worker never sees them.
SELECT operation, state, attempt_count
FROM lagodb.maintenance_status
ORDER BY item_id;

BEGIN;
INSERT INTO lagodb.maintenance_queue
    (item_id, operation, volume_id, object_namespace, object_path, producer,
     attempt_count, not_before, failed, created_at)
VALUES
    (gen_random_uuid(), 1, 1, 'bucket', 'data/a.parquet',
     'synthetic-iceberg', 0, clock_timestamp(), false, clock_timestamp()),
    (gen_random_uuid(), 1, 1, 'bucket', 'data/a.parquet',
     'synthetic-delta', 0, clock_timestamp(), false, clock_timestamp());
SELECT operation, producer, object_path
FROM lagodb.maintenance_queue
ORDER BY producer;
ROLLBACK;

SELECT count(*) AS queue_rows_after_abort
FROM lagodb.maintenance_queue;

BEGIN;
SAVEPOINT maintenance_sp;
INSERT INTO lagodb.maintenance_queue
    (item_id, operation, volume_id, object_namespace, object_path, producer,
     attempt_count, not_before, failed, created_at)
VALUES
    (gen_random_uuid(), 2, 1, 'bucket', 'table-root/',
     'synthetic-drop', 0, clock_timestamp(), false, clock_timestamp()),
    (gen_random_uuid(), 2, 1, 'bucket', 'table-root/',
     'synthetic-drop', 0, clock_timestamp(), false, clock_timestamp());
SELECT operation, producer, object_path
FROM lagodb.maintenance_queue
ORDER BY item_id;
ROLLBACK TO SAVEPOINT maintenance_sp;
SELECT count(*) AS queue_rows_after_savepoint
FROM lagodb.maintenance_queue;
COMMIT;

SELECT count(*) AS queue_empty_at_end
FROM lagodb.maintenance_queue;

-- The operator retry path resets failed items through the Rust catalog API
-- and ignores already-ready items.
SELECT gen_random_uuid() AS retry_id \gset
BEGIN;
INSERT INTO lagodb.maintenance_queue
    (item_id, operation, volume_id, object_namespace, object_path, producer,
     attempt_count, not_before, failed, last_error, created_at)
VALUES (:'retry_id', 1, 1, 'bucket', 'retry/object',
        'synthetic-retry', 7, clock_timestamp(), true, 'forced failure',
        clock_timestamp());
SELECT lagodb.retry_maintenance_item(:'retry_id') AS failed_item_retried;
SELECT state, attempt_count, last_error
FROM lagodb.maintenance_status
WHERE item_id = :'retry_id';
SELECT lagodb.retry_maintenance_item(:'retry_id') AS ready_item_not_retried;
ROLLBACK;

--
-- Cleanup
--

RESET search_path;
DROP SCHEMA object_cleanup_test CASCADE;
DROP TABLESPACE regress_object;
\! rmdir "$LAGODB_REGRESS_OBJECT_DIR"
DROP EXTENSION lagodb_iceberg CASCADE;
