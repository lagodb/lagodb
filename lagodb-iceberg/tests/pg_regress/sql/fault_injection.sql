--
-- FAULT_INJECTION
--
-- Synchronous failure and cancellation paths that require PostgreSQL 17+
-- injection points and own their fixtures.
--
-- Scope vs. sibling regression suites:
--   * fault_injection.sql covers core CommittedCleanup holdoff recovery,
--     managed VACUUM failure recovery, managed object-storage socket
--     cancellation contexts, and foreign REST socket / XACT_EVENT_COMMIT
--     publication cancellation contexts.
--   * worker.sql covers asynchronous background-worker injection points.
--
-- PostgreSQL 17 introduced injection points; _1.out is the PostgreSQL 15 and
-- 16 output.
SELECT current_setting('server_version_num')::int < 170000 AS skip_test \gset
\if :skip_test
\quit
\endif

\setenv PGDATABASE :DBNAME
DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE EXTENSION injection_points;

SELECT injection_points_set_local();

--
-- CommittedCleanup InterruptHoldoffCount recovery
--

-- An ERROR caught inside CommittedCleanup::release during CommitTransaction's
-- RESOURCE_RELEASE_AFTER_LOCKS phase must restore InterruptHoldoffCount while
-- still completing the physical post-commit cleanup.
CREATE SCHEMA holdoff_recovery_test;
SET search_path = holdoff_recovery_test, public;

CREATE TABLE committed_cleanup_t (id integer) USING iceberg;
INSERT INTO committed_cleanup_t VALUES (1);
SELECT pg_relation_filepath('committed_cleanup_t'::regclass) || '_iceberg' AS retired_root
\gset

SELECT injection_points_attach('lagodb-core-committed-cleanup-after-action', 'error');
DROP TABLE committed_cleanup_t;
SELECT injection_points_detach('lagodb-core-committed-cleanup-after-action');

SELECT (pg_stat_file(:'retired_root', true)).isdir AS retired_dir_after_drop;

SET statement_timeout = '100ms';
SELECT pg_sleep(1);
RESET statement_timeout;

RESET search_path;
DROP SCHEMA holdoff_recovery_test CASCADE;

--
-- Managed VACUUM failure recovery
--

-- A failed rewrite must leave the old snapshot queryable, clean its attempt
-- artifacts, and permit a later VACUUM to succeed.
CREATE TABLE vacuum_failure_recovery_t (id integer, payload text)
USING iceberg;
INSERT INTO vacuum_failure_recovery_t VALUES (1, 'one');
INSERT INTO vacuum_failure_recovery_t VALUES (2, 'two');
INSERT INTO vacuum_failure_recovery_t VALUES (3, 'three');
INSERT INTO vacuum_failure_recovery_t VALUES (4, 'four');
INSERT INTO vacuum_failure_recovery_t VALUES (5, 'five');
INSERT INTO vacuum_failure_recovery_t VALUES (6, 'six');

SELECT pg_relation_filepath('vacuum_failure_recovery_t'::regclass) || '_iceberg' AS failure_root
\gset
SELECT count(*) AS objects_before_failure
FROM pg_ls_dir(:'failure_root', true, false)
\gset

SELECT injection_points_attach('lagodb-iceberg-vacuum-after-rewrite', 'error');
VACUUM vacuum_failure_recovery_t;
SELECT injection_points_detach('lagodb-iceberg-vacuum-after-rewrite');

SELECT * FROM vacuum_failure_recovery_t ORDER BY id;
SELECT current_data_objects AS failed_attempt_data_objects
FROM lagodb.table_maintenance_stats('vacuum_failure_recovery_t');
SELECT count(*) = :objects_before_failure::bigint
       AS failed_attempt_artifacts_cleaned
FROM pg_ls_dir(:'failure_root', true, false);

VACUUM vacuum_failure_recovery_t;
SELECT * FROM vacuum_failure_recovery_t ORDER BY id;
SELECT current_data_objects AS retry_data_objects
FROM lagodb.table_maintenance_stats('vacuum_failure_recovery_t');

DROP TABLE vacuum_failure_recovery_t;

-- Verify query cancellation during storage I/O and post-cancel recovery:
-- cleanup defers PostgreSQL ERROR until Drop finishes, while a foreground
-- response wait processes cancel immediately and poisons its connection.
\set object_tablespace regress_socket_cancel
\i include/object_tablespace.sql

CREATE TABLE storage_socket_cancel_contexts_t (id integer)
USING iceberg
TABLESPACE :"object_tablespace";
INSERT INTO storage_socket_cancel_contexts_t VALUES (1);

\! sh bin/storage_socket_cancel_contexts

SELECT count(*) AS rows_after_cancel FROM storage_socket_cancel_contexts_t;

DROP TABLE storage_socket_cancel_contexts_t;
DROP TABLESPACE :"object_tablespace";

--
-- Foreign REST socket and XACT_EVENT_COMMIT publication cancellation contexts
--

-- Foreground REST waits process pg_cancel_backend() promptly via WaitEventSet,
-- while XACT_EVENT_COMMIT publication runs under HOLD_INTERRUPTS() via poll(2)
-- on a fresh connection: SIGINT retries EINTR without aborting publication,
-- publishes the remote row, and preserves the pending cancel for the trailing
-- statement in the same message.
SELECT rest_uri AS regress_rest_uri
FROM lagodb_regress.object_storage_fixture
\gset
\setenv LAGODB_REGRESS_REST_URI :regress_rest_uri

CREATE SCHEMA iceberg_fdw_fault_injection;
SET search_path = iceberg_fdw_fault_injection, public;
SET lagodb.query_offload_mode = 'off';

CREATE SERVER rest_real
TYPE 'rest'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (uri :'regress_rest_uri');

CREATE FOREIGN TABLE real_writable (
    id integer,
    payload text
)
SERVER rest_real
OPTIONS (
    table 'fdw_schema.fault_injection_commit_t',
    create_remote_if_missing 'true'
);
DELETE FROM real_writable;

\! python3 bin/rest_socket_cancel_contexts

SELECT id, payload
FROM real_writable
WHERE id = 101;

RESET lagodb.query_offload_mode;
RESET search_path;

DROP SCHEMA iceberg_fdw_fault_injection CASCADE;
DROP SERVER rest_real CASCADE;

DROP EXTENSION lagodb_iceberg CASCADE;
DROP EXTENSION injection_points;
\! rm -rf "$LAGODB_REGRESS_TABLESPACE_PATH"/*
