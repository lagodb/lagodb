--
-- WORKER
--
-- Background worker framework lifecycle: template database exclusion from
-- coordinator scheduling, runtime CREATE/DROP EXTENSION transaction and
-- savepoint lifecycle, wake/RunAfter/injection-point crash-backoff scheduling,
-- worker deregistration transaction/savepoint lifecycle, and extension-worker
-- statement cancellation during a live storage request.
--
-- Scope vs. sibling regression suites:
--   * worker.sql covers lagodb_base worker supervision, registration/
--     deregistration transactions, backoff scheduling, and cancellation.
--   * auto_maintenance.sql covers asynchronous Iceberg table maintenance
--     driven by the iceberg_maintenance worker.
--   * object_cleanup.sql covers asynchronous remote-object DROP cleanup
--     through lagodb.maintenance_queue.
--   * fault_injection.sql covers VACUUM failure recovery and foreground
--     storage socket cancellation via injection points.
--
-- Multi-version note:
--   * PostgreSQL 17 introduced injection_points; worker_1.out covers PG 15-16.
--   * SQL owns every database assertion and fixture; bin/storage_worker_pause_guard
--     performs only SIGSTOP/SIGCONT process control.
--

\set regress_database :DBNAME
\set runtime_database lagodb_runtime_source
\set runtime_template_database lagodb_runtime_template
\set runtime_template_copy lagodb_runtime_template_copy
\set runtime_role lagodb_runtime_non_superuser
\setenv PGDATABASE :regress_database

SELECT current_setting('server_version_num')::int >= 170000 AS has_injection_points \gset

CREATE ROLE :runtime_role;
CREATE DATABASE :runtime_database;
CREATE DATABASE :runtime_template_database IS_TEMPLATE true;

--
-- Template database exclusion from coordinator scheduling
--

-- Template databases must never enter the coordinator scheduler through
-- registration, explicit wake, ALTER DATABASE SET, or deregistration.
\connect :runtime_template_database
CREATE EXTENSION lagodb_base;

CREATE TEMP VIEW template_activity AS
SELECT (SELECT count(*) FROM lagodb.process_status
        WHERE process_kind = 'coordinator' AND database_oid = db.oid) AS coordinators,
       (SELECT count(*) FROM lagodb.worker_status
        WHERE database_oid = db.oid) AS workers,
       (SELECT count(*) FROM pg_stat_activity
        WHERE datid = db.oid
          AND backend_type IN ('lagodb coordinator', 'lagodb worker')) AS backends
FROM pg_database AS db
WHERE datname = current_database();

SELECT pg_sleep(1);
SELECT * FROM template_activity;

SELECT lagodb.request_worker_wakeup('lagodb_base', 'maintenance');
SELECT pg_sleep(1);
SELECT * FROM template_activity;

ALTER DATABASE :runtime_template_database SET lagodb.customscan_mode = auto;
SELECT pg_sleep(1);
SELECT * FROM template_activity;

SELECT lagodb.deregister_worker('maintenance');
SELECT pg_sleep(1);
SELECT * FROM template_activity;

\connect :regress_database
CREATE DATABASE :runtime_template_copy
    WITH TEMPLATE :runtime_template_database IS_TEMPLATE true;
ALTER DATABASE :runtime_template_copy IS_TEMPLATE false;
DROP DATABASE :runtime_template_copy;
ALTER DATABASE :runtime_template_database IS_TEMPLATE false;
DROP DATABASE :runtime_template_database;

--
-- Runtime CREATE/DROP EXTENSION transaction and savepoint lifecycle
--

\connect :runtime_database

-- Non-superuser installation fails without leaving extension state behind.
SET ROLE lagodb_runtime_non_superuser;
CREATE EXTENSION lagodb_base;
RESET ROLE;
SELECT extname FROM pg_extension WHERE extname = 'lagodb_base';

-- Transaction rollback and savepoint rollback discard staged installation.
BEGIN;
CREATE EXTENSION lagodb_base;
ROLLBACK;
SELECT extname FROM pg_extension WHERE extname = 'lagodb_base';

BEGIN;
SAVEPOINT before_runtime;
CREATE EXTENSION lagodb_base;
ROLLBACK TO SAVEPOINT before_runtime;
COMMIT;
SELECT extname FROM pg_extension WHERE extname = 'lagodb_base';

-- RELEASE SAVEPOINT promotes installation to commit.
BEGIN;
SAVEPOINT commit_runtime;
CREATE EXTENSION lagodb_base;
RELEASE SAVEPOINT commit_runtime;
COMMIT;

-- Wait-only polling helpers live in a dedicated schema so they survive
-- \connect switches inside the injection-point crash-backoff section below.
CREATE SCHEMA worker_test;

CREATE FUNCTION worker_test.wait_for_worker(
    ext text,
    wname text,
    expected_state text,
    expected_failures integer DEFAULT 0,
    require_delay boolean DEFAULT false
) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    db_oid oid := (SELECT oid FROM pg_database WHERE datname = current_database());
    deadline timestamptz := clock_timestamp() + interval '15 seconds';
BEGIN
    LOOP
        EXIT WHEN EXISTS (
            SELECT FROM lagodb.worker_status AS s
            WHERE s.database_oid = db_oid
              AND s.extension_name = ext
              AND s.worker_name = wname
              AND s.registration_state = 'registered'
              AND s.process_state = expected_state
              AND s.failure_count = expected_failures
              AND CASE expected_state
                      WHEN 'stopped' THEN NOT s.needs_restart AND s.pid IS NULL
                      WHEN 'restarting' THEN s.needs_restart AND s.pid IS NULL
                      ELSE s.pid IS NOT NULL
                  END
              AND (NOT require_delay OR s.restart_after_ms IS NOT NULL)
        );
        IF clock_timestamp() >= deadline THEN
            RAISE EXCEPTION 'worker %.% did not reach state %',
                ext, wname, expected_state;
        END IF;
        PERFORM pg_sleep(0.05);
    END LOOP;
END;
$$;

CREATE FUNCTION worker_test.wait_for_queue_failed(target_id uuid) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    deadline timestamptz := clock_timestamp() + interval '15 seconds';
BEGIN
    LOOP
        EXIT WHEN EXISTS (
            SELECT FROM lagodb.maintenance_queue
            WHERE item_id = target_id
              AND failed
        );
        IF clock_timestamp() >= deadline THEN
            RAISE EXCEPTION 'queue item % did not reach failed state', target_id;
        END IF;
        PERFORM pg_sleep(0.05);
    END LOOP;
END;
$$;

SELECT worker_test.wait_for_worker('lagodb_base', 'maintenance', 'stopped');
SELECT extension_name, worker_name, registration_state, process_state,
       failure_count, needs_restart, pid IS NULL AS stopped
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
ORDER BY extension_name, worker_name;

-- Savepoint and transaction rollback of DROP EXTENSION restore idle worker state.
BEGIN;
SAVEPOINT before_runtime_drop;
DROP EXTENSION lagodb_base;
ROLLBACK TO SAVEPOINT before_runtime_drop;
COMMIT;
SELECT worker_test.wait_for_worker('lagodb_base', 'maintenance', 'stopped');
SELECT extension_name, worker_name, registration_state, process_state,
       failure_count, needs_restart, pid IS NULL AS stopped
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
ORDER BY extension_name, worker_name;

BEGIN;
DROP EXTENSION lagodb_base;
ROLLBACK;
SELECT worker_test.wait_for_worker('lagodb_base', 'maintenance', 'stopped');
SELECT extension_name, worker_name, registration_state, process_state,
       failure_count, needs_restart, pid IS NULL AS stopped
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
ORDER BY extension_name, worker_name;

-- Dependent extension blocks plain DROP EXTENSION lagodb_base.
CREATE EXTENSION lagodb_iceberg;
DROP EXTENSION lagodb_base;
SELECT extname FROM pg_extension
WHERE extname IN ('lagodb_base', 'lagodb_iceberg')
ORDER BY extname;

-- Rolling back DROP EXTENSION lagodb_base CASCADE restores SQL state and both workers.
INSERT INTO lagodb.maintenance_queue (
    item_id, operation, volume_id, object_namespace, object_path, producer,
    attempt_count, not_before, failed, created_at
) VALUES (
    '00000000-0000-0000-0000-000000000001', 1, 1, 'test', 'test',
    'worker-lifecycle-test', 0, clock_timestamp(), true, clock_timestamp()
);

BEGIN;
DROP EXTENSION lagodb_base CASCADE;
SELECT extname FROM pg_extension
WHERE extname IN ('lagodb_base', 'lagodb_iceberg');
SELECT to_regclass('lagodb.maintenance_queue') AS queue_during_drop;
ROLLBACK;

SELECT worker_test.wait_for_worker('lagodb_base', 'maintenance', 'stopped');
SELECT worker_test.wait_for_worker('lagodb_iceberg', 'iceberg_maintenance', 'stopped');
SELECT extension_name, worker_name, registration_state, process_state,
       failure_count, needs_restart, pid IS NULL AS stopped
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
ORDER BY extension_name, worker_name;
SELECT extname FROM pg_extension
WHERE extname IN ('lagodb_base', 'lagodb_iceberg')
ORDER BY extname;
SELECT item_id, failed FROM lagodb.maintenance_queue
WHERE item_id = '00000000-0000-0000-0000-000000000001';

-- Non-superuser deregistration is rejected by PostgreSQL function privileges.
SET ROLE lagodb_runtime_non_superuser;
SELECT lagodb.deregister_worker('maintenance');
RESET ROLE;

--
-- Wake, RunAfter, crash-backoff scheduling, and runtime teardown
--

-- A future maintenance item publishes a delayed restart schedule.
INSERT INTO lagodb.maintenance_queue (
    item_id, operation, volume_id, object_namespace, object_path, producer,
    attempt_count, not_before, failed, created_at
) VALUES (
    '00000000-0000-0000-0000-000000000002', 1, 1, 'test', 'future',
    'runtime-lifecycle-test', 0, clock_timestamp() + interval '1 hour', false,
    clock_timestamp()
);
SELECT lagodb.request_worker_wakeup('lagodb_base', 'maintenance');
SELECT worker_test.wait_for_worker('lagodb_base', 'maintenance', 'restarting', 0, true);
SELECT extension_name, worker_name, registration_state, process_state,
       failure_count, needs_restart,
       restart_after_ms IS NOT NULL AS has_restart_delay,
       pid IS NULL AS stopped
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND extension_name = 'lagodb_base'
  AND worker_name = 'maintenance';

-- A non-superuser wakeup advances a ready queue item ahead of the future schedule.
INSERT INTO lagodb.maintenance_queue (
    item_id, operation, volume_id, object_namespace, object_path, producer,
    attempt_count, not_before, failed, created_at
) VALUES (
    '00000000-0000-0000-0000-000000000003', 999, 1, 'test', 'ready',
    'runtime-lifecycle-test', 0, clock_timestamp(), false, clock_timestamp()
);
SET ROLE lagodb_runtime_non_superuser;
SELECT lagodb.request_worker_wakeup('lagodb_base', 'maintenance');
RESET ROLE;
SELECT worker_test.wait_for_queue_failed('00000000-0000-0000-0000-000000000003');
SELECT item_id, failed FROM lagodb.maintenance_queue
WHERE item_id = '00000000-0000-0000-0000-000000000003';

DELETE FROM lagodb.maintenance_queue
WHERE item_id IN (
    '00000000-0000-0000-0000-000000000002',
    '00000000-0000-0000-0000-000000000003'
);

-- PostgreSQL 17 introduced injection points; worker_1.out is the PG 15-16 output.
\if :has_injection_points
\connect :regress_database
CREATE EXTENSION IF NOT EXISTS injection_points;
SELECT injection_points_attach(
    'lagodb-worker-after-database-connection',
    'error'
);
\connect :runtime_database
SELECT lagodb.request_worker_wakeup('lagodb_base', 'maintenance');
SELECT worker_test.wait_for_worker('lagodb_base', 'maintenance', 'restarting', 1, true);
SELECT extension_name, worker_name, registration_state, process_state,
       failure_count, needs_restart,
       restart_after_ms IS NOT NULL AS has_restart_delay,
       pid IS NULL AS stopped
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND extension_name = 'lagodb_base'
  AND worker_name = 'maintenance';
\connect :regress_database
SELECT injection_points_detach(
    'lagodb-worker-after-database-connection'
);
\connect :runtime_database
SELECT lagodb.request_worker_wakeup('lagodb_base', 'maintenance');
SELECT worker_test.wait_for_worker('lagodb_base', 'maintenance', 'stopped');
SELECT extension_name, worker_name, registration_state, process_state,
       failure_count, needs_restart, pid IS NULL AS stopped
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND extension_name = 'lagodb_base'
  AND worker_name = 'maintenance';
\endif

-- Committed DROP EXTENSION lagodb_base CASCADE removes SQL and shared worker state.
SELECT oid::text AS runtime_database_oid
FROM pg_database
WHERE datname = current_database()
\gset
DROP SCHEMA worker_test CASCADE;
DROP EXTENSION lagodb_base CASCADE;
SELECT extname FROM pg_extension
WHERE extname IN ('lagodb_base', 'lagodb_iceberg');
SELECT to_regclass('lagodb.maintenance_queue') AS queue_after_drop;

\connect :regress_database

-- Wait-only polling helpers for the remaining regression-database sections.
CREATE FUNCTION pg_temp.wait_for_worker(
    ext text,
    wname text,
    expected_state text,
    expected_failures integer DEFAULT 0,
    require_delay boolean DEFAULT false,
    target_db oid DEFAULT NULL
) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    db_oid oid := coalesce(
        target_db,
        (SELECT oid FROM pg_database WHERE datname = current_database())
    );
    deadline timestamptz := clock_timestamp() + interval '20 seconds';
BEGIN
    LOOP
        IF expected_state = 'absent' THEN
            EXIT WHEN NOT EXISTS (
                SELECT FROM lagodb.worker_status AS s
                WHERE s.database_oid = db_oid
                  AND (ext IS NULL OR s.extension_name = ext)
                  AND (wname IS NULL OR s.worker_name = wname)
            );
        ELSIF expected_state = 'storage_wait' THEN
            EXIT WHEN EXISTS (
                SELECT FROM lagodb.worker_status AS s
                JOIN pg_stat_activity AS a ON a.pid = s.pid
                WHERE s.database_oid = db_oid
                  AND s.extension_name = ext
                  AND s.worker_name = wname
                  AND s.process_state = 'running'
                  AND a.wait_event_type = 'Extension'
            );
        ELSE
            EXIT WHEN EXISTS (
                SELECT FROM lagodb.worker_status AS s
                WHERE s.database_oid = db_oid
                  AND s.extension_name = ext
                  AND s.worker_name = wname
                  AND s.registration_state = 'registered'
                  AND s.process_state = expected_state
                  AND s.failure_count = expected_failures
                  AND CASE expected_state
                          WHEN 'stopped' THEN NOT s.needs_restart AND s.pid IS NULL
                          WHEN 'restarting' THEN s.needs_restart AND s.pid IS NULL
                          ELSE s.pid IS NOT NULL
                      END
                  AND (NOT require_delay OR s.restart_after_ms IS NOT NULL)
            );
        END IF;
        IF clock_timestamp() >= deadline THEN
            RAISE EXCEPTION 'worker %.% did not reach state %',
                coalesce(ext, '*'), coalesce(wname, '*'), expected_state;
        END IF;
        PERFORM pg_sleep(0.05);
    END LOOP;
END;
$$;

CREATE FUNCTION pg_temp.wait_for_queue_drained(target_id uuid) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    deadline timestamptz := clock_timestamp() + interval '20 seconds';
BEGIN
    LOOP
        EXIT WHEN NOT EXISTS (
            SELECT FROM lagodb.maintenance_queue
            WHERE item_id = target_id
        );
        IF clock_timestamp() >= deadline THEN
            RAISE EXCEPTION 'queue item % was not drained', target_id;
        END IF;
        PERFORM pg_sleep(0.05);
    END LOOP;
END;
$$;

SELECT pg_temp.wait_for_worker(NULL, NULL, 'absent', target_db => :'runtime_database_oid'::oid);
SELECT count(*) AS remaining_runtime_workers
FROM lagodb.worker_status
WHERE database_oid = :'runtime_database_oid'::oid;
DROP DATABASE :runtime_database;
DROP ROLE :runtime_role;
\if :has_injection_points
DROP EXTENSION injection_points;
\endif

--
-- Worker deregistration transaction and savepoint lifecycle
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
SELECT pg_temp.wait_for_worker('lagodb_iceberg', 'iceberg_maintenance', 'stopped');
SELECT extension_name, worker_name, registration_state, process_state,
       failure_count, needs_restart, pid IS NULL AS stopped
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND extension_name = 'lagodb_iceberg';

-- missing_ok = true accepts absent names and IDs.
SELECT lagodb.deregister_worker('lagodb-worker-does-not-exist', true);
SELECT lagodb.deregister_worker(-2147483648, true);

-- Deregister by name: transaction abort, savepoint rollback, and commit.
BEGIN;
SELECT lagodb.deregister_worker('iceberg_maintenance');
ROLLBACK;
SELECT pg_temp.wait_for_worker('lagodb_iceberg', 'iceberg_maintenance', 'stopped');
SELECT extension_name, worker_name, registration_state, process_state,
       failure_count, needs_restart, pid IS NULL AS stopped
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND extension_name = 'lagodb_iceberg';

BEGIN;
SAVEPOINT before_name_deregister;
SELECT lagodb.deregister_worker('iceberg_maintenance');
ROLLBACK TO SAVEPOINT before_name_deregister;
COMMIT;
SELECT pg_temp.wait_for_worker('lagodb_iceberg', 'iceberg_maintenance', 'stopped');
SELECT extension_name, worker_name, registration_state, process_state,
       failure_count, needs_restart, pid IS NULL AS stopped
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND extension_name = 'lagodb_iceberg';

SELECT lagodb.deregister_worker('iceberg_maintenance');
SELECT pg_temp.wait_for_worker('lagodb_iceberg', 'iceberg_maintenance', 'absent');
SELECT worker_name FROM lagodb.workers WHERE worker_name = 'iceberg_maintenance';
SELECT count(*) AS remaining_after_name_commit
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND extension_name = 'lagodb_iceberg';

-- Deregister by worker_id: transaction abort, savepoint rollback, and commit.
DROP EXTENSION lagodb_iceberg;
CREATE EXTENSION lagodb_iceberg;
SELECT pg_temp.wait_for_worker('lagodb_iceberg', 'iceberg_maintenance', 'stopped');

BEGIN;
SELECT lagodb.deregister_worker((
    SELECT worker_id FROM lagodb.workers
    WHERE worker_name = 'iceberg_maintenance'
));
ROLLBACK;
SELECT pg_temp.wait_for_worker('lagodb_iceberg', 'iceberg_maintenance', 'stopped');
SELECT extension_name, worker_name, registration_state, process_state,
       failure_count, needs_restart, pid IS NULL AS stopped
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND extension_name = 'lagodb_iceberg';

BEGIN;
SAVEPOINT before_id_deregister;
SELECT lagodb.deregister_worker((
    SELECT worker_id FROM lagodb.workers
    WHERE worker_name = 'iceberg_maintenance'
));
ROLLBACK TO SAVEPOINT before_id_deregister;
COMMIT;
SELECT pg_temp.wait_for_worker('lagodb_iceberg', 'iceberg_maintenance', 'stopped');
SELECT extension_name, worker_name, registration_state, process_state,
       failure_count, needs_restart, pid IS NULL AS stopped
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND extension_name = 'lagodb_iceberg';

SELECT lagodb.deregister_worker((
    SELECT worker_id FROM lagodb.workers
    WHERE worker_name = 'iceberg_maintenance'
));
SELECT pg_temp.wait_for_worker('lagodb_iceberg', 'iceberg_maintenance', 'absent');
SELECT worker_name FROM lagodb.workers WHERE worker_name = 'iceberg_maintenance';
SELECT count(*) AS remaining_after_id_commit
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND extension_name = 'lagodb_iceberg';

-- Reinstall so iceberg_maintenance registration survives the cancellation test.
DROP EXTENSION lagodb_iceberg;
CREATE EXTENSION lagodb_iceberg;
SELECT pg_temp.wait_for_worker('lagodb_iceberg', 'iceberg_maintenance', 'stopped');

--
-- Extension-worker statement cancellation on a real storage request
--

\set object_tablespace iceberg_worker_cancel
\i include/object_tablespace.sql

SELECT pg_temp.wait_for_worker('lagodb_base', 'maintenance', 'stopped');

INSERT INTO lagodb.maintenance_queue (
    item_id, operation, volume_id, object_namespace, object_path, producer,
    attempt_count, not_before, failed, created_at
) VALUES (
    '00000000-0000-0000-0000-000000000004', 1, :'object_volume_id',
    :'object_bucket', 'worker-cancel-test/blocked-object',
    'worker-cancel-test', 0, clock_timestamp(), false, clock_timestamp()
);

SELECT pid::text AS lagodb_regress_storage_pid
FROM pg_stat_activity
WHERE backend_type = 'lagodb-storage'
\gset
SELECT pg_backend_pid()::text AS lagodb_regress_backend_pid,
       current_setting('port') || '-' || current_database()
           AS lagodb_regress_slot
\gset
\setenv LAGODB_REGRESS_STORAGE_PID :lagodb_regress_storage_pid
\setenv LAGODB_REGRESS_BACKEND_PID :lagodb_regress_backend_pid
\setenv LAGODB_REGRESS_SLOT :lagodb_regress_slot
\set fixture_command 'bin/storage_worker_pause_guard start'
\i ../../../scripts/pg_regress/fixture_command.sql

SELECT lagodb.request_worker_wakeup('lagodb_base', 'maintenance');
SELECT pg_temp.wait_for_worker('lagodb_base', 'maintenance', 'storage_wait');
SELECT w.pid AS cancel_worker_pid
FROM lagodb.worker_status AS w
JOIN pg_stat_activity AS a ON a.pid = w.pid
WHERE w.database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND w.extension_name = 'lagodb_base'
  AND w.worker_name = 'maintenance'
  AND w.process_state = 'running'
  AND a.wait_event_type = 'Extension'
\gset
SELECT pg_cancel_backend(:cancel_worker_pid) AS cancel_sent;

SELECT pg_temp.wait_for_worker('lagodb_base', 'maintenance', 'restarting', 1, true);
SELECT extension_name, worker_name, registration_state, process_state,
       failure_count, needs_restart,
       restart_after_ms IS NOT NULL AS has_restart_delay,
       pid IS NULL AS stopped
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND extension_name = 'lagodb_base'
  AND worker_name = 'maintenance';

\set fixture_command 'bin/storage_worker_pause_guard release'
\i ../../../scripts/pg_regress/fixture_command.sql

SELECT pg_temp.wait_for_queue_drained('00000000-0000-0000-0000-000000000004');
SELECT item_id FROM lagodb.maintenance_queue
WHERE item_id = '00000000-0000-0000-0000-000000000004';
SELECT pg_temp.wait_for_worker('lagodb_base', 'maintenance', 'stopped');

-- Confirm both base and extension workers remain healthy in the regression DB.
SELECT extension_name, worker_name, registration_state, process_state,
       failure_count, needs_restart, pid IS NULL AS stopped
FROM lagodb.worker_status
WHERE database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())
ORDER BY extension_name, worker_name;

--
-- Cleanup
--

DROP TABLESPACE :"object_tablespace";
\! rm -rf "$LAGODB_REGRESS_TABLESPACE_PATH"
DROP EXTENSION lagodb_iceberg CASCADE;
