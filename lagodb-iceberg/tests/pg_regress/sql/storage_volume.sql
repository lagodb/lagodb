--
-- STORAGE_VOLUME
--
-- lagodb_base storage-volume administration, background-worker registry reload
-- and credential replacement, real object-store I/O probing, immutable
-- tablespace binding and DDL placement rules (relations and PostgreSQL
-- database directories), and tablespace-drop retirement lifecycle.
--
-- Scope vs. sibling regression suites:
--   * storage_volume.sql covers the lagodb-storage singleton worker, volume
--     registry reloads, credential replacement, probe_storage_volume I/O,
--     tablespace binding/DDL/database-directory guards, and retirement state.
--   * database_storage_policy.sql covers managed Iceberg CREATE DATABASE ...
--     TEMPLATE and ALTER DATABASE ... SET TABLESPACE storage-ownership guards.
--   * object_cleanup.sql covers managed Iceberg remote DROP/TRUNCATE cleanup
--     and lagodb.maintenance_queue semantics.
--   * worker.sql covers lagodb_base database-local worker supervision and
--     cancellation.
--
-- Managed vs. foreign tables:
--   Storage volumes back tablespaces for managed Iceberg tables; plain heap
--   tables cannot enter volume-backed tablespaces. Foreign Iceberg tables use
--   FDW server/user-mapping options and are covered in iceberg_fdw_*.sql.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA storage_volume_test;
SET search_path = storage_volume_test, public;

-- ============================================================================
-- Storage service worker, IPC socket, and default GUC.
-- ============================================================================

-- The storage process starts before database-local extension workers and loads
-- its desired registry exclusively from the machine-managed volume snapshot.
SELECT backend_type, count(*) AS workers
FROM pg_stat_activity
WHERE backend_type = 'lagodb-storage'
GROUP BY backend_type;

SELECT current_setting('data_directory') || '/lagodb/storage.sock'
       AS lagodb_regress_storage_socket
\gset
\setenv LAGODB_REGRESS_STORAGE_SOCKET :lagodb_regress_storage_socket
\! test -S "$LAGODB_REGRESS_STORAGE_SOCKET" && echo "socket_exists: true" || echo "socket_exists: false"
\setenv LAGODB_REGRESS_STORAGE_SOCKET

SHOW lagodb.storage_volume_retirement_grace_period_seconds;

-- ============================================================================
-- Registry reload, rename, credential replacement, and object I/O probe.
-- ============================================================================

CREATE FUNCTION pg_temp.wait_for_storage_reload(
    min_generation bigint,
    min_loaded bigint DEFAULT 0,
    require_replacement boolean DEFAULT false
) RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
    deadline timestamptz := clock_timestamp() + interval '30 seconds';
    current_status record;
BEGIN
    LOOP
        SELECT *
        INTO current_status
        FROM lagodb.storage_service_status;

        EXIT WHEN current_status.reload_generation > min_generation
                  AND current_status.loaded_volume_count >= min_loaded
                  AND (
                      NOT require_replacement
                      OR current_status.last_reload_replaced >= 1
                  )
                  AND current_status.last_error IS NULL;

        IF clock_timestamp() >= deadline THEN
            RAISE EXCEPTION 'storage volume registry reload timed out'
                USING DETAIL = format(
                    'storage_service_status=%s',
                    row_to_json(current_status)
                );
        END IF;

        PERFORM pg_sleep(0.1);
    END LOOP;
END
$$;

SELECT reload_generation AS gen_before,
       loaded_volume_count AS loaded_before
FROM lagodb.storage_service_status
\gset

DROP TABLESPACE IF EXISTS iceberg_volume_reload;
SELECT '/tmp/lagodb_iceberg_regress_reload_' || gen_random_uuid()
       AS reload_tablespace_dir
\gset
\setenv LAGODB_REGRESS_RELOAD_DIR :reload_tablespace_dir
\! mkdir -p "$LAGODB_REGRESS_RELOAD_DIR"
CREATE TABLESPACE iceberg_volume_reload
    LOCATION :'reload_tablespace_dir';

SELECT format('s3://%s/storage-volume-credentials/', bucket) AS credential_location,
       jsonb_build_object(
           'endpoint', endpoint, 'region', region, 'allow_http', true,
           'virtual_hosted_style_request', false
       ) AS credential_options,
       jsonb_build_object(
           'type', 'aws', 'source', jsonb_build_object(
               'type', 'access_key', 'access_key_id', access_key_id,
               'secret_access_key', secret_access_key
           )
       ) AS volume_credentials
FROM lagodb_regress.object_storage_fixture
\gset

SELECT 'regress-bgw-' || gen_random_uuid() AS volume_name
\gset
SELECT lagodb.create_storage_volume(
    :'volume_name',
    'iceberg_volume_reload',
    :'credential_location',
    '{"type":"anonymous"}'::jsonb,
    :'credential_options'::jsonb
) AS created_name
\gset

SELECT provider, credential_type, lifecycle, bound_tablespace_name, binding_present
FROM lagodb.storage_volumes
WHERE storage_volume_name = :'volume_name';

SELECT internal_volume_id AS volume_id
FROM lagodb.storage_volumes
WHERE storage_volume_name = :'volume_name'
\gset

SELECT pg_temp.wait_for_storage_reload(:gen_before, :loaded_before + 1, false);

SELECT loaded_volume_count >= :loaded_before + 1 AS loaded_increased,
       last_error
FROM lagodb.storage_service_status;

-- Renaming a storage volume updates its external name while preserving its
-- internal identity.
SELECT :'volume_name' || '-renamed' AS renamed_volume
\gset
SELECT lagodb.rename_storage_volume(:'volume_name', :'renamed_volume');
SELECT provider, credential_type, lifecycle, bound_tablespace_name,
       internal_volume_id = :'volume_id' AS id_preserved
FROM lagodb.storage_volumes
WHERE storage_volume_name = :'renamed_volume';

-- Volume mutations are nontransactional and cannot run in a transaction block.
BEGIN;
SELECT lagodb.rename_storage_volume(:'renamed_volume', :'volume_name');
ROLLBACK;

-- Replacing credentials publishes a new backend entry for the same volume.
SELECT reload_generation AS gen_before
FROM lagodb.storage_service_status
\gset

SELECT lagodb.update_storage_volume_credentials(
    :'renamed_volume',
    :'volume_credentials'::jsonb
);
SELECT provider, credential_type, lifecycle, binding_present
FROM lagodb.storage_volumes
WHERE storage_volume_name = :'renamed_volume';

SELECT pg_temp.wait_for_storage_reload(:gen_before, :loaded_before + 1, true);

SELECT loaded_volume_count >= :loaded_before + 1 AS loaded_increased,
       last_reload_replaced >= 1 AS replaced,
       last_error
FROM lagodb.storage_service_status;

-- Explicit reload advances the generation without error.
SELECT reload_generation AS gen_before
FROM lagodb.storage_service_status
\gset

SELECT lagodb.reload_storage_volumes();
SELECT pg_temp.wait_for_storage_reload(:gen_before, 0, false);

SELECT reload_generation > :gen_before AS generation_advanced,
       last_error
FROM lagodb.storage_service_status;

-- The AWS access-key configuration must perform actual object I/O.
SELECT list_succeeded, write_succeeded, read_succeeded, delete_succeeded,
       succeeded, error
FROM lagodb.probe_storage_volume(:'renamed_volume');

SELECT backend_type, count(*) AS workers
FROM pg_stat_activity
WHERE backend_type = 'lagodb-storage'
GROUP BY backend_type;

DROP FUNCTION pg_temp.wait_for_storage_reload(bigint, bigint, boolean);
DROP TABLESPACE iceberg_volume_reload;
\! rmdir "$LAGODB_REGRESS_RELOAD_DIR"

-- ============================================================================
-- Tablespace binding, database directory placement, and DDL rules.
-- ============================================================================

DROP TABLESPACE IF EXISTS iceberg_guard_dist;
DROP TABLESPACE IF EXISTS iceberg_guard_dist_renamed;
DROP TABLESPACE IF EXISTS iceberg_guard_native;
SELECT '/tmp/lagodb_iceberg_regress_guard_dist_' || gen_random_uuid()
           AS guard_dist_dir,
       '/tmp/lagodb_iceberg_regress_guard_native_' || gen_random_uuid()
           AS guard_native_dir
\gset
\setenv LAGODB_REGRESS_GUARD_DIST_DIR :guard_dist_dir
\setenv LAGODB_REGRESS_GUARD_NATIVE_DIR :guard_native_dir
\! mkdir -p "$LAGODB_REGRESS_GUARD_DIST_DIR" "$LAGODB_REGRESS_GUARD_NATIVE_DIR"

SELECT 'regress-guard-' || gen_random_uuid() AS volume_name
\gset
CREATE TABLESPACE iceberg_guard_dist
    LOCATION :'guard_dist_dir';

-- Binding rejects built-in tablespaces and tablespaces that already hold
-- relations (including storage-less partitioned tables).
SELECT lagodb.create_storage_volume(:'volume_name', 'pg_default', 's3://tablespace-guard-regress/root');
SELECT lagodb.create_storage_volume(:'volume_name', 'pg_global', 's3://tablespace-guard-regress/root');

CREATE TABLE binding_occupied (id integer) TABLESPACE iceberg_guard_dist;
SELECT lagodb.create_storage_volume(:'volume_name', 'iceberg_guard_dist', 's3://tablespace-guard-regress/root');
DROP TABLE binding_occupied;

CREATE TABLE binding_occupied (id integer) PARTITION BY RANGE (id) TABLESPACE iceberg_guard_dist;
SELECT lagodb.create_storage_volume(:'volume_name', 'iceberg_guard_dist', 's3://tablespace-guard-regress/root');
DROP TABLE binding_occupied;

SELECT lagodb.create_storage_volume(
    :'volume_name',
    'iceberg_guard_dist',
    's3://tablespace-guard-regress/root',
    '{"type":"anonymous"}'::jsonb,
    '{"region":"us-east-1"}'::jsonb
) AS ignored
\gset

-- Repeating the same binding is idempotent and leaves identity and lifecycle
-- unchanged.
SELECT internal_volume_id AS binding_id,
       bound_tablespace_oid AS binding_tablespace_oid
FROM lagodb.storage_volumes
WHERE storage_volume_name = :'volume_name'
\gset

SELECT lagodb.create_storage_volume(
    :'volume_name',
    'iceberg_guard_dist',
    's3://tablespace-guard-regress/root',
    '{"type":"anonymous"}'::jsonb,
    '{"region":"us-east-1"}'::jsonb
) AS ignored
\gset

SELECT lifecycle,
       bound_tablespace_name,
       binding_present,
       internal_volume_id = :'binding_id' AS id_unchanged,
       bound_tablespace_oid = :'binding_tablespace_oid' AS oid_unchanged
FROM lagodb.storage_volumes
WHERE storage_volume_name = :'volume_name';

CREATE TABLESPACE iceberg_guard_native
    LOCATION :'guard_native_dir';

-- A database default tablespace cannot be bound to a storage volume, and
-- object-backed tablespaces cannot store PostgreSQL database directories.
CREATE DATABASE iceberg_binding_default
    TEMPLATE template0 TABLESPACE iceberg_guard_native;
SELECT lagodb.create_storage_volume(
    :'volume_name' || '-database',
    'iceberg_guard_native',
    's3://tablespace-guard-regress/root'
);
CREATE DATABASE iceberg_object_db
    TEMPLATE template0 TABLESPACE iceberg_guard_dist;
ALTER DATABASE iceberg_binding_default
    SET TABLESPACE iceberg_guard_dist;
DROP DATABASE iceberg_binding_default;

-- Tablespace rename and native SET/RESET remain PostgreSQL operations.
ALTER TABLESPACE iceberg_guard_dist RENAME TO iceberg_guard_dist_renamed;
SELECT tablespace.spcname,
       volume.bound_tablespace_name,
       volume.lifecycle,
       volume.binding_present
FROM lagodb.storage_volumes AS volume
JOIN pg_tablespace AS tablespace
  ON tablespace.oid = volume.bound_tablespace_oid
WHERE volume.storage_volume_name = :'volume_name';

-- Binding options are immutable, and native relations cannot enter a volume.
CREATE TABLE move_candidate (id integer);
ALTER TABLESPACE iceberg_guard_dist_renamed SET (storage_volume = 'another-volume');
ALTER TABLESPACE iceberg_guard_dist_renamed SET (lagodb_volume_id = 999);
CREATE TABLE local_table (id integer) TABLESPACE iceberg_guard_dist_renamed;
CREATE TABLE local_ctas TABLESPACE iceberg_guard_dist_renamed AS SELECT 1 AS id;
ALTER TABLE move_candidate SET TABLESPACE iceberg_guard_dist_renamed;
DROP TABLE move_candidate;

-- Actual tablespace migration of Iceberg storage is rejected by the TableAM;
-- same-tablespace MoveAll remains a PostgreSQL no-op.
CREATE TABLE iceberg_move_candidate (id integer) USING iceberg;
ALTER TABLE iceberg_move_candidate SET TABLESPACE iceberg_guard_native;
ALTER TABLE ALL IN TABLESPACE pg_default SET TABLESPACE pg_default;
DROP TABLE iceberg_move_candidate;

-- Native options take effect and can be cleared on both kinds of tablespace.
ALTER TABLESPACE iceberg_guard_dist_renamed SET (seq_page_cost = 1.25);
ALTER TABLESPACE iceberg_guard_native SET (seq_page_cost = 1.25);
SELECT spcname, spcoptions
FROM pg_tablespace
WHERE spcname IN ('iceberg_guard_dist_renamed', 'iceberg_guard_native')
ORDER BY spcname;

ALTER TABLESPACE iceberg_guard_dist_renamed RESET (seq_page_cost);
ALTER TABLESPACE iceberg_guard_native RESET (seq_page_cost);
SELECT spcname, spcoptions
FROM pg_tablespace
WHERE spcname IN ('iceberg_guard_dist_renamed', 'iceberg_guard_native')
ORDER BY spcname;

-- ============================================================================
-- Tablespace-drop retirement lifecycle and cleanup.
-- ============================================================================

-- Dropping a volume-backed tablespace retires its volume and records the
-- dropped tablespace OID plus retirement grace window.
DROP TABLESPACE iceberg_guard_dist_renamed;
DROP TABLESPACE iceberg_guard_native;

SELECT lifecycle,
       bound_tablespace_oid,
       bound_tablespace_name,
       binding_present,
       retired_tablespace_oid = :'binding_tablespace_oid' AS retired_oid_matches,
       marked_at IS NOT NULL AS has_marked_at,
       purge_after > marked_at AS has_grace_window
FROM lagodb.storage_volumes
WHERE storage_volume_name = :'volume_name';

RESET search_path;
DROP SCHEMA storage_volume_test CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
\! rmdir "$LAGODB_REGRESS_GUARD_DIST_DIR" "$LAGODB_REGRESS_GUARD_NATIVE_DIR"
