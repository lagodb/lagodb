--
-- AUTO_MAINTENANCE
--
-- Background Iceberg maintenance driven by the iceberg_maintenance worker and
-- iceberg.iceberg_metadata.maintenance_due_at deadlines.
--
-- Scope vs. vacuum.sql:
--   * auto_maintenance.sql tests asynchronous background scheduling (default
--     GUC, deadline coalescing, snapshot-expiration revisit, budget-truncation
--     continuation, cold-table isolation, and background disk reclamation).
--   * vacuum.sql tests foreground VACUUM / VACUUM (FULL) semantics, thresholds,
--     routing, permissions, and object-storage cleanup.
--
-- Both paths execute the same Iceberg maintenance engine. Against the five
-- standard Iceberg table maintenance operations, the background Routine worker
-- runs:
--   1. Rewrite Data Files   -- small-file (>=5) and delete-heavy (>=30% rows
--                              or >=5 file-scoped deletes) compaction under
--                              soft input budgets, with continuation rescheduling
--   2. Rewrite Delete Files -- not standalone; deletes are materialized by (1)
--   3. Rewrite Manifests    -- when commit.manifest-merge.enabled is true and
--                              live manifests >= commit.manifest.min-count-to-merge
--   4. Expire Snapshots     -- per history.expire.*; schedules future revisit
--                              when retained snapshots have not aged out yet
--   5. Remove Orphan Files  -- NOT run in background (VACUUM (FULL) only)
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA auto_maintenance_test;
SET search_path = auto_maintenance_test, public;

-- Poll catalog metadata (never opening manifests under concurrent 0ms-retention
-- expiration) until the worker publishes a new metadata_location (when
-- prior_location is supplied) or clears maintenance_due_at (when NULL).
CREATE FUNCTION wait_for_maintenance(
    rel regclass,
    prior_location text DEFAULT NULL,
    expected_parquet_files bigint DEFAULT NULL
) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    deadline timestamptz := clock_timestamp() + interval '30 seconds';
BEGIN
    LOOP
        EXIT WHEN EXISTS (
            SELECT 1
            FROM iceberg.iceberg_metadata
            WHERE relid = rel
              AND CASE
                      WHEN prior_location IS NULL THEN maintenance_due_at IS NULL
                      ELSE metadata_location <> prior_location
                  END
        ) AND (
            expected_parquet_files IS NULL
            OR (
                SELECT count(*) = expected_parquet_files
                FROM pg_ls_dir(pg_relation_filepath(rel) || '_iceberg/data', true, false)
                WHERE pg_ls_dir LIKE '%.parquet'
            )
        );
        IF clock_timestamp() >= deadline THEN
            RAISE EXCEPTION 'automatic maintenance timed out for %', rel;
        END IF;
        PERFORM pg_sleep(0.1);
    END LOOP;
END;
$$;

--
-- Default setting and catalog index compatibility
--
-- Automatic maintenance is enabled by default. The maintenance worker reads
-- iceberg_metadata through an ordered catalog index scan, which requires a
-- plain index with no expressions or predicate.
SHOW lagodb_iceberg.auto_maintenance_enabled;
SELECT indexrelid::regclass,
       indexprs IS NULL AS no_expr,
       indpred IS NULL AS no_pred
FROM pg_index
WHERE indexrelid = 'iceberg.iceberg_metadata_maintenance_due_idx'::regclass;

--
-- Unscheduled cold table setup
--
-- Populate cold under the default 300s naptime and clear its deadline before
-- shortening naptime for the active test tables.
CREATE TABLE cold (id integer) USING iceberg;
INSERT INTO cold VALUES (1);
INSERT INTO cold VALUES (2);
INSERT INTO cold VALUES (3);
INSERT INTO cold VALUES (4);
INSERT INTO cold VALUES (5);
INSERT INTO cold VALUES (6);
UPDATE iceberg.iceberg_metadata
SET maintenance_due_at = NULL
WHERE relid = 'cold'::regclass;

--
-- Shorten maintenance naptime
--
-- Database settings apply to the background worker backend; session naptime
-- controls the maintenance_due_at timestamp stamped by foreground writes.
ALTER DATABASE :"DBNAME" SET lagodb_iceberg.auto_maintenance_naptime_s = 10;
SET lagodb_iceberg.auto_maintenance_naptime_s = 10;

--
-- Initial write-scheduled compaction and snapshot-expiration revisit
--
CREATE TABLE eligible (id integer) USING iceberg;
INSERT INTO eligible VALUES (1);
SELECT maintenance_due_at AS first_due
FROM iceberg.iceberg_metadata
WHERE relid = 'eligible'::regclass \gset
INSERT INTO eligible VALUES (2);
INSERT INTO eligible VALUES (3);
INSERT INTO eligible VALUES (4);
INSERT INTO eligible VALUES (5);
INSERT INTO eligible VALUES (6);

-- Repeated writes must preserve the earliest maintenance deadline.
SELECT maintenance_due_at = :'first_due' AS kept_earliest_deadline,
       metadata_location AS eligible_loc_1
FROM iceberg.iceberg_metadata
WHERE relid = 'eligible'::regclass \gset
SELECT :'kept_earliest_deadline'::boolean AS kept_earliest_deadline;

SELECT wait_for_maintenance('eligible', :'eligible_loc_1');
SELECT current_data_objects
FROM lagodb.table_maintenance_stats('eligible');
-- Default 5-day snapshot retention keeps historical snapshots alive after
-- compaction, so maintenance_due_at advances to their future expiration time.
SELECT maintenance_due_at > clock_timestamp() + interval '4 days'
    AS expiration_revisit_scheduled
FROM iceberg.iceberg_metadata
WHERE relid = 'eligible'::regclass;
SELECT array_agg(id ORDER BY id) AS ids FROM eligible;

--
-- Subsequent writes and cold table isolation
--
-- Fresh writes pull the far-future expiration deadline back to the naptime.
INSERT INTO eligible VALUES (7);
INSERT INTO eligible VALUES (8);
INSERT INTO eligible VALUES (9);
INSERT INTO eligible VALUES (10);
INSERT INTO eligible VALUES (11);
INSERT INTO eligible VALUES (12);
SELECT metadata_location AS eligible_loc_2
FROM iceberg.iceberg_metadata
WHERE relid = 'eligible'::regclass \gset

SELECT wait_for_maintenance('eligible', :'eligible_loc_2');
SELECT current_data_objects
FROM lagodb.table_maintenance_stats('eligible');
SELECT array_agg(id ORDER BY id) AS ids FROM eligible;

-- A registry row with no due timestamp must not be visited by worker cycles.
SELECT current_data_objects
FROM lagodb.table_maintenance_stats('cold');

--
-- Background DML reclamation and budget-truncation continuation
--
-- Cap per-cycle input objects so budgeted (2 partitions x 5 files) finishes
-- across two consecutive worker cycles without new foreground writes.
ALTER DATABASE :"DBNAME" SET lagodb.vacuum_max_input_objects = 5;

CREATE TABLE mutated (id integer, payload text)
USING iceberg WITH (
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
);
INSERT INTO mutated VALUES (1, 'one');
INSERT INTO mutated VALUES (2, 'two');
INSERT INTO mutated VALUES (3, 'three');
INSERT INTO mutated VALUES (4, 'four');
INSERT INTO mutated VALUES (5, 'five');
INSERT INTO mutated VALUES (6, 'six');
UPDATE mutated SET payload = 'two-updated' WHERE id = 2;
DELETE FROM mutated WHERE id = 3;
SELECT pg_relation_filepath('mutated'::regclass) || '_iceberg'
    AS mutated_root \gset

CREATE TABLE budgeted (id integer, region text)
PARTITION BY LIST (region) USING iceberg WITH (
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
);
INSERT INTO budgeted VALUES (1, 'east');
INSERT INTO budgeted VALUES (2, 'west');
INSERT INTO budgeted VALUES (3, 'east');
INSERT INTO budgeted VALUES (4, 'west');
INSERT INTO budgeted VALUES (5, 'east');
INSERT INTO budgeted VALUES (6, 'west');
INSERT INTO budgeted VALUES (7, 'east');
INSERT INTO budgeted VALUES (8, 'west');
INSERT INTO budgeted VALUES (9, 'east');
INSERT INTO budgeted VALUES (10, 'west');
SELECT metadata_location AS budgeted_loc_1
FROM iceberg.iceberg_metadata
WHERE relid = 'budgeted'::regclass \gset

-- Background worker compacts mutated, expires old snapshots, deletes old
-- data/position-delete parquet files on disk, and clears maintenance_due_at.
SELECT wait_for_maintenance('mutated', NULL, 1);
SELECT current_data_objects, current_content_objects, history_points
FROM lagodb.table_maintenance_stats('mutated');
SELECT count(*) AS parquet_files
FROM pg_ls_dir(:'mutated_root' || '/data', true, false)
WHERE pg_ls_dir LIKE '%.parquet';
SELECT maintenance_due_at IS NULL AS due_cleared
FROM iceberg.iceberg_metadata
WHERE relid = 'mutated'::regclass;
SELECT string_agg(id || ':' || payload, ',' ORDER BY id) AS mutated_rows
FROM mutated;

-- First cycle compacts one partition (10 -> 6 files) and reschedules for the
-- truncated second partition; second cycle finishes (6 -> 2) and clears due.
SELECT wait_for_maintenance('budgeted', :'budgeted_loc_1');
SELECT current_data_objects
FROM lagodb.table_maintenance_stats('budgeted');
SELECT maintenance_due_at IS NOT NULL
   AND maintenance_due_at > clock_timestamp() AS continuation_scheduled
FROM iceberg.iceberg_metadata
WHERE relid = 'budgeted'::regclass;

SELECT wait_for_maintenance('budgeted', NULL);
SELECT current_data_objects, retained_data_objects, history_points
FROM lagodb.table_maintenance_stats('budgeted');
SELECT maintenance_due_at IS NULL AS continuation_cleared
FROM iceberg.iceberg_metadata
WHERE relid = 'budgeted'::regclass;
SELECT array_agg(id ORDER BY id) AS budgeted_ids FROM budgeted;

--
-- Cleanup
--
ALTER DATABASE :"DBNAME" RESET lagodb.vacuum_max_input_objects;
ALTER DATABASE :"DBNAME" RESET lagodb_iceberg.auto_maintenance_naptime_s;
RESET lagodb_iceberg.auto_maintenance_naptime_s;
RESET search_path;
DROP SCHEMA auto_maintenance_test CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
