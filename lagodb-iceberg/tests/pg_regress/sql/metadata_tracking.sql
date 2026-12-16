--
-- METADATA_TRACKING
--
-- Transaction-aware metadata location tracking for managed Iceberg tables:
-- initial catalog row state, overlay read-your-own-writes without premature
-- catalog updates, single-commit metadata materialization and
-- previous_metadata_location chaining, multi-table atomic commit, main-
-- transaction rollback, savepoint nesting/rollback/RELEASE promotion
-- (including baseline deduplication and sibling savepoint isolation),
-- PostgreSQL isolation-level guards, and 2PC PREPARE TRANSACTION rejection.
--
-- Scope vs. sibling regression suites:
--   * metadata_tracking.sql covers managed iceberg.iceberg_metadata pointer
--     transitions, savepoint action-log history, isolation guards, and 2PC
--     rejection.
--   * transactional_writes.sql covers DML/COPY frame aborts, same-transaction
--     RowDelta visibility, cursors, and nested SPI command-ID ordering.
--   * transaction_resources.sql covers physical local file and remote S3
--     object cleanup on transaction and savepoint aborts.
--   * jdbc_catalog.sql covers the read-only JDBC v1 catalog projection views.
--   * iceberg_fdw_writes.sql covers foreign Iceberg table transaction and 2PC
--     lifecycle.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;

CREATE SCHEMA metadata_tracking_test;
SET search_path = metadata_tracking_test, public;

--
-- Initial metadata, overlay visibility, commit, rollback, and multi-table commit
--

CREATE TABLE test_meta (id integer) USING iceberg;

-- CREATE TABLE installs initial metadata without a previous version.
SELECT metadata_location IS NOT NULL AS has_meta,
       previous_metadata_location IS NULL AS has_no_prev
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass;

SELECT metadata_location AS v0
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass \gset

-- Multi-statement writes are visible immediately through the transaction
-- overlay while the committed catalog pointer stays at v0 until COMMIT.
BEGIN;
INSERT INTO test_meta VALUES (1);
SELECT metadata_location = :'v0' AS still_v0
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass;
SELECT id FROM test_meta ORDER BY id;

INSERT INTO test_meta VALUES (2);
SELECT id FROM test_meta ORDER BY id;

INSERT INTO test_meta VALUES (3);
COMMIT;

SELECT metadata_location <> :'v0' AS updated,
       previous_metadata_location = :'v0' AS prev_matches_v0,
       metadata_location <> previous_metadata_location AS meta_diff_prev
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass;
SELECT id FROM test_meta ORDER BY id;

-- Main-transaction rollback preserves both the catalog pointer and table rows.
SELECT metadata_location AS v_before_rollback
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass \gset

BEGIN;
INSERT INTO test_meta VALUES (99);
SELECT id FROM test_meta ORDER BY id;
ROLLBACK;

SELECT metadata_location = :'v_before_rollback' AS rollback_preserves_meta
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass;
SELECT id FROM test_meta ORDER BY id;

-- Multiple managed tables updated in one transaction publish independently at
-- commit while chaining each table's previous_metadata_location.
CREATE TABLE test_meta_2 (id integer) USING iceberg;
SELECT metadata_location AS v1_initial
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass \gset
SELECT metadata_location AS v2_initial
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta_2'::regclass \gset

BEGIN;
INSERT INTO test_meta VALUES (4);
INSERT INTO test_meta_2 VALUES (10);
COMMIT;

SELECT (SELECT metadata_location <> :'v1_initial'
               AND previous_metadata_location = :'v1_initial'
        FROM iceberg.iceberg_metadata
        WHERE relid = 'test_meta'::regclass) AS t1_updated,
       (SELECT metadata_location <> :'v2_initial'
               AND previous_metadata_location = :'v2_initial'
        FROM iceberg.iceberg_metadata
        WHERE relid = 'test_meta_2'::regclass) AS t2_updated;
SELECT id FROM test_meta ORDER BY id;
SELECT id FROM test_meta_2 ORDER BY id;

--
-- Savepoint rollback, nesting, and RELEASE promotion
--

-- Releasing a savepoint publishes outer and inner writes in one metadata step.
SELECT metadata_location AS v_sp_base
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass \gset

BEGIN;
INSERT INTO test_meta VALUES (10);
SAVEPOINT sp1;
INSERT INTO test_meta VALUES (11);
SELECT metadata_location = :'v_sp_base' AS still_base_in_sp
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass;
SELECT id FROM test_meta WHERE id >= 10 ORDER BY id;
RELEASE SAVEPOINT sp1;
COMMIT;

SELECT metadata_location <> :'v_sp_base' AS updated,
       previous_metadata_location = :'v_sp_base' AS prev_matches_base
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass;
SELECT id FROM test_meta WHERE id >= 10 ORDER BY id;

-- Rolling back a savepoint keeps outer writes and discards inner writes.
SELECT metadata_location AS v_sp_base2
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass \gset

BEGIN;
INSERT INTO test_meta VALUES (12);
SAVEPOINT sp1;
INSERT INTO test_meta VALUES (13);
ROLLBACK TO SAVEPOINT sp1;
COMMIT;

SELECT metadata_location <> :'v_sp_base2' AS updated,
       previous_metadata_location = :'v_sp_base2' AS prev_matches_base
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass;
SELECT id FROM test_meta WHERE id >= 10 ORDER BY id;

-- Rolling back the only write in a transaction leaves metadata unchanged.
SELECT metadata_location AS v_sp_base3
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass \gset

BEGIN;
SAVEPOINT sp1;
INSERT INTO test_meta VALUES (14);
ROLLBACK TO SAVEPOINT sp1;
COMMIT;

SELECT metadata_location = :'v_sp_base3' AS unchanged_after_empty_commit
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass;
SELECT id FROM test_meta WHERE id >= 10 ORDER BY id;

-- Multi-level nesting: inner rollback keeps outer savepoint and top-level rows.
BEGIN;
INSERT INTO test_meta VALUES (15);
SAVEPOINT sp1;
INSERT INTO test_meta VALUES (16);
SAVEPOINT sp2;
INSERT INTO test_meta VALUES (17);
ROLLBACK TO SAVEPOINT sp2;
RELEASE SAVEPOINT sp1;
COMMIT;

SELECT metadata_location <> :'v_sp_base3' AS updated,
       previous_metadata_location = :'v_sp_base3' AS prev_matches_base
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass;
SELECT id FROM test_meta WHERE id >= 10 ORDER BY id;

-- Releasing a child savepoint into a parent savepoint that already has a
-- baseline must keep the parent's earlier baseline, so rolling back the parent
-- discards writes from both savepoints.
SELECT metadata_location AS v_sp_dedup
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass \gset

BEGIN;
INSERT INTO test_meta VALUES (18);
SAVEPOINT sp1;
INSERT INTO test_meta VALUES (19);
SAVEPOINT sp2;
INSERT INTO test_meta VALUES (20);
RELEASE SAVEPOINT sp2;
ROLLBACK TO SAVEPOINT sp1;
COMMIT;

SELECT metadata_location <> :'v_sp_dedup' AS updated,
       previous_metadata_location = :'v_sp_dedup' AS prev_matches_base
FROM iceberg.iceberg_metadata
WHERE relid = 'test_meta'::regclass;
SELECT id FROM test_meta WHERE id >= 15 ORDER BY id;

-- RELEASE SAVEPOINT promotes staged writes out of the child nest level so a
-- subsequent sibling savepoint rollback cannot alias and discard them.
CREATE TABLE test_sibling_existing (id integer) USING iceberg;
INSERT INTO test_sibling_existing VALUES (0);

BEGIN;
SAVEPOINT s1;
INSERT INTO test_sibling_existing VALUES (100);
RELEASE SAVEPOINT s1;
SAVEPOINT s2;
INSERT INTO test_sibling_existing VALUES (200);
ROLLBACK TO SAVEPOINT s2;
COMMIT;

SELECT id FROM test_sibling_existing ORDER BY id;

-- Same sibling-savepoint promotion on an empty table whose first snapshot
-- originates inside the released savepoint.
CREATE TABLE test_sibling_empty (id integer) USING iceberg;

BEGIN;
SAVEPOINT s1;
INSERT INTO test_sibling_empty VALUES (1);
RELEASE SAVEPOINT s1;
SAVEPOINT s2;
INSERT INTO test_sibling_empty VALUES (2);
ROLLBACK TO SAVEPOINT s2;
COMMIT;

SELECT id FROM test_sibling_empty ORDER BY id;

--
-- Transaction isolation and 2PC guards
--

-- REPEATABLE READ is rejected on managed Iceberg reads and writes.
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT id FROM test_sibling_empty;
ROLLBACK;

BEGIN ISOLATION LEVEL REPEATABLE READ;
INSERT INTO test_sibling_empty VALUES (9);
ROLLBACK;

-- READ UNCOMMITTED normalizes to READ COMMITTED, matching PostgreSQL.
BEGIN ISOLATION LEVEL READ UNCOMMITTED;
INSERT INTO test_sibling_empty VALUES (3);
SELECT id FROM test_sibling_empty ORDER BY id;
COMMIT;

-- Two-phase commit is rejected when managed Iceberg metadata changes are staged.
SELECT metadata_location AS v_before_2pc
FROM iceberg.iceberg_metadata
WHERE relid = 'test_sibling_empty'::regclass \gset

BEGIN;
INSERT INTO test_sibling_empty VALUES (50);
PREPARE TRANSACTION 'iceberg_managed_must_not_prepare';

SELECT metadata_location = :'v_before_2pc' AS metadata_unchanged
FROM iceberg.iceberg_metadata
WHERE relid = 'test_sibling_empty'::regclass;
SELECT id FROM test_sibling_empty ORDER BY id;

--
-- Cleanup
--

RESET search_path;
DROP SCHEMA metadata_tracking_test CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
