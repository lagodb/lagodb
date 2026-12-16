--
-- TRANSACTIONAL_WRITES
--
-- Transactional lifecycle of managed Iceberg write operations: savepoint DML
-- rollback and RELEASE visibility, COPY FROM failure abort and recovery,
-- same-transaction RowDelta validation across INSERT/UPDATE/DELETE, and
-- command-scoped read views (lazy cursor binding, nested SPI command-ID
-- ordering in RETURNING and COPY triggers, and rejection of live reads during
-- an active unpublished write).
--
-- Scope vs. sibling regression suites:
--   * transactional_writes.sql covers DML/COPY frame aborts, same-transaction
--     RowDelta visibility, cursors, nested SPI CID ordering, and active
--     unpublished-write read guards.
--   * metadata_tracking.sql covers iceberg.iceberg_metadata catalog pointer
--     transitions, savepoint action-log history, isolation guards, and 2PC
--     rejection.
--   * transaction_resources.sql covers physical local file and remote S3
--     object cleanup on transaction and savepoint aborts.
--   * triggers.sql covers trigger-visible row images and TriggerRowStore
--     ownership/routing.
--   * iceberg_writes.sql covers basic INSERT/UPDATE/DELETE/COPY write paths.
--   * iceberg_fdw_writes.sql covers foreign Iceberg table write transactions.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA transactional_writes_test;
SET search_path = transactional_writes_test, public;

-- ============================================================================
-- Savepoint DML visibility and nested subtransaction lifecycle.
-- ============================================================================

CREATE TABLE savepoint_t (
    id integer
) USING iceberg;

-- ROLLBACK TO SAVEPOINT aborts the subtransaction frame and allows a new
-- frame in the same transaction.
BEGIN;
SAVEPOINT s1;
INSERT INTO savepoint_t VALUES (1);
ROLLBACK TO SAVEPOINT s1;
INSERT INTO savepoint_t VALUES (2);
SELECT id FROM savepoint_t ORDER BY id;
COMMIT;

SELECT id FROM savepoint_t ORDER BY id;

-- RELEASE SAVEPOINT smoke test: the DML frame finishes before RELEASE, so
-- this guards against accidental leak warnings on the release path.
BEGIN;
SAVEPOINT s2;
INSERT INTO savepoint_t VALUES (3);
RELEASE SAVEPOINT s2;
SELECT id FROM savepoint_t ORDER BY id;
COMMIT;

SELECT id FROM savepoint_t ORDER BY id;

-- Nested subtransaction abort discards only the inner frame.
BEGIN;
SAVEPOINT outer_sp;
INSERT INTO savepoint_t VALUES (10);
SAVEPOINT inner_sp;
INSERT INTO savepoint_t VALUES (11);
ROLLBACK TO SAVEPOINT inner_sp;
INSERT INTO savepoint_t VALUES (12);
COMMIT;

SELECT id FROM savepoint_t WHERE id >= 10 ORDER BY id;

-- ============================================================================
-- COPY FROM failure abort and recovery.
-- ============================================================================

CREATE TABLE copy_t (
    id integer
) USING iceberg;

-- COPY FROM failure aborts the COPY frame and leaves no inserted rows.
COPY copy_t FROM stdin;
1
bad
\.

SELECT count(*) AS rows_after_failed_copy FROM copy_t;

COPY copy_t FROM stdin;
2
3
\.

SELECT id FROM copy_t ORDER BY id;

-- ============================================================================
-- Same-transaction RowDelta visibility across INSERT, UPDATE, and DELETE.
-- ============================================================================

-- RowDelta validation uses the final transaction-local view, so position
-- deletes may reference data files appended earlier in the same transaction.
CREATE TABLE same_tx_dml_t (
    id integer,
    label text
) USING iceberg;

BEGIN;
INSERT INTO same_tx_dml_t VALUES
    (1, 'one'),
    (2, 'two'),
    (3, 'three');
UPDATE same_tx_dml_t
SET label = 'two_updated'
WHERE id = 2;
DELETE FROM same_tx_dml_t
WHERE id IN (1, 2);
SELECT id, label FROM same_tx_dml_t ORDER BY id;
COMMIT;

SELECT id, label FROM same_tx_dml_t ORDER BY id;

-- ============================================================================
-- Command-scoped read views, cursors, nested SPI CIDs, and active-write guard.
-- ============================================================================

-- Use the ordinary Table AM lazy scan binding so the second Append input opens
-- after the intervening INSERT.
SET lagodb.query_offload_mode = 'off';
SET lagodb.customscan_mode = 'off';
SET max_parallel_workers_per_gather = 0;

CREATE TABLE cursor_t (id integer) USING iceberg;
BEGIN;
INSERT INTO cursor_t VALUES (1);
DECLARE visible_rows NO SCROLL CURSOR FOR
SELECT id FROM cursor_t
UNION ALL
SELECT id FROM cursor_t;
FETCH 1 FROM visible_rows;
INSERT INTO cursor_t VALUES (2);
FETCH ALL FROM visible_rows;
CLOSE visible_rows;
SELECT id FROM cursor_t ORDER BY id;
ROLLBACK;

-- SPI advances the CID before the outer writer publishes its files. A cursor
-- opened in RETURNING and fetched after statement end includes the outer
-- command and excludes the later nested INSERT, even though that nested write
-- reaches the action log first.
CREATE TABLE command_t (id integer, marker integer) USING iceberg;
CREATE FUNCTION capture_command() RETURNS integer
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    c refcursor := 'command_rows';
BEGIN
    OPEN c FOR SELECT id FROM command_t ORDER BY id;
    INSERT INTO command_t (id) VALUES (2);
    RETURN 1;
END;
$$;

BEGIN;
INSERT INTO command_t (id) VALUES (1)
RETURNING capture_command() AS result;
FETCH ALL FROM command_rows;
SELECT id FROM command_t ORDER BY id;
ROLLBACK;

-- Reading the target table immediately inside RETURNING at a newer SPI command
-- ID while the outer write is still active and unpublished is rejected, and
-- rolling back the savepoint releases the active-write guard cleanly.
CREATE FUNCTION read_while_writing() RETURNS bigint
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    row_count bigint;
BEGIN
    SELECT count(*) INTO row_count FROM command_t;
    RETURN row_count;
END;
$$;

BEGIN;
SAVEPOINT sp_active_read;
INSERT INTO command_t (id) VALUES (1)
RETURNING read_while_writing() AS visible_rows;
ROLLBACK TO SAVEPOINT sp_active_read;
INSERT INTO command_t (id) VALUES (9);
SELECT id FROM command_t ORDER BY id;
ROLLBACK;

-- COPY captures its output CID before running triggers. The same nested
-- command case covers COPY without depending on a ModifyTable executor CID.
CREATE FUNCTION capture_copy() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.id := capture_command();
    RETURN NEW;
END;
$$;
CREATE TRIGGER capture_copy BEFORE INSERT ON command_t
FOR EACH ROW WHEN (NEW.marker = 10)
EXECUTE FUNCTION capture_copy();

BEGIN;
COPY command_t (marker) FROM stdin;
10
\.
FETCH ALL FROM command_rows;
SELECT id FROM command_t ORDER BY id;
ROLLBACK;

RESET max_parallel_workers_per_gather;
RESET lagodb.customscan_mode;
RESET lagodb.query_offload_mode;

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET search_path;
DROP SCHEMA transactional_writes_test CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
