--
-- ICEBERG_WRITES
--
-- Core INSERT, UPDATE, DELETE, MERGE, and COPY-inheritance semantics for
-- managed Iceberg tables: RETURNING, data-modifying CTEs, sibling ModifyTable
-- nodes, tableoid vs. rejected heap system columns, generated columns, CHECK
-- constraints, generic prepared UPDATE, WITH CHECK OPTION, RLS, format-v1 DML
-- guards, MERGE branches, UPDATE ... FROM / self-joins, TM_SelfModified
-- row-identity semantics across CustomScan and native SeqScan target paths,
-- and COPY into an inheritance parent.
--
-- Scope vs. sibling regression suites:
--   * iceberg_writes.sql covers managed Iceberg DML semantics, COPY into
--     inheritance parents, and TM_SelfModified behavior across CustomScan and
--     native SeqScan paths.
--   * type_conversion.sql covers scalar, array, nested, and boundary type
--     roundtrips.
--   * transactional_writes.sql covers savepoint/COPY aborts, same-transaction
--     RowDelta visibility, cursors, and nested SPI command-ID ordering.
--   * triggers.sql covers TriggerRowStore OLD/NEW images, AFTER/WHEN/disabled
--     triggers, and transition tables.
--   * truncate.sql covers TRUNCATE semantics on managed Iceberg tables.
--   * iceberg_fdw_writes.sql covers writable foreign Iceberg tables.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA iceberg_writes_test;
SET search_path = iceberg_writes_test, public;

--
-- INSERT ... RETURNING, data-modifying CTEs, and sibling ModifyTable nodes
--

-- INSERT ... SELECT ... RETURNING must not finalize on non-null slots.
CREATE TABLE returning_t (
    id integer,
    label text
) USING iceberg;

INSERT INTO returning_t
SELECT g, 'returning_' || g
FROM generate_series(1, 3) AS g
RETURNING id, label;

SELECT count(*) AS rows_after_returning FROM returning_t;

-- Data-modifying CTEs are exposed through es_auxmodifytables.
CREATE TABLE cte_t (
    id integer,
    label text
) USING iceberg;

WITH inserted AS (
    INSERT INTO cte_t
    SELECT g, 'cte_' || g
    FROM generate_series(10, 12) AS g
    RETURNING id
)
SELECT count(*) AS returned_rows, min(id) AS min_id, max(id) AS max_id
FROM inserted;

SELECT * FROM cte_t ORDER BY id;

WITH updated AS (
    UPDATE cte_t
    SET label = label || '_updated'
    WHERE id = 11
    RETURNING id, label
)
SELECT * FROM updated;

WITH deleted AS (
    DELETE FROM cte_t
    WHERE id = 10
    RETURNING id, label
)
SELECT * FROM deleted;

SELECT * FROM cte_t ORDER BY id;

-- Sibling ModifyTable nodes for the same relation share one executor-query
-- file-ID namespace while retaining independent relation-local write states.
WITH first_update AS (
    UPDATE cte_t
    SET label = label || '_first'
    WHERE id = 11
    RETURNING id, label
), second_update AS (
    UPDATE cte_t
    SET label = label || '_second'
    WHERE id = 12
    RETURNING id, label
)
SELECT *
FROM (
    SELECT * FROM first_update
    UNION ALL
    SELECT * FROM second_update
) AS changed
ORDER BY id;

SELECT * FROM cte_t ORDER BY id;

--
-- UPDATE / DELETE, tableoid, system-column rejection, and identity-only DELETE
--

-- UPDATE and DELETE use the Modify scan's synthetic ctid and remain visible
-- through Iceberg position deletes plus appended data files.
CREATE TABLE update_delete_t (
    id integer,
    label text
) USING iceberg;

INSERT INTO update_delete_t VALUES
    (1, 'one'),
    (2, 'two'),
    (3, 'three'),
    (4, 'four');

UPDATE update_delete_t
SET label = label || '_updated'
WHERE id IN (2, 4);

SELECT id, label FROM update_delete_t ORDER BY id;

-- tableoid is a logical relation identity and remains usable in DML quals and RETURNING.
UPDATE update_delete_t
SET label = label
WHERE tableoid = 'update_delete_t'::regclass AND id = 999;

DELETE FROM update_delete_t
WHERE id = 1
RETURNING id, tableoid::regclass AS source_table;

-- User-visible heap system columns are not Iceberg row identity. The planner
-- must reject them instead of exposing the executor-local synthetic ctid.
UPDATE update_delete_t
SET label = 'invalid'
WHERE ctid = '(0,1)'::tid;

DELETE FROM update_delete_t
WHERE xmin = '1'::xid;

DELETE FROM update_delete_t WHERE id = 3;
SELECT id, label FROM update_delete_t ORDER BY id;

-- An unqualified DELETE needs only Iceberg row identity metadata; no business
-- columns should be projected or decoded.
CREATE TABLE identity_only_delete_t (
    id integer,
    label text
) USING iceberg;
INSERT INTO identity_only_delete_t VALUES (1, 'one'), (2, 'two');
DELETE FROM identity_only_delete_t;
SELECT count(*) AS identity_only_rows FROM identity_only_delete_t;

--
-- Generated columns, CHECK constraints, prepared UPDATE, WCO, and RLS
--

-- Generated columns, CHECK constraints, RETURNING, and prepared statements
-- must retain PostgreSQL's normal ModifyTable semantics.
CREATE TABLE generated_t (
    id integer,
    base integer CHECK (base > 0),
    doubled integer GENERATED ALWAYS AS (base * 2) STORED
) USING iceberg;

INSERT INTO generated_t (id, base)
VALUES (1, 5), (2, 7)
RETURNING id, base, doubled;

-- Bind parameters anew per execution, including one shared by SET and WHERE.
SET lagodb.customscan_mode = 'off';
SET plan_cache_mode = force_generic_plan;
PREPARE update_generated(integer, integer) AS
UPDATE generated_t
SET id = $1, base = $2
WHERE id = $1
RETURNING id, base, doubled;

EXECUTE update_generated(2, 9);
EXECUTE update_generated(1, 5);
DEALLOCATE update_generated;
RESET plan_cache_mode;
RESET lagodb.customscan_mode;

UPDATE generated_t SET base = -1 WHERE id = 1;
SELECT * FROM generated_t ORDER BY id;

-- Rewritten view DML retains PostgreSQL WITH CHECK OPTION enforcement.
CREATE VIEW generated_small AS
SELECT id, base, doubled
FROM generated_t
WHERE base < 10
WITH LOCAL CHECK OPTION;

UPDATE generated_small SET base = 12 WHERE id = 1;
SELECT * FROM generated_t ORDER BY id;

-- RLS visibility and WITH CHECK policies remain enforced by the forked
-- PostgreSQL control flow.
CREATE ROLE dml_rls_user;
CREATE TABLE rls_t (
    id integer,
    label text
) USING iceberg;
INSERT INTO rls_t VALUES (1, 'visible'), (2, 'hidden');
ALTER TABLE rls_t ENABLE ROW LEVEL SECURITY;
CREATE POLICY rls_t_policy ON rls_t
USING (id = 1)
WITH CHECK (label <> 'blocked');
GRANT USAGE ON SCHEMA iceberg_writes_test TO dml_rls_user;
GRANT SELECT, UPDATE ON rls_t TO dml_rls_user;

SET ROLE dml_rls_user;
UPDATE rls_t SET label = 'updated' RETURNING id, label;
UPDATE rls_t SET label = 'blocked' WHERE id = 1;
RESET ROLE;

SELECT * FROM rls_t ORDER BY id;
DROP OWNED BY dml_rls_user;
DROP ROLE dml_rls_user;

--
-- Format-v1 DML guards and MERGE branches
--

-- MERGE insert-only still runs as CMD_MERGE in the outer CustomScan.
CREATE TABLE merge_insert_t (
    id integer,
    label text
) USING iceberg;

MERGE INTO merge_insert_t AS target
USING (VALUES (21, 'merge_21'), (22, 'merge_22')) AS source(id, label)
ON target.id = source.id
WHEN NOT MATCHED THEN
    INSERT (id, label) VALUES (source.id, source.label);

SELECT * FROM merge_insert_t ORDER BY id;

-- A constant-false MERGE condition lets PostgreSQL replace the target side
-- with a dummy relation. The remaining NOT MATCHED action is an independent
-- append and must not require a target-scan snapshot that cannot exist.
MERGE INTO merge_insert_t AS target
USING (VALUES (23, 'merge_23'), (24, 'merge_24')) AS source(id, label)
ON FALSE
WHEN NOT MATCHED THEN
    INSERT (id, label) VALUES (source.id, source.label);

SELECT * FROM merge_insert_t ORDER BY id;

-- Iceberg v1 has no position deletes, so row-level UPDATE/DELETE must fail
-- before staging files or reaching commit.
CREATE TABLE v1_dml_t (
    id integer,
    label text
) USING iceberg WITH (
    "format-version" = 1
);

INSERT INTO v1_dml_t VALUES (1, 'one');
DELETE FROM v1_dml_t WHERE id = 1;
UPDATE v1_dml_t SET label = 'updated' WHERE id = 1;

-- INSERT-only MERGE plans write no position deletes, even when their join
-- reads the target, so they remain valid appends on an Iceberg v1 table.
MERGE INTO v1_dml_t AS target
USING (VALUES (2, 'two')) AS source(id, label)
ON FALSE
WHEN NOT MATCHED THEN
    INSERT (id, label) VALUES (source.id, source.label);

MERGE INTO v1_dml_t AS target
USING (VALUES (3, 'three')) AS source(id, label)
ON target.id = source.id
WHEN NOT MATCHED THEN
    INSERT (id, label) VALUES (source.id, source.label);

SELECT id, label FROM v1_dml_t ORDER BY id;

-- Matched MERGE branches exercise the same AM update/delete/lock paths through
-- PostgreSQL's MERGE executor with native target SeqScans.
SET lagodb.customscan_mode = 'off';
CREATE TABLE merge_update_t (
    id integer,
    label text
) USING iceberg;

INSERT INTO merge_update_t VALUES (31, 'old_31');

MERGE INTO merge_update_t AS target
USING (VALUES (31, 'new_31')) AS source(id, label)
ON target.id = source.id
WHEN MATCHED THEN
    UPDATE SET label = source.label;

SELECT id, label FROM merge_update_t ORDER BY id;
INSERT INTO merge_update_t VALUES (32, 'after_merge');
SELECT id, label FROM merge_update_t ORDER BY id;

CREATE TABLE merge_delete_t (
    id integer,
    label text
) USING iceberg;

INSERT INTO merge_delete_t VALUES (41, 'old_41');

MERGE INTO merge_delete_t AS target
USING (VALUES (41)) AS source(id)
ON target.id = source.id
WHEN MATCHED THEN
    DELETE;

SELECT id, label FROM merge_delete_t ORDER BY id;
INSERT INTO merge_delete_t VALUES (42, 'after_merge');
SELECT id, label FROM merge_delete_t ORDER BY id;
RESET lagodb.customscan_mode;

--
-- UPDATE ... FROM, materialized sources, self-joins, and native SeqScan
--

-- UPDATE ... FROM: only the target scan receives Modify identity binding; the
-- Iceberg source remains a plain join input regardless of chosen scan path.
CREATE TABLE upd_target (
    id integer,
    label text
) USING iceberg;

CREATE TABLE upd_source (
    id integer,
    label text
) USING iceberg;

INSERT INTO upd_target VALUES (1, 't1'), (2, 't2'), (3, 't3');
INSERT INTO upd_source VALUES (2, 's2'), (3, 's3');

UPDATE upd_target AS t
SET label = s.label
FROM upd_source AS s
WHERE t.id = s.id;

SELECT id, label FROM upd_target ORDER BY id;
SELECT id, label FROM upd_source ORDER BY id;

-- A materialized source and self-join exercise PostgreSQL ctid propagation
-- through Materialize/Sort and a second scan of the target relation.
WITH source AS MATERIALIZED (
    SELECT id, label
    FROM upd_source
    ORDER BY id DESC
)
UPDATE upd_target AS target
SET label = source.label || '_materialized'
FROM source
WHERE target.id = source.id;

UPDATE upd_target AS target
SET label = sibling.label || '_self'
FROM upd_target AS sibling
WHERE target.id = sibling.id AND target.id = 2;

SELECT id, label FROM upd_target ORDER BY id;

-- Disabling optional CustomScans selects a native target SeqScan. ModifyTable
-- still supplies its row identity binding and OCC context.
SET lagodb.customscan_mode = 'off';
UPDATE upd_target SET label = label || '_seqscan' WHERE id = 1;
DELETE FROM upd_target WHERE id = 3;
RESET lagodb.customscan_mode;

SELECT id, label FROM upd_target ORDER BY id;

--
-- TM_SelfModified semantics on CustomScan target path
--

-- A nested SPI command uses a different CommandId and ModifyState. The outer
-- command must therefore receive PostgreSQL's triggered-data-change error,
-- not silently treat the nested mutation as its own duplicate match.
CREATE FUNCTION self_update_before()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.label IN ('outer_update', 'outer_merge') THEN
        EXECUTE format(
            'UPDATE %I.%I SET label = $1 WHERE id = $2',
            TG_TABLE_SCHEMA,
            TG_TABLE_NAME
        ) USING 'trigger_update', OLD.id;
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION self_delete_before()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    EXECUTE format(
        'UPDATE %I.%I SET label = $1 WHERE id = $2',
        TG_TABLE_SCHEMA,
        TG_TABLE_NAME
    ) USING 'trigger_delete', OLD.id;
    RETURN OLD;
END;
$$;

-- A nested SPI command that changes another physical row in the same data
-- file must succeed. Duplicate detection is row-level, not file-level.
CREATE FUNCTION update_different_row_before()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.label = 'outer_different' THEN
        EXECUTE format(
            'UPDATE %I.%I SET label = $1 WHERE id = $2',
            TG_TABLE_SCHEMA,
            TG_TABLE_NAME
        ) USING 'nested_different', OLD.id + 1;
    END IF;
    RETURN NEW;
END;
$$;

SET lagodb.customscan_mode = 'force';

CREATE TABLE force_target (
    id integer,
    label text
) USING iceberg;

INSERT INTO force_target VALUES
    (1, 'original_update'),
    (2, 'original_delete'),
    (3, 'ordinary_update'),
    (4, 'ordinary_delete');

SELECT metadata_location AS force_before_error
FROM iceberg.iceberg_metadata
WHERE relid = 'force_target'::regclass \gset

-- Force the first MERGE UPDATE action through the Arrow/Parquet flush path
-- before the duplicate target identity raises an error. The failed statement
-- must publish neither its appended data nor its position delete.
SET iceberg.mutation_buffer_flush_mb = 1;
MERGE INTO force_target AS target
USING (VALUES
    (1, repeat('x', 1100000)),
    (1, repeat('y', 1100000))
) AS source(id, label)
ON target.id = source.id
WHEN MATCHED THEN
    UPDATE SET label = source.label;
RESET iceberg.mutation_buffer_flush_mb;

SELECT id, label, length(label) FROM force_target WHERE id = 1;
SELECT metadata_location = :'force_before_error' AS metadata_unchanged
FROM iceberg.iceberg_metadata
WHERE relid = 'force_target'::regclass;

MERGE INTO force_target AS target
USING (VALUES (2), (2)) AS source(id)
ON target.id = source.id
WHEN MATCHED THEN
    DELETE;

SELECT id, label FROM force_target WHERE id = 2;
SELECT metadata_location = :'force_before_error' AS metadata_unchanged
FROM iceberg.iceberg_metadata
WHERE relid = 'force_target'::regclass;

-- Ordinary join UPDATE/DELETE ignore duplicate matches to the same target row.
UPDATE force_target AS target
SET label = source.label
FROM (VALUES (3, 'updated_once'), (3, 'updated_once')) AS source(id, label)
WHERE target.id = source.id
RETURNING target.id;

DELETE FROM force_target AS target
USING (VALUES (4), (4)) AS source(id)
WHERE target.id = source.id
RETURNING target.id;

SELECT id, label FROM force_target ORDER BY id;

INSERT INTO force_target VALUES
    (5, 'trigger_update_original'),
    (6, 'trigger_delete_original'),
    (7, 'trigger_merge_original'),
    (8, 'sibling_original'),
    (9, 'different_outer_original'),
    (10, 'different_nested_original');

SELECT metadata_location AS force_before_trigger
FROM iceberg.iceberg_metadata
WHERE relid = 'force_target'::regclass \gset

CREATE TRIGGER force_self_update
BEFORE UPDATE ON force_target
FOR EACH ROW EXECUTE FUNCTION self_update_before();

CREATE TRIGGER force_self_delete
BEFORE DELETE ON force_target
FOR EACH ROW EXECUTE FUNCTION self_delete_before();

CREATE TRIGGER force_update_different
BEFORE UPDATE ON force_target
FOR EACH ROW EXECUTE FUNCTION update_different_row_before();

UPDATE force_target SET label = 'outer_update' WHERE id = 5;
DELETE FROM force_target WHERE id = 6;
MERGE INTO force_target AS target
USING (VALUES (7)) AS source(id)
ON target.id = source.id
WHEN MATCHED THEN UPDATE SET label = 'outer_merge';

SELECT id, label
FROM force_target
WHERE id BETWEEN 5 AND 7
ORDER BY id;

SELECT metadata_location = :'force_before_trigger' AS metadata_unchanged
FROM iceberg.iceberg_metadata
WHERE relid = 'force_target'::regclass;

UPDATE force_target SET label = 'outer_different' WHERE id = 9;
SELECT id, label
FROM force_target
WHERE id IN (9, 10)
ORDER BY id;

-- Two sibling ModifyTable nodes use separate IcebergModifyState values but
-- the same PostgreSQL command ID. Exactly one action may affect the row.
WITH first_update AS (
    UPDATE force_target
    SET label = 'sibling_first'
    WHERE id = 8
    RETURNING id
), second_update AS (
    UPDATE force_target
    SET label = 'sibling_second'
    WHERE id = 8
    RETURNING id
)
SELECT count(*) AS changed_rows
FROM (
    SELECT id FROM first_update
    UNION ALL
    SELECT id FROM second_update
) AS changed;

SELECT count(*) AS rows,
       bool_and(label IN ('sibling_first', 'sibling_second')) AS valid_winner
FROM force_target
WHERE id = 8;

-- A claim made in an aborted savepoint must not poison the replacement
-- command that subsequently sees the original physical row.
BEGIN;
SAVEPOINT row_claim;
UPDATE force_target SET label = 'rolled_back' WHERE id = 5;
ROLLBACK TO SAVEPOINT row_claim;
UPDATE force_target SET label = 'after_rollback' WHERE id = 5;
COMMIT;

SELECT id, label FROM force_target WHERE id = 5;
RESET lagodb.customscan_mode;

--
-- TM_SelfModified semantics on native SeqScan target path
--

-- Repeat representative cases on a native target SeqScan so both ModifyTable
-- executors (forked CustomScan and native PG) exercise the same TM_SelfModified
-- conversion without repeating the 1 MiB buffer flush.
SET lagodb.customscan_mode = 'off';

CREATE TABLE seqscan_target (
    id integer,
    label text
) USING iceberg;

INSERT INTO seqscan_target VALUES
    (1, 'original_update'),
    (3, 'ordinary_update'),
    (4, 'ordinary_delete');

SELECT metadata_location AS seqscan_before_error
FROM iceberg.iceberg_metadata
WHERE relid = 'seqscan_target'::regclass \gset

MERGE INTO seqscan_target AS target
USING (VALUES (1, 'first'), (1, 'second')) AS source(id, label)
ON target.id = source.id
WHEN MATCHED THEN
    UPDATE SET label = source.label;

SELECT id, label FROM seqscan_target WHERE id = 1;
SELECT metadata_location = :'seqscan_before_error' AS metadata_unchanged
FROM iceberg.iceberg_metadata
WHERE relid = 'seqscan_target'::regclass;

UPDATE seqscan_target AS target
SET label = source.label
FROM (VALUES (3, 'updated_once'), (3, 'updated_once')) AS source(id, label)
WHERE target.id = source.id
RETURNING target.id;

DELETE FROM seqscan_target AS target
USING (VALUES (4), (4)) AS source(id)
WHERE target.id = source.id
RETURNING target.id;

SELECT id, label FROM seqscan_target ORDER BY id;

INSERT INTO seqscan_target VALUES
    (5, 'trigger_update_original'),
    (8, 'different_outer_original'),
    (9, 'different_nested_original');

SELECT metadata_location AS seqscan_before_trigger
FROM iceberg.iceberg_metadata
WHERE relid = 'seqscan_target'::regclass \gset

CREATE TRIGGER seqscan_self_update
BEFORE UPDATE ON seqscan_target
FOR EACH ROW EXECUTE FUNCTION self_update_before();

CREATE TRIGGER seqscan_update_different
BEFORE UPDATE ON seqscan_target
FOR EACH ROW EXECUTE FUNCTION update_different_row_before();

UPDATE seqscan_target SET label = 'outer_update' WHERE id = 5;
SELECT id, label FROM seqscan_target WHERE id = 5;
SELECT metadata_location = :'seqscan_before_trigger' AS metadata_unchanged
FROM iceberg.iceberg_metadata
WHERE relid = 'seqscan_target'::regclass;

UPDATE seqscan_target SET label = 'outer_different' WHERE id = 8;
SELECT id, label
FROM seqscan_target
WHERE id IN (8, 9)
ORDER BY id;

RESET lagodb.customscan_mode;

--
-- COPY into an inheritance parent
--

-- COPY writes only to the named inheritance parent, never routing rows to
-- child tables.
CREATE TABLE copy_inh_parent (
    k integer,
    v integer
) USING iceberg;
CREATE TABLE copy_inh_child () INHERITS (copy_inh_parent) USING iceberg;

COPY copy_inh_parent FROM stdin;
1	10
2	20
\.
INSERT INTO copy_inh_child VALUES (3, 30);

SELECT k, v FROM ONLY copy_inh_parent ORDER BY k;
SELECT k, v FROM ONLY copy_inh_child ORDER BY k;
SELECT k, v FROM copy_inh_parent ORDER BY k;

--
-- Cleanup
--

RESET search_path;

DROP SCHEMA iceberg_writes_test CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
