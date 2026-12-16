--
-- TRIGGERS
--
-- Managed Iceberg trigger-visible row images and query-level TriggerRowStore
-- behavior: sibling ModifyTable sharing, nested SPI triggers, disabled and
-- WHEN-filtered rows, work_mem tuplestore spilling and SPI/savepoint error
-- teardown, CustomScan mode parity, BEFORE/AFTER INSERT/UPDATE/DELETE and
-- COPY row/statement triggers, deferrable AFTER ROW rejection, and transition
-- tables (REFERENCING OLD TABLE / NEW TABLE).
--
-- Scope vs. sibling regression suites:
--   * triggers.sql covers BEFORE/AFTER row and statement triggers,
--     TriggerRowStore ownership/spilling/cleanup, COPY triggers, deferrable
--     trigger rejection, and transition tables on managed Iceberg tables.
--   * transactional_writes.sql covers DML/COPY frame aborts, same-transaction
--     RowDelta visibility, cursors, and nested SPI CID ordering.
--   * iceberg_writes.sql covers basic INSERT/UPDATE/DELETE/COPY write paths.
--   * iceberg_fdw_writes.sql covers foreign Iceberg table writes.
--

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA triggers_test;
SET search_path = triggers_test, public;

-- ============================================================================
-- Query-level TriggerRowStore ownership, routing, and conditional triggers.
-- ============================================================================

SET lagodb.customscan_mode = 'force';

CREATE TABLE target (
    id integer,
    label text
) USING iceberg;
CREATE TABLE audit (
    id integer,
    old_label text,
    new_label text
);

CREATE FUNCTION audit_update()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO audit
    VALUES (NEW.id, OLD.label, NEW.label);
    RETURN NULL;
END;
$$;
CREATE TRIGGER target_audit
AFTER UPDATE ON target
FOR EACH ROW EXECUTE FUNCTION audit_update();

INSERT INTO target VALUES
    (1, 'old_1'), (2, 'old_2'), (3, 'old_3'), (4, 'old_4');

-- Sibling ModifyTable nodes for one relation share one query-level store
-- without allowing OLD/NEW identities to cross between their result states.
WITH first_update AS (
    UPDATE target
    SET label = 'cte_1'
    WHERE id = 1
    RETURNING id
), second_update AS (
    UPDATE target
    SET label = 'cte_2'
    WHERE id = 2
    RETURNING id
)
SELECT count(*) AS changed_rows
FROM (
    SELECT id FROM first_update
    UNION ALL
    SELECT id FROM second_update
) AS changed;

SELECT id, old_label, new_label
FROM audit
ORDER BY id;

TRUNCATE audit;

-- The outer query store remains routable while an AFTER trigger runs a nested
-- SPI UPDATE that creates another query store for the same relation.
CREATE FUNCTION nested_update()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.id = 3 AND NEW.label = 'outer_3' THEN
        UPDATE target
        SET label = 'nested_4'
        WHERE id = 4;
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER target_nested
AFTER UPDATE ON target
FOR EACH ROW EXECUTE FUNCTION nested_update();

UPDATE target SET label = 'outer_3' WHERE id = 3;

SELECT id, label
FROM target
WHERE id IN (3, 4)
ORDER BY id;
SELECT id, old_label, new_label
FROM audit
ORDER BY id;

-- Disabled and WHEN=false events must not fire. A later matching row in the
-- same UPDATE verifies that the tuplestore skips preserved, unused rows.
CREATE TABLE conditional_target (
    id integer,
    label text
) USING iceberg;
CREATE TABLE conditional_audit (
    trigger_name text,
    id integer,
    label text
);

CREATE FUNCTION audit_conditional()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO conditional_audit
    VALUES (TG_NAME, NEW.id, NEW.label);
    RETURN NULL;
END;
$$;
CREATE TRIGGER conditional_when
AFTER UPDATE ON conditional_target
FOR EACH ROW WHEN (NEW.label = 'fire')
EXECUTE FUNCTION audit_conditional();
CREATE TRIGGER conditional_disabled
AFTER UPDATE ON conditional_target
FOR EACH ROW EXECUTE FUNCTION audit_conditional();
ALTER TABLE conditional_target DISABLE TRIGGER conditional_disabled;

INSERT INTO conditional_target VALUES (1, 'old_1'), (2, 'old_2');
UPDATE conditional_target
SET label = CASE id WHEN 1 THEN 'skip' ELSE 'fire' END;

SELECT trigger_name, id, label
FROM conditional_audit
ORDER BY trigger_name, id;

-- ============================================================================
-- work_mem tuplestore spilling and SPI / savepoint error teardown.
-- ============================================================================

-- work_mem is smaller than the retained OLD/NEW rows so the PostgreSQL
-- tuplestore must spill to disk.
SET work_mem = '64kB';

CREATE TABLE spill_target (
    id integer,
    payload text
) USING iceberg;
CREATE TABLE spill_audit (
    id integer,
    old_length integer,
    new_length integer
);

CREATE FUNCTION audit_spill()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO spill_audit
    VALUES (NEW.id, length(OLD.payload), length(NEW.payload));
    RETURN NULL;
END;
$$;
CREATE TRIGGER spill_audit
AFTER UPDATE ON spill_target
FOR EACH ROW EXECUTE FUNCTION audit_spill();

INSERT INTO spill_target
SELECT id, repeat('x', 8192)
FROM generate_series(1, 80) AS id;

-- SPI subtransaction cleanup must detach spilled trigger rows before SPI
-- destroys executor memory, even after ModifyTable finished and its AFTER
-- trigger raised an error.
ALTER TABLE spill_audit
ADD CONSTRAINT reject_spill_update CHECK (new_length <= 8192);
DO $$
BEGIN
    UPDATE spill_target SET payload = payload || 'y';
    RAISE EXCEPTION 'expected AFTER trigger constraint failure';
EXCEPTION
    WHEN check_violation THEN
        NULL;
END;
$$;

SELECT count(*) AS rows,
       min(length(payload)) AS min_len,
       max(length(payload)) AS max_len,
       (SELECT count(*) FROM spill_audit) AS audit_rows
FROM spill_target;

ALTER TABLE spill_audit DROP CONSTRAINT reject_spill_update;
UPDATE spill_target SET payload = payload || 'y';
SELECT count(*) AS audit_rows,
       min(old_length) AS min_old_len,
       max(new_length) AS max_new_len
FROM spill_audit;

-- COPY stores tokens with spilled rows, including rows skipped by WHEN.
-- Two triggers reuse each selected row, with a nested COPY between them using
-- a separate COPY owner.
SELECT '/tmp/iceberg_regress_trigger_copy_' || pg_backend_pid()
       AS copy_trigger_input
\gset
\set copy_trigger_nested :copy_trigger_input '.nested'
\setenv LAGODB_REGRESS_TRIGGER_COPY_INPUT :copy_trigger_input
\setenv LAGODB_REGRESS_TRIGGER_COPY_NESTED :copy_trigger_nested

COPY (SELECT id, CASE WHEN id <> 89 THEN repeat('c', 8192 + id) END
      FROM generate_series(81, 160) AS id)
TO :'copy_trigger_input';
COPY (SELECT -1, repeat('n', 4096)) TO :'copy_trigger_nested';

TRUNCATE spill_audit;
DROP TRIGGER spill_audit ON spill_target;

CREATE TRIGGER spill_copy_a
AFTER INSERT ON spill_target
FOR EACH ROW WHEN (NEW.id < 0 OR NEW.id % 2 = 1)
EXECUTE FUNCTION audit_spill();

CREATE FUNCTION nested_copy()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    EXECUTE format('COPY spill_target FROM %L', TG_ARGV[0]);
    RETURN NULL;
END;
$$;
CREATE TRIGGER spill_copy_nested
AFTER INSERT ON spill_target
FOR EACH ROW WHEN (NEW.id = 81)
EXECUTE FUNCTION nested_copy(:'copy_trigger_nested');

CREATE TRIGGER spill_copy_z
AFTER INSERT ON spill_target
FOR EACH ROW WHEN (NEW.id < 0 OR NEW.id % 2 = 1)
EXECUTE FUNCTION audit_spill();

COPY spill_target FROM :'copy_trigger_input';
SELECT count(*) AS distinct_ids,
       min(id) AS min_id,
       max(id) AS max_id,
       sum(id) AS id_sum,
       count(*) FILTER (WHERE id > 0 AND id % 2 = 0) AS even_ids,
       min(copies) AS min_copies,
       max(copies) AS max_copies,
       count(*) FILTER (WHERE NOT correct_length) AS bad_lengths
FROM (
    SELECT id, count(*) AS copies,
           bool_and(new_length IS NOT DISTINCT FROM
                    CASE WHEN id = -1 THEN 4096
                         WHEN id <> 89 THEN 8192 + id END) AS correct_length
    FROM spill_audit
    GROUP BY id
) AS audited_rows;

-- An AFTER-trigger error must release spilled COPY state on savepoint
-- rollback; retrying in the same transaction must not reuse the failed store.
TRUNCATE spill_audit;
ALTER TABLE spill_audit
ADD CONSTRAINT reject_copy_row CHECK (id <> 101);
BEGIN;
SAVEPOINT failed_copy;
COPY spill_target FROM :'copy_trigger_input';
ROLLBACK TO SAVEPOINT failed_copy;
ALTER TABLE spill_audit DROP CONSTRAINT reject_copy_row;
COPY spill_target FROM :'copy_trigger_input';
COMMIT;

SELECT count(*) AS distinct_ids,
       min(id) AS min_id,
       max(id) AS max_id,
       sum(id) AS id_sum,
       count(*) FILTER (WHERE id > 0 AND id % 2 = 0) AS even_ids,
       min(copies) AS min_copies,
       max(copies) AS max_copies,
       count(*) FILTER (WHERE NOT correct_length) AS bad_lengths
FROM (
    SELECT id, count(*) AS copies,
           bool_and(new_length IS NOT DISTINCT FROM
                    CASE WHEN id = -1 THEN 4096
                         WHEN id <> 89 THEN 8192 + id END) AS correct_length
    FROM spill_audit
    GROUP BY id
) AS audited_rows;

RESET work_mem;

-- ============================================================================
-- CustomScan mode parity for AFTER-trigger materialization.
-- ============================================================================

CREATE TABLE force_target (
    id integer,
    label text
) USING iceberg;
CREATE TABLE seq_target (
    id integer,
    label text
) USING iceberg;
CREATE TABLE parity_audit (
    table_name text,
    old_label text,
    new_label text
);

CREATE FUNCTION audit_parity()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO parity_audit
    VALUES (TG_TABLE_NAME, OLD.label, NEW.label);
    RETURN NULL;
END;
$$;
CREATE TRIGGER force_audit
AFTER UPDATE ON force_target
FOR EACH ROW EXECUTE FUNCTION audit_parity();
CREATE TRIGGER seq_audit
AFTER UPDATE ON seq_target
FOR EACH ROW EXECUTE FUNCTION audit_parity();

INSERT INTO force_target VALUES (1, 'old');
INSERT INTO seq_target VALUES (1, 'old');
UPDATE force_target SET label = 'new' WHERE id = 1;
SET lagodb.customscan_mode = 'off';
UPDATE seq_target SET label = 'new' WHERE id = 1;
RESET lagodb.customscan_mode;

SELECT table_name, old_label, new_label
FROM parity_audit
ORDER BY table_name;

-- ============================================================================
-- BEFORE/AFTER row and statement triggers, COPY triggers, and deferrable guards.
-- ============================================================================

-- Trigger/SPI nested DML owns a nested Custom ModifyTable execution.
CREATE TABLE trigger_src (
    id integer
) USING iceberg;
CREATE TABLE trigger_audit (
    id integer,
    note text
) USING iceberg;

CREATE FUNCTION audit_insert()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO trigger_audit VALUES (NEW.id, 'inserted');
    RETURN NEW;
END;
$$;
CREATE TRIGGER trigger_src_bi
BEFORE INSERT ON trigger_src
FOR EACH ROW EXECUTE FUNCTION audit_insert();

INSERT INTO trigger_src VALUES (7), (8);
SELECT id FROM trigger_src ORDER BY id;
SELECT id, note FROM trigger_audit ORDER BY id;

-- OLD/NEW trigger slots and RETURNING use PostgreSQL wholerow and the final
-- trigger-adjusted NEW row without a physical-row fetch.
CREATE TABLE trigger_ud (
    id integer,
    label text
) USING iceberg;
CREATE TABLE trigger_ud_audit (
    action text,
    id integer,
    old_label text,
    new_label text
) USING iceberg;
CREATE TABLE trigger_ud_after_audit (
    action text,
    old_label text,
    new_label text
);

CREATE FUNCTION audit_update_delete()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO trigger_ud_audit
        VALUES ('update', OLD.id, OLD.label, NEW.label);
        NEW.label := NEW.label || '_trigger';
        RETURN NEW;
    END IF;
    INSERT INTO trigger_ud_audit
    VALUES ('delete', OLD.id, OLD.label, NULL);
    RETURN OLD;
END;
$$;
CREATE TRIGGER trigger_ud_bud
BEFORE UPDATE OR DELETE ON trigger_ud
FOR EACH ROW EXECUTE FUNCTION audit_update_delete();

CREATE FUNCTION audit_after_write()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO trigger_ud_after_audit
        VALUES ('insert', NULL, NEW.label);
    ELSIF TG_OP = 'UPDATE' THEN
        INSERT INTO trigger_ud_after_audit
        VALUES ('update', OLD.label, NEW.label);
    ELSE
        INSERT INTO trigger_ud_after_audit
        VALUES ('delete', OLD.label, NULL);
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER trigger_ud_aiud
AFTER INSERT OR UPDATE OR DELETE ON trigger_ud
FOR EACH ROW EXECUTE FUNCTION audit_after_write();

INSERT INTO trigger_ud VALUES (1, 'old');
UPDATE trigger_ud
SET label = 'new'
WHERE id = 1
RETURNING id, label;
DELETE FROM trigger_ud
WHERE id = 1
RETURNING id, label;
SELECT action, id, old_label, new_label FROM trigger_ud_audit ORDER BY action;
SELECT action, old_label, new_label FROM trigger_ud_after_audit ORDER BY action;

-- A BEFORE trigger forces single-row COPY. AFTER sees the adjusted NEW row;
-- a suppressed row must not produce an event.
CREATE FUNCTION adjust_copy_row()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.id < 0 THEN RETURN NULL; END IF;
    NEW.label := NEW.label || '_copy';
    RETURN NEW;
END;
$$;
CREATE TRIGGER copy_before
BEFORE INSERT ON trigger_ud
FOR EACH ROW EXECUTE FUNCTION adjust_copy_row();

TRUNCATE trigger_ud_after_audit;
COPY trigger_ud FROM stdin;
2	input
-1	suppressed
\.
SELECT new_label FROM trigger_ud_after_audit;

-- COPY enforces the same statement-lifetime restriction as ModifyTable.
CREATE CONSTRAINT TRIGGER copy_deferred
AFTER INSERT ON trigger_ud
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION audit_after_write();
COPY trigger_ud FROM stdin;
3	deferred
\.
DROP TRIGGER copy_deferred ON trigger_ud;

-- Standard Iceberg COPY publishes before both kinds of AFTER event while row
-- images survive nested UPDATE execution.
CREATE TABLE copy_visible (id integer, label text) USING iceberg;
CREATE TABLE copy_visibility_audit (
    event text,
    id integer,
    visible_rows bigint
);

CREATE FUNCTION check_copy_visibility()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_LEVEL = 'ROW' THEN
        INSERT INTO copy_visibility_audit
        SELECT TG_LEVEL, NEW.id, count(*) FROM copy_visible;
        UPDATE copy_visible
        SET label = label || '_after' WHERE id = NEW.id;
    ELSE
        INSERT INTO copy_visibility_audit
        SELECT TG_LEVEL, NULL, count(*) FROM copy_visible;
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER copy_visible_row
AFTER INSERT ON copy_visible
FOR EACH ROW EXECUTE FUNCTION check_copy_visibility();
CREATE TRIGGER copy_visible_statement
AFTER INSERT ON copy_visible
FOR EACH STATEMENT EXECUTE FUNCTION check_copy_visibility();

COPY copy_visible FROM stdin;
1	one
2	two
\.
SELECT event, id, visible_rows
FROM copy_visibility_audit
ORDER BY event, id;

-- Empty COPY still fires its statement trigger without opening an AM writer.
TRUNCATE copy_visibility_audit;
COPY copy_visible FROM stdin;
\.
SELECT event, id, visible_rows FROM copy_visibility_audit;

-- Input shutdown failure after publication and nested trigger writes rolls
-- back all changes cleanly (SQLSTATE only for cross-platform shell wording).
\set VERBOSITY sqlstate
COPY copy_visible FROM PROGRAM 'printf "3\tlate\n"; exit 1';
\set VERBOSITY terse
SELECT id, label FROM copy_visible ORDER BY id;
SELECT count(*) AS audit_rows FROM copy_visibility_audit;

-- Multiple AFTER triggers reuse the same retained OLD/NEW row pair.
CREATE TABLE trigger_multi (
    id integer,
    label text
) USING iceberg;
CREATE TABLE trigger_multi_audit (
    trigger_name text,
    old_label text,
    new_label text
);

CREATE FUNCTION audit_multi()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO trigger_multi_audit
    VALUES (TG_NAME, OLD.label, NEW.label);
    RETURN NULL;
END;
$$;
CREATE TRIGGER trigger_multi_a
AFTER UPDATE ON trigger_multi
FOR EACH ROW EXECUTE FUNCTION audit_multi();
CREATE TRIGGER trigger_multi_b
AFTER UPDATE ON trigger_multi
FOR EACH ROW EXECUTE FUNCTION audit_multi();

INSERT INTO trigger_multi VALUES (1, 'old_1'), (2, 'old_2');
UPDATE trigger_multi SET label = 'new_' || id;
SELECT trigger_name, old_label, new_label
FROM trigger_multi_audit
ORDER BY old_label, trigger_name;

-- Query-local tuple storage rejects deferrable AFTER ROW events explicitly.
CREATE CONSTRAINT TRIGGER trigger_multi_deferred
AFTER UPDATE ON trigger_multi
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION audit_multi();
UPDATE trigger_multi SET label = 'deferred' WHERE id = 1;
DROP TRIGGER trigger_multi_deferred ON trigger_multi;

-- ============================================================================
-- Transition tables (REFERENCING OLD TABLE / NEW TABLE).
-- ============================================================================

CREATE TABLE transition_target (
    id integer,
    label text
) USING iceberg;
CREATE TABLE transition_audit (
    op text,
    id integer,
    old_label text,
    new_label text
);

CREATE FUNCTION audit_transition_insert()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO transition_audit
    SELECT 'insert', id, NULL, label FROM new_rows;
    RETURN NULL;
END;
$$;
CREATE FUNCTION audit_transition_update()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO transition_audit
    SELECT 'update', coalesce(o.id, n.id), o.label, n.label
    FROM old_rows AS o
    FULL JOIN new_rows AS n ON n.id = o.id;
    RETURN NULL;
END;
$$;

CREATE TRIGGER transition_after_insert
AFTER INSERT ON transition_target
REFERENCING NEW TABLE AS new_rows
FOR EACH STATEMENT EXECUTE FUNCTION audit_transition_insert();
CREATE TRIGGER transition_after_update
AFTER UPDATE ON transition_target
REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
FOR EACH STATEMENT EXECUTE FUNCTION audit_transition_update();

COPY transition_target FROM stdin;
1	one
2	two
\.
UPDATE transition_target SET label = label || '_v2';
SELECT op, id, old_label, new_label
FROM transition_audit
ORDER BY op, id, old_label, new_label;

-- ============================================================================
-- Cleanup
-- ============================================================================

RESET search_path;
DROP SCHEMA triggers_test CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
\! rm -f "$LAGODB_REGRESS_TRIGGER_COPY_INPUT" "$LAGODB_REGRESS_TRIGGER_COPY_NESTED"
