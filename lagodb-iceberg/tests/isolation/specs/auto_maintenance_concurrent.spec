# Background iceberg_maintenance worker concurrency against foreground locks:
# - While a foreground session holds ShareUpdateExclusiveLock on a due table,
#   the worker does not block or run compaction, and defers maintenance_due_at
#   (observable via maintenance_due_at > clock_timestamp() without production
#   instrumentation distinguishing lock-skip from generic deferral).
# - Once the lock is released, the next scheduled cycle compacts the table,
#   clears maintenance_due_at, and preserves all rows.

setup
{
  CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;
  CREATE SCHEMA IF NOT EXISTS auto_maintenance_iso;

  CREATE TABLE auto_maintenance_iso.t (id integer)
  USING iceberg WITH (
    autovacuum_enabled = off,
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
  );
  INSERT INTO auto_maintenance_iso.t VALUES (1);
  INSERT INTO auto_maintenance_iso.t VALUES (2);
  INSERT INTO auto_maintenance_iso.t VALUES (3);
  INSERT INTO auto_maintenance_iso.t VALUES (4);
  INSERT INTO auto_maintenance_iso.t VALUES (5);
  INSERT INTO auto_maintenance_iso.t VALUES (6);

  CREATE FUNCTION auto_maintenance_iso.wait_for_due(
    rel regclass,
    expect_deferred boolean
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
                WHEN expect_deferred THEN maintenance_due_at > clock_timestamp()
                ELSE maintenance_due_at IS NULL
              END
      );
      IF clock_timestamp() >= deadline THEN
        RAISE EXCEPTION 'automatic maintenance timed out (expect_deferred=%)',
          expect_deferred;
      END IF;
      PERFORM pg_sleep(0.1);
    END LOOP;
  END
  $$;
}

# Clear setup-stamped maintenance_due_at in a separate transaction after
# Iceberg pre-commit publication so the worker stays idle until s2_schedule.
setup
{
  UPDATE iceberg.iceberg_metadata
  SET maintenance_due_at = NULL
  WHERE relid = 'auto_maintenance_iso.t'::regclass;
}

teardown
{
  DROP SCHEMA IF EXISTS auto_maintenance_iso CASCADE;
}

session s1
step s1_begin  { BEGIN; }
step s1_commit { COMMIT; }
step s1_lock   { LOCK TABLE auto_maintenance_iso.t IN SHARE UPDATE EXCLUSIVE MODE; }

session s2
step s2_schedule
{
  UPDATE iceberg.iceberg_metadata
  SET maintenance_due_at = '-infinity'
  WHERE relid = 'auto_maintenance_iso.t'::regclass;
  SELECT lagodb.request_worker_wakeup(
    'lagodb_iceberg', 'iceberg_maintenance'
  );
}
step s2_wait_deferred   { SELECT auto_maintenance_iso.wait_for_due('auto_maintenance_iso.t', true); }
step s2_verify_uncompacted
{
  SELECT current_data_objects
  FROM lagodb.table_maintenance_stats('auto_maintenance_iso.t');
}
step s2_wait_maintained { SELECT auto_maintenance_iso.wait_for_due('auto_maintenance_iso.t', false); }
step s2_verify
{
  SELECT current_data_objects
  FROM lagodb.table_maintenance_stats('auto_maintenance_iso.t');
  SELECT maintenance_due_at
  FROM iceberg.iceberg_metadata
  WHERE relid = 'auto_maintenance_iso.t'::regclass;
  SELECT array_agg(id ORDER BY id) AS ids
  FROM auto_maintenance_iso.t;
}

# While s1 holds ShareUpdateExclusiveLock, the worker defers maintenance_due_at
# instead of blocking; once s1 commits, the next wakeup compacts the table.
permutation
  s1_begin s1_lock
  s2_schedule s2_wait_deferred s2_verify_uncompacted
  s1_commit
  s2_schedule s2_wait_maintained s2_verify
