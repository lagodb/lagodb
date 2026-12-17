# Snapshot visibility of a table created concurrently after the reader's data
# snapshot:
# - PostgreSQL catalogs can resolve a table created after a reader's snapshot;
#   its committed baseline under that older snapshot is empty (not an error),
#   while the reader's own later writes remain visible through its overlay.
# - Verified under SERIALIZABLE across TableAM SeqScan, CustomScan, and
#   QueryOffload, plus under READ COMMITTED when a STABLE read-only SPI query
#   retains the outer statement snapshot across an anchor lock wait.

setup
{
  CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;
  CREATE SCHEMA IF NOT EXISTS created_table_snapshot_iso;

  CREATE TABLE created_table_snapshot_iso.anchor (id integer);
  INSERT INTO created_table_snapshot_iso.anchor VALUES (1);

  -- Read-only SPI retains the outer READ COMMITTED statement snapshot. The
  -- anchor lock lets the writer publish the new table before dynamic lookup.
  CREATE FUNCTION created_table_snapshot_iso.count_created_table()
  RETURNS bigint
  LANGUAGE plpgsql STABLE AS $$
  DECLARE
    rows bigint;
  BEGIN
    PERFORM id FROM created_table_snapshot_iso.anchor;
    EXECUTE 'SELECT count(*) FROM created_table_snapshot_iso.t' INTO rows;
    RETURN rows;
  END;
  $$;
}

teardown
{
  DROP SCHEMA IF EXISTS created_table_snapshot_iso CASCADE;
}

session r
setup    { SET max_parallel_workers_per_gather = 0; }
step r_am          { SET lagodb.customscan_mode = 'off'; SET lagodb.query_offload_mode = 'off'; }
step r_custom      { SET lagodb.customscan_mode = 'force'; SET lagodb.query_offload_mode = 'off'; }
step r_offload     { SET lagodb.customscan_mode = 'off'; SET lagodb.query_offload_mode = 'force'; }
step r_begin       { BEGIN ISOLATION LEVEL SERIALIZABLE; }
step r_snapshot    { SELECT id FROM created_table_snapshot_iso.anchor; }
step r_read        { SELECT id FROM created_table_snapshot_iso.t WHERE id >= 1 ORDER BY id; }
# Plain single-table scans stay on CustomScan/TableAM; GROUP BY enters QueryOffload.
step r_read_offload
{
  SELECT id, count(*) AS rows
  FROM created_table_snapshot_iso.t
  WHERE id >= 1
  GROUP BY id
  ORDER BY id;
}
step r_explain_offload
{
  EXPLAIN (COSTS OFF)
  SELECT id, count(*) AS rows
  FROM created_table_snapshot_iso.t
  WHERE id >= 1
  GROUP BY id
  ORDER BY id;
}
step r_own_write   { INSERT INTO created_table_snapshot_iso.t VALUES (2); }
step r_rollback    { ROLLBACK; }
step r_stable_read { SELECT created_table_snapshot_iso.count_created_table() AS rows; }
step r_fresh_count { SELECT count(*) AS rows FROM created_table_snapshot_iso.t; }
teardown
{
  RESET lagodb.customscan_mode;
  RESET lagodb.query_offload_mode;
  RESET max_parallel_workers_per_gather;
}

session w
step w_lock_anchor { BEGIN; LOCK TABLE created_table_snapshot_iso.anchor IN ACCESS EXCLUSIVE MODE; }
step w_create
{
  CREATE TABLE created_table_snapshot_iso.t (id integer)
    USING iceberg WITH (autovacuum_enabled = off);
  INSERT INTO created_table_snapshot_iso.t VALUES (1);
}
step w_publish     { COMMIT; }

# TableAM SeqScan: older SERIALIZABLE snapshot sees empty baseline and own write.
permutation r_am r_begin r_snapshot w_create r_read r_own_write r_read r_rollback r_read

# CustomScan: older SERIALIZABLE snapshot sees empty baseline and own write.
permutation r_custom r_begin r_snapshot w_create r_read r_own_write r_read r_rollback r_read

# QueryOffload: older SERIALIZABLE snapshot sees empty baseline and own write.
permutation
  r_offload r_begin r_snapshot w_create
  r_read_offload r_explain_offload
  r_own_write r_read_offload
  r_rollback r_read_offload

# QueryOffload + STABLE SPI: outer READ COMMITTED statement snapshot frozen
# before the anchor lock wait sees empty baseline; next query sees row 1.
permutation r_offload w_lock_anchor r_stable_read w_create w_publish r_fresh_count
