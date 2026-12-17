# SERIALIZABLE snapshot reads across a concurrent local TRUNCATE:
# - Local TRUNCATE replaces the relation's storage root even for an older
#   transaction snapshot (matching PostgreSQL's non-MVCC TRUNCATE contract).
# - Across TableAM SeqScan, CustomScan, and QueryOffload, the reader must not
#   reopen the retired directory or expose post-TRUNCATE rows from another
#   writer, while still overlaying its own later writes.
# - Ordinary writes on an untruncated control table retain full MVCC isolation.

setup
{
  CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;
  CREATE SCHEMA IF NOT EXISTS truncate_snapshot_iso;

  CREATE TABLE truncate_snapshot_iso.anchor (id integer);
  INSERT INTO truncate_snapshot_iso.anchor VALUES (1);

  CREATE TABLE truncate_snapshot_iso.t (id integer) USING iceberg
    WITH (autovacuum_enabled = off);
  INSERT INTO truncate_snapshot_iso.t VALUES (1);

  CREATE TABLE truncate_snapshot_iso.parted (id integer)
    PARTITION BY LIST (id) USING iceberg
    WITH (autovacuum_enabled = off);
  INSERT INTO truncate_snapshot_iso.parted VALUES (1);

  CREATE TABLE truncate_snapshot_iso.control (id integer) USING iceberg
    WITH (autovacuum_enabled = off);
  INSERT INTO truncate_snapshot_iso.control VALUES (1);
}

teardown
{
  DROP SCHEMA IF EXISTS truncate_snapshot_iso CASCADE;
}

session r
setup    { SET max_parallel_workers_per_gather = 0; }
step r_am          { SET lagodb.customscan_mode = 'off'; SET lagodb.query_offload_mode = 'off'; }
step r_custom      { SET lagodb.customscan_mode = 'force'; SET lagodb.query_offload_mode = 'off'; }
step r_offload     { SET lagodb.customscan_mode = 'off'; SET lagodb.query_offload_mode = 'force'; }
step r_begin       { BEGIN ISOLATION LEVEL SERIALIZABLE; }
step r_snapshot    { SELECT id FROM truncate_snapshot_iso.anchor; }
step r_read_t      { SELECT id FROM truncate_snapshot_iso.t ORDER BY id; }
step r_read_parted { SELECT id FROM truncate_snapshot_iso.parted ORDER BY id; }
step r_read_ctrl   { SELECT id FROM truncate_snapshot_iso.control ORDER BY id; }
# Plain single-table scans stay on CustomScan/TableAM; GROUP BY enters QueryOffload.
step r_read_t_offload
{
  SELECT id, count(*) AS rows
  FROM truncate_snapshot_iso.t
  GROUP BY id
  ORDER BY id;
}
step r_explain_t_offload
{
  EXPLAIN (COSTS OFF)
  SELECT id, count(*) AS rows
  FROM truncate_snapshot_iso.t
  GROUP BY id
  ORDER BY id;
}
step r_read_parted_offload
{
  SELECT id, count(*) AS rows
  FROM truncate_snapshot_iso.parted
  GROUP BY id
  ORDER BY id;
}
step r_read_ctrl_offload
{
  SELECT id, count(*) AS rows
  FROM truncate_snapshot_iso.control
  GROUP BY id
  ORDER BY id;
}
step r_own_write
{
  INSERT INTO truncate_snapshot_iso.t VALUES (3);
  INSERT INTO truncate_snapshot_iso.parted VALUES (3);
}
step r_rollback    { ROLLBACK; }
teardown
{
  RESET lagodb.customscan_mode;
  RESET lagodb.query_offload_mode;
  RESET max_parallel_workers_per_gather;
}

session w
step w_replace
{
  TRUNCATE truncate_snapshot_iso.t, truncate_snapshot_iso.parted;
  INSERT INTO truncate_snapshot_iso.t VALUES (2);
  INSERT INTO truncate_snapshot_iso.parted VALUES (2);
  INSERT INTO truncate_snapshot_iso.control VALUES (2);
}

# TableAM SeqScan: older snapshot sees empty truncated baseline, own overlay,
# and unchanged control table; fresh read after rollback sees writer's row 2.
permutation
  r_am r_begin r_snapshot w_replace
  r_read_t r_read_parted r_read_ctrl
  r_own_write r_read_t r_read_parted
  r_rollback r_read_t r_read_parted

# CustomScan: older snapshot sees empty truncated baseline, own overlay,
# and unchanged control table; fresh read after rollback sees writer's row 2.
permutation
  r_custom r_begin r_snapshot w_replace
  r_read_t r_read_parted r_read_ctrl
  r_own_write r_read_t r_read_parted
  r_rollback r_read_t r_read_parted

# QueryOffload: older snapshot sees empty truncated baseline, own overlay,
# and unchanged control table; fresh read after rollback sees writer's row 2.
permutation
  r_offload r_explain_t_offload
  r_begin r_snapshot w_replace
  r_read_t_offload r_read_parted_offload r_read_ctrl_offload
  r_own_write r_read_t_offload r_read_parted_offload
  r_rollback r_read_t_offload r_read_parted_offload
