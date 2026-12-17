# Read/write concurrency and snapshot visibility across PostgreSQL isolation
# levels and scan entry points:
# - READ COMMITTED hides uncommitted concurrent writes, reveals committed
#   writes on the next statement, and overlays the transaction's own writes.
# - A READ COMMITTED statement that already captured its execution snapshot
#   before waiting on iceberg.iceberg_metadata must not observe rows published
#   during that wait across TableAM SeqScan, CustomScan, and QueryOffload; its
#   next statement must see the new commit.
# - SERIALIZABLE pins a transaction-wide Iceberg snapshot across all three scan
#   entry points: concurrent INSERT/UPDATE commits stay hidden while the
#   transaction's own writes remain visible on top of its frozen baseline.

setup
{
  CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;
  CREATE SCHEMA IF NOT EXISTS read_snapshot_iso;

  CREATE TABLE read_snapshot_iso.t (
    id integer,
    label text
  ) USING iceberg WITH (autovacuum_enabled = off);
  INSERT INTO read_snapshot_iso.t VALUES (1, 'base');
}

teardown
{
  DROP SCHEMA IF EXISTS read_snapshot_iso CASCADE;
}

session r
setup    { SET max_parallel_workers_per_gather = 0; }
step r_am         { SET lagodb.customscan_mode = 'off'; SET lagodb.query_offload_mode = 'off'; }
step r_custom     { SET lagodb.customscan_mode = 'force'; SET lagodb.query_offload_mode = 'off'; }
step r_offload    { SET lagodb.customscan_mode = 'off'; SET lagodb.query_offload_mode = 'force'; }
step r_prepare
{
  PREPARE read_snap AS
    SELECT a.id
    FROM read_snapshot_iso.t a
    JOIN read_snapshot_iso.t b USING (id)
    ORDER BY a.id;
}
# Parameter-free PREPARE uses a generic plan. Warm it outside the transaction
# so planning's catalog locks are released before the writer locks metadata.
step r_exec         { EXECUTE read_snap; }
step r_explain_exec { EXPLAIN (COSTS OFF) EXECUTE read_snap; }
step r_begin_rc     { BEGIN ISOLATION LEVEL READ COMMITTED; }
step r_begin_ser  { BEGIN ISOLATION LEVEL SERIALIZABLE; }
step r_select         { SELECT id, label FROM read_snapshot_iso.t ORDER BY id; }
step r_explain_select { EXPLAIN (COSTS OFF) SELECT id, label FROM read_snapshot_iso.t ORDER BY id; }
# Plain single-table scans stay on CustomScan/TableAM; GROUP BY enters QueryOffload.
step r_select_offload
{
  SELECT id, label, count(*) AS rows
  FROM read_snapshot_iso.t
  GROUP BY id, label
  ORDER BY id;
}
step r_explain_offload
{
  EXPLAIN (COSTS OFF)
  SELECT id, label, count(*) AS rows
  FROM read_snapshot_iso.t
  GROUP BY id, label
  ORDER BY id;
}
step r_own_insert     { INSERT INTO read_snapshot_iso.t VALUES (3, 'r_own'); }
step r_own_insert_2   { INSERT INTO read_snapshot_iso.t VALUES (4, 'r_own_2'); }
step r_commit         { COMMIT; }
teardown
{
  DEALLOCATE ALL;
  RESET lagodb.customscan_mode;
  RESET lagodb.query_offload_mode;
  RESET max_parallel_workers_per_gather;
}

session w
step w_begin     { BEGIN; }
step w_lock_meta { BEGIN; LOCK TABLE iceberg.iceberg_metadata IN ACCESS EXCLUSIVE MODE; }
step w_insert    { INSERT INTO read_snapshot_iso.t VALUES (2, 'w_ins'); }
step w_mutate
{
  BEGIN;
  UPDATE read_snapshot_iso.t SET label = 'w_upd' WHERE id = 1;
  INSERT INTO read_snapshot_iso.t VALUES (2, 'w_ins');
  COMMIT;
}
step w_commit    { COMMIT; }
step w_select    { SELECT id, label FROM read_snapshot_iso.t ORDER BY id; }

# READ COMMITTED visibility: uncommitted writes stay hidden across multiple
# statements, mid-transaction reads refresh committed baseline + overlay own
# writes, and subsequent writes after refresh commit atomically.
permutation
  r_begin_rc r_own_insert w_begin w_insert r_select
  w_commit w_select r_select
  r_own_insert_2 r_select w_select
  r_commit w_select

# TableAM SeqScan: statement snapshot survives publication during metadata lock wait.
permutation r_am r_prepare r_exec w_lock_meta r_begin_rc r_exec w_insert w_commit r_exec r_commit

# CustomScan: statement snapshot survives publication during metadata lock wait.
permutation
  r_custom r_prepare r_exec
  w_lock_meta r_begin_rc r_exec w_insert w_commit
  r_exec r_commit

# QueryOffload: verify offload plan selection, then ensure statement snapshot
# survives publication during metadata lock wait.
permutation
  r_offload r_prepare r_exec r_explain_exec
  w_lock_meta r_begin_rc r_exec w_insert w_commit
  r_exec r_commit

# TableAM SeqScan: SERIALIZABLE freezes committed baseline and overlays own writes.
permutation r_am r_begin_ser r_select w_mutate r_select r_own_insert r_select r_commit r_select

# CustomScan: verify CustomScan selection, then ensure SERIALIZABLE freezes
# committed baseline and overlays own writes.
permutation
  r_custom r_explain_select
  r_begin_ser r_select w_mutate r_select
  r_own_insert r_select r_commit r_select

# QueryOffload: verify QueryOffload selection, then ensure SERIALIZABLE freezes
# committed baseline and overlays own writes.
permutation
  r_offload r_explain_offload
  r_begin_ser r_select_offload w_mutate r_select_offload
  r_own_insert r_select_offload r_commit r_select_offload
