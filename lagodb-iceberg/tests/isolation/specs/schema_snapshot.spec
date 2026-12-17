# SERIALIZABLE snapshot reads across concurrent schema evolution:
# - A transaction data snapshot does not freeze PostgreSQL catalog definitions.
# - After a reader freezes its snapshot without locking the Iceberg table, a
#   concurrent writer renames, adds, and drops columns and inserts a new row.
# - Across TableAM SeqScan, CustomScan, and QueryOffload, the reader must keep
#   the old data snapshot (unfiltered read hides row 2) while projecting and
#   filtering through the current Iceberg read_schema (renamed column,
#   NULL-filled added column, skipped dropped column); a fresh read after commit
#   must observe both rows.

setup
{
  CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;
  CREATE SCHEMA IF NOT EXISTS schema_snapshot_iso;

  CREATE TABLE schema_snapshot_iso.anchor (id integer);
  INSERT INTO schema_snapshot_iso.anchor VALUES (1);

  CREATE TABLE schema_snapshot_iso.t (
    id integer,
    dropped text
  ) USING iceberg WITH (autovacuum_enabled = off);
  INSERT INTO schema_snapshot_iso.t VALUES (1, 'old');
}

teardown
{
  DROP SCHEMA IF EXISTS schema_snapshot_iso CASCADE;
}

session r
setup    { SET max_parallel_workers_per_gather = 0; }
step r_am            { SET lagodb.customscan_mode = 'off'; SET lagodb.query_offload_mode = 'off'; }
step r_custom        { SET lagodb.customscan_mode = 'force'; SET lagodb.query_offload_mode = 'off'; }
step r_offload       { SET lagodb.customscan_mode = 'off'; SET lagodb.query_offload_mode = 'force'; }
step r_begin         { BEGIN ISOLATION LEVEL SERIALIZABLE; }
step r_snapshot      { SELECT id FROM schema_snapshot_iso.anchor; }
step r_read_all      { SELECT renamed, extra FROM schema_snapshot_iso.t ORDER BY renamed; }
step r_read_filtered
{
  SELECT renamed, extra
  FROM schema_snapshot_iso.t
  WHERE renamed >= 1 AND extra IS NULL
  ORDER BY renamed;
}
step r_explain_filtered
{
  EXPLAIN (COSTS OFF)
  SELECT renamed, extra
  FROM schema_snapshot_iso.t
  WHERE renamed >= 1 AND extra IS NULL
  ORDER BY renamed;
}
# Plain single-table scans stay on CustomScan/TableAM; GROUP BY enters QueryOffload.
step r_read_all_offload
{
  SELECT renamed, extra, count(*) AS rows
  FROM schema_snapshot_iso.t
  GROUP BY renamed, extra
  ORDER BY renamed;
}
step r_read_filtered_offload
{
  SELECT renamed, extra, count(*) AS rows
  FROM schema_snapshot_iso.t
  WHERE renamed >= 1 AND extra IS NULL
  GROUP BY renamed, extra
  ORDER BY renamed;
}
step r_explain_filtered_offload
{
  EXPLAIN (COSTS OFF)
  SELECT renamed, extra, count(*) AS rows
  FROM schema_snapshot_iso.t
  WHERE renamed >= 1 AND extra IS NULL
  GROUP BY renamed, extra
  ORDER BY renamed;
}
step r_commit        { COMMIT; }
teardown
{
  RESET lagodb.customscan_mode;
  RESET lagodb.query_offload_mode;
  RESET max_parallel_workers_per_gather;
}

session w
step w_evolve
{
  BEGIN;
  ALTER TABLE schema_snapshot_iso.t RENAME COLUMN id TO renamed;
  ALTER TABLE schema_snapshot_iso.t
    ADD COLUMN extra integer,
    DROP COLUMN dropped;
  INSERT INTO schema_snapshot_iso.t (renamed, extra) VALUES (2, 20);
  COMMIT;
}

# TableAM SeqScan: unfiltered read proves old snapshot hides (2, 20), filtered
# read checks predicate binding on evolved read_schema, fresh read sees both.
permutation r_am r_begin r_snapshot w_evolve r_read_all r_read_filtered r_commit r_read_all

# CustomScan: verify CustomScan plan selection in addition to snapshot
# isolation and evolved read_schema predicate binding.
permutation
  r_custom r_begin r_snapshot w_evolve
  r_read_all r_read_filtered r_explain_filtered
  r_commit r_read_all

# QueryOffload: verify QueryOffload plan selection in addition to snapshot
# isolation and evolved read_schema predicate binding.
permutation
  r_offload r_begin r_snapshot w_evolve
  r_read_all_offload r_read_filtered_offload r_explain_filtered_offload
  r_commit r_read_all_offload
