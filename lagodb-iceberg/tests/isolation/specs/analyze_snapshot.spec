# ANALYZE reads what its snapshot sees, whatever commits after that snapshot.
# It takes page and row counts from separate callbacks, and both must stay on
# that population, including for a table with no baseline under the snapshot
# and for a READ COMMITTED ANALYZE blocked before its first metadata read.

setup
{
  CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;
  CREATE TABLE analyze_snapshot_rows (id integer) USING iceberg
    WITH (autovacuum_enabled = off);
  INSERT INTO analyze_snapshot_rows SELECT generate_series(1, 100);
}

teardown
{
  DROP TABLE IF EXISTS analyze_snapshot_created, analyze_snapshot_rows;
}

session analyzer
step a_begin        { BEGIN ISOLATION LEVEL SERIALIZABLE; }
step a_snapshot     { SELECT count(*) AS visible_rows FROM analyze_snapshot_rows; }
step a_analyze_both { ANALYZE analyze_snapshot_rows, analyze_snapshot_created; }
step a_analyze_rows { ANALYZE analyze_snapshot_rows; }
step a_commit       { COMMIT; }

session writer
step w_lock_meta    { BEGIN; LOCK TABLE iceberg.iceberg_metadata IN ACCESS EXCLUSIVE MODE; }
step w_commit       { COMMIT; }
step w_write        { INSERT INTO analyze_snapshot_rows SELECT generate_series(101, 400); }
step w_create
{
  CREATE TABLE analyze_snapshot_created (id integer) USING iceberg
    WITH (autovacuum_enabled = off);
  INSERT INTO analyze_snapshot_created SELECT generate_series(1, 100);
}
step w_estimates
{
  SELECT c.relname,
         c.relpages > 0 AS has_pages,
         c.reltuples::bigint AS reltuples,
         (s.histogram_bounds::text::int[])
           [array_upper(s.histogram_bounds::text::int[], 1)] AS hist_max
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_stats s
    ON s.schemaname = n.nspname
   AND s.tablename = c.relname
   AND s.attname = 'id'
  WHERE c.oid IN (
    to_regclass('analyze_snapshot_created'),
    'analyze_snapshot_rows'::regclass
  )
  ORDER BY c.relname;
}

# SERIALIZABLE snapshot frozen before concurrent writes and table creation:
# both callbacks stay on the 100-row baseline, and the new table stays empty.
permutation a_begin a_snapshot w_write w_create a_analyze_both a_commit w_estimates

# READ COMMITTED ANALYZE blocked on the metadata catalog lock before its first
# metadata read: commits during the wait must not move ANALYZE off its snapshot.
permutation w_lock_meta a_analyze_rows w_write w_commit w_estimates
