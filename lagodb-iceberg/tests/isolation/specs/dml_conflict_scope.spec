# DML conflict-detection scope extraction and conservative fallback under
# Iceberg's default write.*.isolation-level = 'serializable' (active even under
# PostgreSQL READ COMMITTED):
# - Static WHERE predicates narrow data-file conflict detection so disjoint
#   concurrent writes commit while overlapping ranges fail with DataConflict.
# - Untranslatable expressions, OR branches with untranslatable arms, generic
#   plan parameters ($1), and dynamic MERGE source joins fall back conservatively
#   to whole-table scope (AlwaysTrue), while mixed AND keeps its static conjunct.
# - Self-join UPDATE binds only the target RTI predicate (matching source id=100
#   commits while matching target id=1 conflicts).
# - Both CustomScan and native SeqScan (ModifyScanFilters) target binders are
#   exercised across static, mixed AND/OR, generic parameter, and self-join RTI
#   predicates.

setup
{
  CREATE EXTENSION IF NOT EXISTS lagodb_iceberg;
  CREATE SCHEMA IF NOT EXISTS dml_scope_iso;

  CREATE TABLE dml_scope_iso.t (
    id integer,
    label text
  ) USING iceberg WITH (autovacuum_enabled = off);
  INSERT INTO dml_scope_iso.t VALUES (1, 'base');
  INSERT INTO dml_scope_iso.t VALUES (100, 'source');
}

teardown
{
  DROP SCHEMA IF EXISTS dml_scope_iso CASCADE;
}

session s1
setup    { SET lagodb.customscan_mode = 'force'; }
step s1_setup_merge
{
  CREATE TABLE dml_scope_iso.merge_t (
    id integer,
    label text
  ) USING iceberg WITH (autovacuum_enabled = off);
  CREATE TABLE dml_scope_iso.merge_source_1 (id integer, label text);
  CREATE TABLE dml_scope_iso.merge_source_2 (id integer, label text);
  INSERT INTO dml_scope_iso.merge_source_1 VALUES (200, 's1');
  INSERT INTO dml_scope_iso.merge_source_2 VALUES (201, 's2');
}
step s1_begin          { BEGIN; }
step s1_insert         { INSERT INTO dml_scope_iso.t VALUES (200, 'new'); }
step s1_update         { UPDATE dml_scope_iso.t SET label = 's1' WHERE id = 100; }
step s1_insert_source  { INSERT INTO dml_scope_iso.t VALUES (100, 'new_source'); }
step s1_insert_overlap { INSERT INTO dml_scope_iso.t VALUES (1, 'inserted'); }
step s1_merge_dynamic
{
  MERGE INTO dml_scope_iso.merge_t AS target
  USING dml_scope_iso.merge_source_1 AS source
  ON target.id = source.id
  WHEN NOT MATCHED THEN
    INSERT (id, label) VALUES (source.id, source.label);
}
step s1_commit         { COMMIT; }
teardown { RESET lagodb.customscan_mode; }

session s2
setup    { SET lagodb.customscan_mode = 'force'; }
step s2_seqscan        { SET lagodb.customscan_mode = 'off'; }
step s2_begin          { BEGIN; }
step s2_delete         { DELETE FROM dml_scope_iso.t WHERE id = 1; }
step s2_update         { UPDATE dml_scope_iso.t SET label = 's2' WHERE id = 1; }
step s2_del_abs        { DELETE FROM dml_scope_iso.t WHERE abs(id) = 1; }
step s2_del_mixed_and  { DELETE FROM dml_scope_iso.t WHERE id = 1 AND abs(id) = 1; }
step s2_del_or         { DELETE FROM dml_scope_iso.t WHERE id = 1 OR abs(id) = 1; }
step s2_update_self
{
  UPDATE dml_scope_iso.t AS target
  SET label = 's2'
  FROM dml_scope_iso.t AS source
  WHERE target.id = 1 AND source.id = 100;
}
step s2_merge_dynamic
{
  MERGE INTO dml_scope_iso.merge_t AS target
  USING dml_scope_iso.merge_source_2 AS source
  ON target.id = source.id
  WHEN NOT MATCHED THEN
    INSERT (id, label) VALUES (source.id, source.label);
}
step s2_commit         { COMMIT; }
teardown { RESET lagodb.customscan_mode; }

session s2_param
setup    { SET lagodb.customscan_mode = 'force'; SET plan_cache_mode = force_generic_plan; }
step s2p_seqscan       { SET lagodb.customscan_mode = 'off'; }
step s2p_prepare       { PREPARE delete_param(integer) AS DELETE FROM dml_scope_iso.t WHERE id = $1; }
step s2p_begin         { BEGIN; }
step s2p_delete        { EXECUTE delete_param(1); }
step s2p_commit        { COMMIT; }
teardown { DEALLOCATE ALL; RESET plan_cache_mode; RESET lagodb.customscan_mode; }

session obs
step obs_rows          { SELECT string_agg(id || ':' || label, ',' ORDER BY id, label) AS rows FROM dml_scope_iso.t; }
step obs_merge         { SELECT string_agg(id || ':' || label, ',' ORDER BY id, label) AS rows FROM dml_scope_iso.merge_t; }

# CustomScan: static DELETE predicate narrows away disjoint concurrent INSERT.
permutation s2_begin s2_delete s1_begin s1_insert s1_commit s2_commit obs_rows

# CustomScan: static UPDATE predicate narrows away disjoint concurrent UPDATE.
permutation s2_begin s2_update s1_begin s1_update s1_commit s2_commit obs_rows

# CustomScan: concurrent INSERT matching DELETE's predicate range must conflict.
permutation s2_begin s2_delete s1_begin s1_insert_overlap s1_commit s2_commit obs_rows

# CustomScan: untranslatable expression falls back to AlwaysTrue and conflicts.
permutation s2_begin s2_del_abs s1_begin s1_insert s1_commit s2_commit obs_rows

# CustomScan: mixed AND keeps the translatable static conjunct and narrows.
permutation s2_begin s2_del_mixed_and s1_begin s1_insert s1_commit s2_commit obs_rows

# CustomScan: OR with an untranslatable arm falls back to AlwaysTrue.
permutation s2_begin s2_del_or s1_begin s1_insert s1_commit s2_commit obs_rows

# CustomScan: generic-plan parameter ($1) is non-static and falls back safely.
permutation s2p_prepare s2p_begin s2p_delete s1_begin s1_insert s1_commit s2p_commit obs_rows

# CustomScan: self-join UPDATE ignores source predicate (id=100 commits).
permutation s2_begin s2_update_self s1_begin s1_insert_source s1_commit s2_commit obs_rows

# CustomScan: self-join UPDATE binds target predicate (id=1 conflicts).
permutation s2_begin s2_update_self s1_begin s1_insert_overlap s1_commit s2_commit obs_rows

# Dynamic MERGE source join carries no static target filter, falling back
# conservatively to whole-table scope even for disjoint source keys.
permutation
  s1_setup_merge
  s1_begin s1_merge_dynamic s2_begin s2_merge_dynamic
  s1_commit s2_commit obs_merge

# Native SeqScan binder: static predicate narrows away disjoint concurrent INSERT.
permutation s2_seqscan s2_begin s2_delete s1_begin s1_insert s1_commit s2_commit obs_rows

# Native SeqScan binder: overlapping concurrent INSERT triggers conflict.
permutation s2_seqscan s2_begin s2_delete s1_begin s1_insert_overlap s1_commit s2_commit obs_rows

# Native SeqScan binder: mixed AND keeps the translatable static conjunct.
permutation s2_seqscan s2_begin s2_del_mixed_and s1_begin s1_insert s1_commit s2_commit obs_rows

# Native SeqScan binder: OR with an untranslatable arm falls back to AlwaysTrue.
permutation s2_seqscan s2_begin s2_del_or s1_begin s1_insert s1_commit s2_commit obs_rows

# Native SeqScan binder: generic-plan parameter ($1) falls back to AlwaysTrue.
permutation
  s2p_seqscan s2p_prepare s2p_begin s2p_delete
  s1_begin s1_insert s1_commit s2p_commit obs_rows

# Native SeqScan binder: self-join UPDATE ignores source predicate (id=100 commits).
permutation
  s2_seqscan s2_begin s2_update_self
  s1_begin s1_insert_source s1_commit s2_commit obs_rows

# Native SeqScan binder: self-join UPDATE binds target predicate (id=1 conflicts).
permutation
  s2_seqscan s2_begin s2_update_self
  s1_begin s1_insert_overlap s1_commit s2_commit obs_rows
