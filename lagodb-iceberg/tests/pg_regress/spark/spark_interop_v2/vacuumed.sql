-- step: rows
SELECT id, region, payload
FROM ${catalog}.${namespace}.mutations
ORDER BY id
;

-- step: files
SELECT count(*), sum(record_count)
FROM ${catalog}.${namespace}.mutations.data_files
;

-- step: delete-files
SELECT count(*)
FROM ${catalog}.${namespace}.mutations.delete_files
;

-- step: snapshots
SELECT count(*)
FROM ${catalog}.${namespace}.mutations.snapshots
;

-- step: partitioned-rows
SELECT id, region, payload
FROM ${catalog}.${namespace}.partitioned_mutations
ORDER BY id
;

-- step: partitioned-files
SELECT to_json(partition), count(*), sum(record_count)
FROM ${catalog}.${namespace}.partitioned_mutations.data_files
GROUP BY partition
ORDER BY to_json(partition)
;

-- step: partitioned-delete-files
SELECT count(*)
FROM ${catalog}.${namespace}.partitioned_mutations.delete_files
;

-- step: partitioned-snapshots
SELECT count(*)
FROM ${catalog}.${namespace}.partitioned_mutations.snapshots
;
