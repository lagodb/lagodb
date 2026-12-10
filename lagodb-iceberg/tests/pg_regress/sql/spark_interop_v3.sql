-- Spark/LagoDB interoperability for format-v3 deletion vectors.
\setenv PGDATABASE :DBNAME
SELECT rest_uri
FROM lagodb_regress.object_storage_fixture
\gset

SET client_min_messages = warning;
DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
RESET client_min_messages;
CREATE EXTENSION lagodb_iceberg;
-- Keep background maintenance off until the explicit VACUUM (FULL) step so a
-- slow Spark step cannot compact delete files before final inspects them.
ALTER DATABASE :"DBNAME" SET lagodb_iceberg.auto_maintenance_enabled = off;

\set object_tablespace regress_spark_v3
\i include/object_tablespace.sql

CREATE SCHEMA spark_interop_v3;
CREATE TABLE spark_interop_v3.mutations (
    id integer,
    region text,
    payload text
) USING iceberg WITH ("format-version" = 3) TABLESPACE :"object_tablespace";
INSERT INTO spark_interop_v3.mutations VALUES
    (1, 'east', 'one'), (2, 'west', 'two'), (3, 'east', 'three'),
    (4, 'west', 'four'), (5, 'east', 'five');
UPDATE spark_interop_v3.mutations SET payload = 'two-updated' WHERE id = 2;
DELETE FROM spark_interop_v3.mutations WHERE id = 3;
CREATE TABLE spark_interop_v3.partitioned_mutations (
    id integer,
    region text,
    payload text
) PARTITION BY LIST (region) USING iceberg
WITH ("format-version" = 3) TABLESPACE :"object_tablespace";
INSERT INTO spark_interop_v3.partitioned_mutations VALUES
    (1, 'east', 'one'), (2, 'west', 'two'),
    (3, 'east', 'three'), (4, 'west', 'four');
UPDATE spark_interop_v3.partitioned_mutations
SET payload = 'two-updated' WHERE id = 2;
DELETE FROM spark_interop_v3.partitioned_mutations WHERE id = 3;
-- Spark prunes its own lookups with Iceberg's bucket hash, so finding these rows
-- proves LagoDB wrote each one to the bucket Spark computes.
CREATE TABLE spark_interop_v3.composite_mutations (
    id integer,
    region text,
    payload text
) PARTITION BY HASH (iceberg.bucket(8, id), iceberg.bucket(7, region)) USING iceberg
WITH ("format-version" = 3) TABLESPACE :"object_tablespace";
INSERT INTO spark_interop_v3.composite_mutations VALUES
    (1, 'east', 'one'), (2, 'west', 'two'),
    (3, 'east', 'three'), (4, 'west', 'four');
UPDATE spark_interop_v3.composite_mutations
SET payload = 'two-updated' WHERE id = 2;
DELETE FROM spark_interop_v3.composite_mutations WHERE id = 3;

-- Spark and LagoDB delete rows from the same data file. LagoDB must replace
-- Spark's existing deletion vector with one merged vector for that file.
\set spark_run_schema spark_interop_v3
\set spark_run_step external_seed
\i include/spark_run.sql

CREATE SERVER spark_v3_rest
TYPE 'rest'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (uri :'rest_uri');
CREATE USER MAPPING FOR CURRENT_USER SERVER spark_v3_rest;
CREATE FOREIGN TABLE spark_interop_v3.external (id integer, payload text)
SERVER spark_v3_rest OPTIONS (table 'spark_interop_v3.external');
SELECT * FROM spark_interop_v3.external ORDER BY id;
UPDATE spark_interop_v3.external
SET payload = 'one-lagodb' WHERE id = 1;
DELETE FROM spark_interop_v3.external WHERE id = 4;
INSERT INTO spark_interop_v3.external VALUES (5, 'five-lagodb');

\set spark_run_step final
\i include/spark_run.sql

-- VACUUM (FULL) materializes deletion vectors, expires old snapshots, and
-- reclaims deleted S3 objects while keeping the managed tables readable by Spark.
ALTER TABLE spark_interop_v3.mutations SET (
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
);
ALTER TABLE spark_interop_v3.partitioned_mutations SET (
    "history.expire.max-snapshot-age-ms" = '0',
    "history.expire.min-snapshots-to-keep" = '1'
);
VACUUM (FULL) spark_interop_v3.mutations, spark_interop_v3.partitioned_mutations;

SELECT regexp_replace(value, '^[^:]+://[^/]+/', '') || '/' AS object_path
FROM lagodb.table_option_values
WHERE relid = 'spark_interop_v3.mutations'::regclass
  AND name = 'location' \gset
\setenv LAGODB_REGRESS_OBJECT_PATH :object_path
\! bin/wait_for_maintenance_item 30
SELECT regexp_replace(value, '^[^:]+://[^/]+/', '') || '/' AS object_path
FROM lagodb.table_option_values
WHERE relid = 'spark_interop_v3.partitioned_mutations'::regclass
  AND name = 'location' \gset
\setenv LAGODB_REGRESS_OBJECT_PATH :object_path
\! bin/wait_for_maintenance_item 30

\set spark_run_step vacuumed
\i include/spark_run.sql

ALTER DATABASE :"DBNAME" RESET lagodb_iceberg.auto_maintenance_enabled;
SET client_min_messages = warning;
DROP SCHEMA spark_interop_v3 CASCADE;
DROP SERVER spark_v3_rest CASCADE;
DROP TABLESPACE :"object_tablespace";
RESET client_min_messages;
\! rm -rf "$LAGODB_REGRESS_TABLESPACE_PATH"/*
