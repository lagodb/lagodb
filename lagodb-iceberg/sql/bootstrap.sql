CREATE SCHEMA iceberg;

CREATE TABLE iceberg.iceberg_metadata (
    relid regclass NOT NULL,
    metadata_location text NOT NULL,
    previous_metadata_location text,
    maintenance_due_at timestamptz,
    -- Transaction-consistent projection of the current default partition
    -- spec in the Iceberg metadata, which remains authoritative. The DDL
    -- statement that changes the spec maintains it; commit CAS preserves it.
    is_partitioned boolean NOT NULL,
    PRIMARY KEY (relid)
) WITH (user_catalog_table = true);

SELECT pg_catalog.pg_extension_config_dump('iceberg.iceberg_metadata', '');

CREATE INDEX iceberg_metadata_maintenance_due_idx
ON iceberg.iceberg_metadata (maintenance_due_at, relid);
