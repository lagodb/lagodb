--
-- ICEBERG_FDW_SQLITE
--
-- Local SQLite Iceberg catalog privileges, immutable server identity,
-- IMPORT FOREIGN SCHEMA, staged remote-table creation (DDL guards, single
-- staged owner, CREATE+DROP collapse, generation replacement, subtransaction
-- rollback/release), and multi-table transactional publication across
-- backend reconnects.
--
-- Scope vs. sibling regression suites:
--   * iceberg_fdw_sqlite.sql covers SQLite catalog privileges, staged creation
--     DDL/savepoint lifecycle, and local catalog publication.
--   * iceberg_fdw_schema.sql covers REST foreign schema contracts, schema_id
--     evolution, IMPORT FOREIGN SCHEMA (LIMIT TO / EXCEPT / strict), and
--     foreign ANALYZE.
--   * iceberg_fdw_writes.sql covers REST writable foreign DML, COPY,
--     concurrent updates, and server/user-mapping transaction invalidation.
--

\setenv PGDATABASE :DBNAME
\set iceberg_fixture sqlite
\i include/iceberg_fixture.sql

SELECT '/tmp/lagodb_object_regress_' || current_setting('port') || '/sqlite' AS sqlite_root
\gset
\set sqlite_uri 'sqlite:' :sqlite_root '/catalog.db'
\set sqlite_warehouse 'file://' :sqlite_root

DROP EXTENSION IF EXISTS lagodb_iceberg CASCADE;
CREATE EXTENSION lagodb_iceberg;
CREATE SCHEMA iceberg_fdw_sqlite;
SET search_path = iceberg_fdw_sqlite, public;

--
-- Server privileges, immutable catalog identity, and IMPORT FOREIGN SCHEMA
--

-- Configuring a local-file catalog requires both server-file privileges.
CREATE ROLE regress_sqlite_unprivileged;
GRANT USAGE ON FOREIGN DATA WRAPPER lagodb_iceberg TO regress_sqlite_unprivileged;
SET ROLE regress_sqlite_unprivileged;
CREATE SERVER iceberg_sqlite_denied TYPE 'sqlite'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (uri :'sqlite_uri', warehouse :'sqlite_warehouse', catalog_name 'regress');

RESET ROLE;
REVOKE USAGE ON FOREIGN DATA WRAPPER lagodb_iceberg FROM regress_sqlite_unprivileged;
CREATE SERVER iceberg_sqlite TYPE 'sqlite'
FOREIGN DATA WRAPPER lagodb_iceberg
OPTIONS (uri :'sqlite_uri', warehouse :'sqlite_warehouse', catalog_name 'regress');

-- Non-owner ALTER SERVER fails ownership checks before immutable-option policy.
SET ROLE regress_sqlite_unprivileged;
ALTER SERVER iceberg_sqlite OPTIONS (SET uri :'sqlite_uri');
RESET ROLE;
DROP ROLE regress_sqlite_unprivileged;

-- SQLite catalog identity options cannot be altered in place.
ALTER SERVER iceberg_sqlite OPTIONS (SET catalog_name 'other');

IMPORT FOREIGN SCHEMA fdw_sqlite
FROM SERVER iceberg_sqlite INTO iceberg_fdw_sqlite;
SELECT foreign_table_name
FROM information_schema.foreign_tables
WHERE foreign_table_schema = 'iceberg_fdw_sqlite'
ORDER BY foreign_table_name;
SELECT count(*) AS initial_items FROM items;

--
-- Staged remote creation DDL guards, ownership, and subtransaction lifecycle
--

-- A staged definition is visible to the creating transaction. Rolling back a
-- rejected DDL statement must preserve the staged table and its data.
BEGIN;
CREATE FOREIGN TABLE created_by_lagodb (
    id integer NOT NULL,
    payload text
)
SERVER iceberg_sqlite
OPTIONS (table 'fdw_sqlite.created_by_lagodb', create_remote_if_missing 'true');
INSERT INTO created_by_lagodb VALUES (7, 'created');
UPDATE created_by_lagodb SET payload = 'updated' WHERE id = 7;
SAVEPOINT staged_ddl;
ALTER FOREIGN TABLE created_by_lagodb ADD COLUMN extra integer;
ROLLBACK TO SAVEPOINT staged_ddl;
ALTER FOREIGN TABLE created_by_lagodb
    OPTIONS (SET table 'fdw_sqlite.retargeted_while_staged');
ROLLBACK TO SAVEPOINT staged_ddl;
SELECT * FROM created_by_lagodb;
COMMIT;

-- One live staged relation owns its remote identity until publication.
BEGIN;
CREATE FOREIGN TABLE first_amount_mapping (amount numeric(8,2))
SERVER iceberg_sqlite
OPTIONS (table 'fdw_sqlite.amounts', create_remote_if_missing 'true');
CREATE FOREIGN TABLE read_amount_mapping (amount numeric)
SERVER iceberg_sqlite
OPTIONS (table 'fdw_sqlite.amounts', create_remote_if_missing 'true');
ROLLBACK;

-- CREATE+DROP collapses to no catalog publication.
BEGIN;
CREATE FOREIGN TABLE canceled_create (id integer)
SERVER iceberg_sqlite
OPTIONS (table 'fdw_sqlite.canceled_create', create_remote_if_missing 'true');
INSERT INTO canceled_create VALUES (1);
DROP FOREIGN TABLE canceled_create;
COMMIT;
CREATE FOREIGN TABLE canceled_probe (id integer)
SERVER iceberg_sqlite OPTIONS (table 'fdw_sqlite.canceled_create');

-- Rolling back a replacement restores the prior generation and its actions.
BEGIN;
CREATE FOREIGN TABLE restored_create (id integer)
SERVER iceberg_sqlite
OPTIONS (table 'fdw_sqlite.restored_create', create_remote_if_missing 'true');
INSERT INTO restored_create VALUES (10);
SAVEPOINT replace_generation;
DROP FOREIGN TABLE restored_create;
CREATE FOREIGN TABLE replacement_create (
    id integer,
    generation text
)
SERVER iceberg_sqlite
OPTIONS (table 'fdw_sqlite.restored_create', create_remote_if_missing 'true');
INSERT INTO replacement_create VALUES (20, 'discard');
ROLLBACK TO SAVEPOINT replace_generation;
SELECT * FROM restored_create;
COMMIT;
SELECT * FROM restored_create;

-- Subtransaction abort discards staged creation; RELEASE promotes it.
BEGIN;
SAVEPOINT staged_create;
CREATE FOREIGN TABLE rolled_back_create (id integer)
SERVER iceberg_sqlite
OPTIONS (table 'fdw_sqlite.rolled_back_create', create_remote_if_missing 'true');
ROLLBACK TO SAVEPOINT staged_create;
COMMIT;
CREATE FOREIGN TABLE rolled_back_probe (id integer)
SERVER iceberg_sqlite OPTIONS (table 'fdw_sqlite.rolled_back_create');

BEGIN;
SAVEPOINT staged_create;
CREATE FOREIGN TABLE released_create (id integer)
SERVER iceberg_sqlite
OPTIONS (table 'fdw_sqlite.released_create', create_remote_if_missing 'true');
RELEASE SAVEPOINT staged_create;
COMMIT;
CREATE FOREIGN TABLE released_probe ()
SERVER iceberg_sqlite OPTIONS (table 'fdw_sqlite.released_create');
SELECT attname
FROM pg_attribute
WHERE attrelid = 'released_probe'::regclass
  AND attnum > 0 AND NOT attisdropped;

-- A creation schema cannot select a definition from a table that does not exist.
CREATE FOREIGN TABLE invalid_creation_schema (id integer)
SERVER iceberg_sqlite
OPTIONS (table 'fdw_sqlite.invalid_creation_schema',
         create_remote_if_missing 'true', schema_id '0');

-- A malformed table path keeps PostgreSQL's own message and SQLSTATE.
CREATE FOREIGN TABLE invalid_table_path (id integer)
SERVER iceberg_sqlite OPTIONS (table 'fdw_sqlite..invalid_table_path');
\echo :LAST_ERROR_SQLSTATE

--
-- Multi-table publication, cross-backend reopen, DML, and rollback
--

-- The same SQLite catalog publishes both tables at commit.
BEGIN;
INSERT INTO items VALUES (1, 'one'), (2, 'two');
INSERT INTO other_items VALUES (10, 'ten');
SELECT array_agg(id ORDER BY id) AS staged_ids FROM items;
COMMIT;

-- A new backend must reopen the catalog and read the published local files.
\connect :DBNAME
SET search_path = iceberg_fdw_sqlite, public;
SELECT (SELECT array_agg(id ORDER BY id) FROM items) AS items,
       (SELECT array_agg(id ORDER BY id) FROM other_items) AS other_items;
SELECT * FROM created_by_lagodb;

UPDATE items SET payload = 'changed' WHERE id = 1;
DELETE FROM items WHERE id = 2;

-- Rollback leaves both published pointers unchanged.
BEGIN;
INSERT INTO items VALUES (3, 'discard');
INSERT INTO other_items VALUES (11, 'discard');
ROLLBACK;
SELECT (SELECT array_agg(id::text || ':' || payload ORDER BY id)
        FROM items) AS items,
       (SELECT array_agg(id::text || ':' || payload ORDER BY id)
        FROM other_items) AS other_items;

--
-- Cleanup
--

RESET search_path;

DROP SCHEMA iceberg_fdw_sqlite CASCADE;
DROP SERVER iceberg_sqlite CASCADE;
DROP EXTENSION lagodb_iceberg CASCADE;
