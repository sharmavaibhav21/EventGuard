#!/bin/bash
# Runs once, on an empty Postgres volume, before the .sql files (alphabetical order).
# Creates: the Superset metadata database + owner, and the read-only BI role.
# Passwords come from the container environment (.env), never from Git.
set -euo pipefail

: "${SUPERSET_DB_PASSWORD:?SUPERSET_DB_PASSWORD must be set}"
: "${BI_READER_PASSWORD:?BI_READER_PASSWORD must be set}"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
     -v superset_pw="$SUPERSET_DB_PASSWORD" -v reader_pw="$BI_READER_PASSWORD" <<'SQL'
CREATE ROLE superset LOGIN PASSWORD :'superset_pw';
CREATE DATABASE superset OWNER superset;
CREATE ROLE bi_reader LOGIN PASSWORD :'reader_pw';
ALTER ROLE bi_reader SET default_transaction_read_only = on;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
ALTER ROLE bi_reader SET statement_timeout = '30s';
-- The pipeline serialises writes with advisory locks; a dashboard user must not be able to hold them.
REVOKE EXECUTE ON FUNCTION pg_advisory_lock(bigint), pg_advisory_lock(integer, integer),
    pg_advisory_xact_lock(bigint), pg_advisory_xact_lock(integer, integer),
    pg_try_advisory_lock(bigint), pg_try_advisory_lock(integer, integer),
    pg_advisory_lock_shared(bigint), pg_try_advisory_xact_lock(bigint) FROM PUBLIC;
SQL
