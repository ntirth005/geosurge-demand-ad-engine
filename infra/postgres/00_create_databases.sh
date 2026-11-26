#!/usr/bin/env bash
set -euo pipefail

# Idempotently create companion metadata databases because PostgreSQL does not support
# `CREATE DATABASE IF NOT EXISTS` natively. Runs before 01_init_oltp.sql in
# /docker-entrypoint-initdb.d/.

psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" <<-'EOSQL'
    SELECT 'CREATE DATABASE airflow_meta'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow_meta')\gexec

    SELECT 'CREATE DATABASE iceberg_meta'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'iceberg_meta')\gexec
EOSQL
