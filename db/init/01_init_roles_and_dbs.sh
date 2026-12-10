#!/usr/bin/env bash
set -euo pipefail

# Inicializa roles separadas e bancos lógicos (prefect e calango_agro)
# Executado automaticamente pelo entrypoint oficial do PostgreSQL na primeira subida.

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "postgres" \
  -v prefect_db="${PREFECT_DB_NAME:-prefect}" \
  -v prefect_user="${PREFECT_DB_USER}" \
  -v prefect_pass="${PREFECT_DB_PASSWORD}" \
  -v calango_db="${CALANGO_DB_NAME:-calango_agro}" \
  -v calango_user="${CALANGO_DB_USER}" \
  -v calango_pass="${CALANGO_DB_PASSWORD}" <<'EOSQL'
SELECT format('CREATE ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD %L', :'prefect_user', :'prefect_pass')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'prefect_user')
\gexec

SELECT format('CREATE ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD %L', :'calango_user', :'calango_pass')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'calango_user')
\gexec

SELECT format('CREATE DATABASE %I OWNER %I', :'prefect_db', :'prefect_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'prefect_db')
\gexec

SELECT format('CREATE DATABASE %I OWNER %I', :'calango_db', :'calango_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'calango_db')
\gexec

SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'prefect_db') \gexec
SELECT format('GRANT ALL ON DATABASE %I TO %I', :'prefect_db', :'prefect_user') \gexec

SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'calango_db') \gexec
SELECT format('GRANT ALL ON DATABASE %I TO %I', :'calango_db', :'calango_user') \gexec
EOSQL

# Restringe schema public em ambos os bancos às respectivas roles
psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "${PREFECT_DB_NAME:-prefect}" \
  -v prefect_user="${PREFECT_DB_USER}" <<'EOSQL'
REVOKE ALL ON SCHEMA public FROM PUBLIC;
SELECT format('GRANT ALL ON SCHEMA public TO %I', :'prefect_user') \gexec
EOSQL

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "${CALANGO_DB_NAME:-calango_agro}" \
  -v calango_user="${CALANGO_DB_USER}" <<'EOSQL'
REVOKE ALL ON SCHEMA public FROM PUBLIC;
SELECT format('GRANT ALL ON SCHEMA public TO %I', :'calango_user') \gexec
EOSQL

# Aplica DDL do domínio em sessão única como role calango_user no banco calango_agro
{
  printf 'SET ROLE "%s";\n' "${CALANGO_DB_USER}"
  cat /docker-entrypoint-initdb.d/sql/02_schema_calango_agro.sql
} | psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "${CALANGO_DB_NAME:-calango_agro}"
