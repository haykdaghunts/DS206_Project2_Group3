#!/usr/bin/env bash
# Run the destructive base scripts only for a new database. Existing volumes
# receive the same non-destructive schema checks and additions as the CLI.
set -euo pipefail

SQLCMD=/opt/mssql-tools18/bin/sqlcmd
DB_HOST="${DB_HOST:-sqlserver}"
DDL_DIR="${DDL_DIR:-/infrastructure_initiation}"
: "${MSSQL_SA_PASSWORD:?MSSQL_SA_PASSWORD is not set}"

run_sql() {
  "$SQLCMD" -S "$DB_HOST" -U sa -P "$MSSQL_SA_PASSWORD" -C -b -I "$@"
}

echo "[init_db] Waiting for SQL Server at ${DB_HOST}..."
for attempt in $(seq 1 60); do
  if run_sql -Q "SELECT 1" -o /dev/null 2>/dev/null; then
    echo "[init_db] SQL Server is up (attempt ${attempt})."
    break
  fi
  if [ "$attempt" -eq 60 ]; then
    echo "[init_db] SQL Server did not become ready in time." >&2
    exit 1
  fi
  sleep 2
done

exists=$(run_sql -h -1 -W -Q "SET NOCOUNT ON; SELECT CASE WHEN DB_ID('ORDER_DDS') IS NULL THEN 0 ELSE 1 END" | tr -d '[:space:]')
if [ "$exists" = "0" ]; then
  for script in dimensional_db_creation.sql staging_raw_table_creation.sql dimensional_db_table_creation.sql; do
    echo "[init_db] Running ${script}..."
    run_sql -i "${DDL_DIR}/${script}"
  done
elif [ "$exists" != "1" ]; then
  echo "[init_db] Could not verify ORDER_DDS state. Stopping." >&2
  exit 1
fi

echo "[init_db] Checking ORDER_DDS and applying additive updates..."
run_sql -d ORDER_DDS -i "${DDL_DIR}/ensure_schema.sql"
echo "[init_db] ORDER_DDS initialized successfully."
