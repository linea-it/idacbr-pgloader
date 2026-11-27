#!/usr/bin/env bash
# Periodic pg_stat_activity snapshot → CSV.
# Prefer libpq variables (PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD / .pgpass).
# SQL matches the sibling repo idac_db: docs/performance/sql/monitor/01_activity_long.sql (CSV form).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
INTERVAL="${INTERVAL:-5}"
DURATION="${DURATION:-0}"
OUT="${OUT:-/tmp/pg_stat_activity_snapshot.csv}"

# Require at least one way to name the database (avoid a silent wrong default)
if [[ -z "${PGDATABASE:-}" && -z "${PGSERVICE:-}" && -z "${DATABASE_URL:-}" ]]; then
  echo "Error: set PGDATABASE (or PGSERVICE / DATABASE_URL). E.g.:" >&2
  echo "  PGDATABASE=<dbname> PGUSER=<read_user> INTERVAL=5 DURATION=60 $0" >&2
  echo "Monitoring notes: ../idac_db/docs/performance/monitoring.md" >&2
  exit 2
fi

SQL="
SELECT
  now()                                        AS snapshot_time,
  pid,
  datname,
  usename,
  application_name,
  client_addr,
  backend_type,
  state,
  wait_event_type,
  wait_event,
  state_change,
  (now() - state_change)                       AS active_for,
  regexp_replace(query, E'[\\n\\r]+', ' ', 'g') AS query
FROM pg_stat_activity
WHERE state = 'active'
  AND pid <> pg_backend_pid()
ORDER BY pid
"

run_once() {
  local with_header="$1"
  if [[ "$with_header" == "yes" ]]; then
    psql -X -v ON_ERROR_STOP=1 -At -c "\copy ($SQL) TO STDOUT WITH CSV HEADER" >> "$OUT"
  else
    psql -X -v ON_ERROR_STOP=1 -At -c "\copy ($SQL) TO STDOUT WITH CSV" >> "$OUT"
  fi
}

cleanup() {
  echo
  echo "[info] stopped by signal. OUT=$OUT"
  exit 0
}
trap cleanup INT TERM

echo "[info] output: $OUT"
echo "[info] PGDATABASE=${PGDATABASE:-} PGSERVICE=${PGSERVICE:-} PGUSER=${PGUSER:-} interval=${INTERVAL}s duration=${DURATION}s"
echo "[info] notes: ${ROOT}/../idac_db/docs/performance/monitoring.md"

if [[ ! -f "$OUT" ]]; then
  echo "[info] creating file with header"
  run_once "yes"
else
  echo "[info] appending without header"
  run_once "no"
fi

if [[ "$DURATION" -gt 0 ]]; then
  end_ts=$(( $(date +%s) + DURATION ))
  while [[ $(date +%s) -lt $end_ts ]]; do
    sleep "$INTERVAL"
    run_once "no"
  done
else
  while true; do
    sleep "$INTERVAL"
    run_once "no"
  done
fi
