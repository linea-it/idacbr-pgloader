#!/usr/bin/env bash
set -euo pipefail

usage() {
  local me
  me="$(basename "$0")"
  cat <<EOF
Usage:
  ${me} [--config FILE.ini] [--profile NAME] [--venv DIR|activate] <target> [file.parq ...]
  ${me} help | -h | --help

DuckDB → PostgreSQL loader wrapper.

INI configuration
  Template: conf/examples/profiles.ini
  Local:    cp conf/examples/profiles.ini conf/local.ini   (gitignored)

  --config / -c   INI file (default: conf/local.ini at the repo root,
                  or the RUN_CONFIG variable)
  --profile / -p  [name] section inside the .ini (or RUN_PROFILE)
  --venv / -e     Python venv: venv root or path to bin/activate
                  (default: ~/venv/idac_db; or RUN_VENV / IDAC_DB_VENV)
  --no-venv       Do not activate a venv (the environment is already set)

  Precedence: environment variables > profile keys in the .ini

Targets
  run_create_tables
      Creates parent tables and partitions from one Parquet in DATA_DIR (LIMIT 0).

  run_ingestion [file.parq ...]
      Loads Parquet files from DATA_DIR. With no extra args: every file.
      With names (or PARQUET_FILES): that subset only (pilot / validation).

  run_create_pk_in_parallel
      groups: PK ("objectId","tract") on the partitions.
      groups_flat: PK ("objectId") on each group table.

  run_drop_pk_in_parallel
      Drops PKs (asks for confirmation; layout=groups only).

  run_create_consolidated_view
      groups: view SCHEMA.object (LEFT JOIN of the groups on objectId+tract).
      single: view SCHEMA.object over the physical table (table= in the .ini).
      IDAC default: snake_case aliases (objectId → object_id; no quotes in SQL).

  run_create_q3c_indexes
      Q3C indexes (btree q3c_ang2ipix). groups: children of the coordinate group.
      groups_flat: that group's single table. single: the physical table.

  run_create_pgsphere_indexes
      pg_sphere GiST indexes. groups: coordinate group; single: physical table.

  run_create_mag_indexes
      Partial B-tree shortcut on *Mag (bands MAG_INDEX_BANDS). groups or single.

  run_create_btree_indexes
      B-tree on BTREE_COLUMNS. single: view snake_case (object_id) or physical CamelCase.

  run_generate_report
      Summarize .rec logs → reports/SCHEMA_summary.csv

  run_plot_report
      Plots from the summary CSV.

  run_open_ingest_window
      (DBA) Creates the schema and opens the ingest window (psql → postgres/ingest/).

  run_close_ingest_window
      (DBA) Transfers ownership and revokes write/DDL from the service role.

  run_grant_dr_read
      (DBA) Creates the DR read role if missing and GRANT SELECT on the schema.

  run_ensure_read_role
      (DBA) Only ensures grp_<release>_ro (idempotent; no GRANT on the schema).

Requirements
  psql   PostgreSQL client on PATH (DBA targets and SQL scripts).
  uv     Python targets (loader / reports).

.ini keys (per section / profile)
  layout       groups (LIST(tract); default) | groups_flat (groups, no LIST) | single
               single: unpartitioned loads / legacy catalogs (DES, 2MASS, …)
               or FITS (format=fits; e.g. visit_summary)
  format       parquet (default) | fits — layout=single only; groups = parquet
  fits_hdu     BINTABLE HDU for format=fits (default: 1)
  names        camel | snake — layout=single (FITS: snake renames columns on load)
  table        Table name (required when layout=single)
  view_name    View (run_create_consolidated_view only). groups: default object.
               single: set it in the profile and keep it ≠ table; omit if you will not create a view.
  column_descriptions  COMMENT ON COLUMN CSV (optional; DP2 groups has a default)
  q3c_ra_col, q3c_dec_col  Columns for the Q3C index (default: coord_ra, coord_dec)
  pg_conn, schema, data_dir, workers, dp
               (dp required when layout=groups or groups_flat: DP0 | DP1_MOCK | DP2)
  input_files / parquet_files  file subset (alias; default = every file of that format)
  mag_index_bands, btree_columns, btree_partial_not_null
  id_transform, id_base, allow_id_transform
      (optional / PoC / layout=groups only: if id_transform ≠ none,
       allow_id_transform=true is required)
  ingest_log_level   errors | success | all (run_ingestion only; default errors)
  ingest_report_dir  directory for the summary / failed_files.txt (optional)
  ingest_role        ingest service role (default <ingest_role>)
  catalog_owner      catalog owner after the window closes (default <catalog_owner>)
  read_role          optional — derived from the release: grp_lsst_<dpN|drN>_ro (e.g. schema=lsst_dp1 → grp_lsst_dp1_ro)
  read_role_comment  COMMENT ON ROLE text (default per release, e.g. DP1)
  read_role_member   role that receives GRANT read_role TO … (e.g. <read_role_member>; optional)
  dba_role           SET ROLE at the start of DBA SQL (default <dba_role>)

Environment variables (override the .ini)
  PG_CONN, SCHEMA, DATA_DIR, WORKERS, DP
  INPUT_FORMAT, FITS_HDU, INPUT_FILES, PARQUET_FILES
  MAG_INDEX_BANDS, BTREE_COLUMNS, BTREE_PARTIAL_NOT_NULL
  VIEW_NAME, COLUMN_DESCRIPTIONS, Q3C_RA_COL, Q3C_DEC_COL
  RUN_CONFIG, RUN_PROFILE
  RUN_VENV / IDAC_DB_VENV   venv root or path to bin/activate
  ID_TRANSFORM, ID_BASE, ALLOW_ID_TRANSFORM
      (default id_transform = none = objectId from the Parquet)
  INGEST_LOG_LEVEL   errors (default) | success | all — ingest console/JSONL
  INGEST_REPORT_DIR  directory for ingest_summary.txt / failed_files.txt (optional)
  INGEST_ROLE, CATALOG_OWNER, READ_ROLE, READ_ROLE_COMMENT, READ_ROLE_MEMBER, DBA_ROLE

Examples
  ${me} help

  cp conf/examples/profiles.ini conf/local.ini

  ${me} --profile validacao run_create_tables
  ${me} -p lsst_dp2 run_ingestion
  ${me} -c conf/local.ini -p des_y6_gold run_create_tables
  ${me} --venv ~/venv/idac_db_duckdb -p lsst_dp1_ssobject run_create_tables
  RUN_VENV=\$HOME/venv/idac_db ${me} -p lsst_dp2 run_ingestion

  # DBA (profile with a personal login; do not use <ingest_role>)
  ${me} -p dba_lsst_dp2 run_open_ingest_window
  ${me} -p dba_lsst_dp2 run_close_ingest_window
  ${me} -p dba_lsst_dp2 run_grant_dr_read

  # One-off override
  SCHEMA=other_schema ${me} -p validacao run_ingestion file.parq
  BTREE_COLUMNS=g_psfMag,r_psfMag ${me} -p validacao run_create_btree_indexes

Notes
  - schema and dp are independent in the .ini (e.g. schema=lsst_dr1 with dp=DP2).
  - DP2: 24 magnitudes (*_psfMag / *_cModelMag) are derived in the SELECT
    from the fluxes (they are absent from the physical Parquet).
  - Physical tables: LSST CamelCase. View object: snake_case (default).
  - Logs: reports/SCHEMA/session_record_*.{time,rec}
  - Details: README.md (repository root)
EOF
}

# Apply one INI key to the matching environment variable (only while it is still
# unset by the shell — the caller decides).
_apply_ini_key() {
  local key="$1"
  local val="$2"
  key="$(echo "$key" | tr '[:upper:]' '[:lower:]' | tr -d '[:space:]')"
  case "$key" in
    pg_conn) PG_CONN="$val" ;;
    schema) SCHEMA="$val" ;;
    data_dir) DATA_DIR="$val" ;;
    workers) WORKERS="$val" ;;
    dp) DP="$val" ;;
    parquet_files) PARQUET_FILES="$val" ;;
    input_files) INPUT_FILES="$val" ;;
    format|input_format) INPUT_FORMAT="$val" ;;
    fits_hdu) FITS_HDU="$val" ;;
    names|column_names) COLUMN_NAMES="$val" ;;
    mag_index_bands) MAG_INDEX_BANDS="$val" ;;
    btree_columns) BTREE_COLUMNS="$val" ;;
    btree_partial_not_null) BTREE_PARTIAL_NOT_NULL="$val" ;;
    id_transform) ID_TRANSFORM="$val" ;;
    id_base) ID_BASE="$val" ;;
    allow_id_transform) ALLOW_ID_TRANSFORM="$val" ;;
    layout) LAYOUT="$val" ;;
    table|table_name) TABLE_NAME="$val" ;;
    view_name) VIEW_NAME="$val" ;;
    column_descriptions) COLUMN_DESCRIPTIONS="$val" ;;
    q3c_ra_col) Q3C_RA_COL="$val" ;;
    q3c_dec_col) Q3C_DEC_COL="$val" ;;
    ingest_log_level) INGEST_LOG_LEVEL="$val" ;;
    ingest_report_dir) INGEST_REPORT_DIR="$val" ;;
    ingest_role) INGEST_ROLE="$val" ;;
    catalog_owner) CATALOG_OWNER="$val" ;;
    read_role) READ_ROLE="$val" ;;
    read_role_comment) READ_ROLE_COMMENT="$val" ;;
    read_role_member) READ_ROLE_MEMBER="$val" ;;
    dba_role) DBA_ROLE="$val" ;;
    *) ;; # ignore unknown keys
  esac
}

# Load the [profile] section of an .ini (and keys outside any section, when the
# profile is empty, or as a fallback for global values before the section).
load_ini_profile() {
  local file="$1"
  local want_profile="${2:-}"
  local current=""
  local line key val in_want=0
  local found_section=0

  if [[ ! -f "$file" ]]; then
    echo "Error: configuration file not found: $file" >&2
    return 1
  fi

  # 1) global keys (before any [section])
  # 2) keys of the requested section
  while IFS= read -r line || [[ -n "$line" ]]; do
    # trim
    line="${line#"${line%%[![:space:]]*}"}"
    line="${line%"${line##*[![:space:]]}"}"
    [[ -z "$line" || "$line" == \#* ]] && continue

    if [[ "$line" =~ ^\[(.+)\]$ ]]; then
      current="${BASH_REMATCH[1]}"
      current="${current#"${current%%[![:space:]]*}"}"
      current="${current%"${current##*[![:space:]]}"}"
      if [[ -n "$want_profile" && "$current" == "$want_profile" ]]; then
        in_want=1
        found_section=1
      else
        in_want=0
      fi
      continue
    fi

    [[ "$line" != *=* ]] && continue
    key="${line%%=*}"
    val="${line#*=}"
    key="${key%"${key##*[![:space:]]}"}"
    key="${key#"${key%%[![:space:]]*}"}"
    val="${val#"${val%%[![:space:]]*}"}"
    val="${val%"${val##*[![:space:]]}"}"
    # strip surrounding single or double quotes
    if [[ "$val" =~ ^\".*\"$ || "$val" =~ ^\'.*\'$ ]]; then
      val="${val:1:${#val}-2}"
    fi

    if [[ -z "$current" ]]; then
      # global
      _apply_ini_key "$key" "$val"
    elif [[ "$in_want" -eq 1 ]]; then
      _apply_ini_key "$key" "$val"
    fi
  done < "$file"

  if [[ -n "$want_profile" && "$found_section" -eq 0 ]]; then
    echo "Error: profile/section '[$want_profile]' not found in $file" >&2
    echo "Available profiles:" >&2
    grep -E '^\s*\[' "$file" | sed 's/[ 	]*//g' >&2 || true
    return 1
  fi
  return 0
}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

require_psql() {
  if ! command -v psql >/dev/null 2>&1; then
    echo "Error: psql not found on PATH (required by run.sh)." >&2
    echo "  Install the PostgreSQL client or add psql to PATH." >&2
    exit 2
  fi
}
require_psql

is_dba_sql_target() {
  case "${1:-}" in
    run_open_ingest_window|run_close_ingest_window|run_ensure_read_role|run_grant_dr_read) return 0 ;;
    *) return 1 ;;
  esac
}

CONFIG_FILE="${RUN_CONFIG-}"
CONFIG_PROFILE="${RUN_PROFILE-}"
# Precedence: --venv > RUN_VENV > IDAC_DB_VENV > default
VENV_SPEC="${RUN_VENV:-${IDAC_DB_VENV:-$HOME/venv/idac_db}}"
SKIP_VENV=0

# Parse configuration flags before the target / help
while [[ $# -gt 0 ]]; do
  case "$1" in
    -c|--config)
      [[ $# -ge 2 ]] || { echo "Error: $1 requires the .ini path" >&2; exit 2; }
      CONFIG_FILE="$2"
      shift 2
      ;;
    -p|--profile)
      [[ $# -ge 2 ]] || { echo "Error: $1 requires a profile name" >&2; exit 2; }
      CONFIG_PROFILE="$2"
      shift 2
      ;;
    -e|--venv)
      [[ $# -ge 2 ]] || { echo "Error: $1 requires a venv path (root or bin/activate)" >&2; exit 2; }
      VENV_SPEC="$2"
      SKIP_VENV=0
      shift 2
      ;;
    --no-venv)
      SKIP_VENV=1
      shift
      ;;
    help|-h|--help|usage)
      usage
      exit 0
      ;;
    --)
      shift
      break
      ;;
    -*)
      echo "Error: unknown option: $1" >&2
      echo "Help: $0 help" >&2
      exit 2
      ;;
    *)
      break
      ;;
  esac
done

if [[ $# -eq 0 ]]; then
  usage
  exit 0
fi

activate_venv() {
  local spec="$1"
  local activate=""
  # Expande ~ se vier literal
  spec="${spec/#\~/$HOME}"
  if [[ -f "$spec" ]]; then
    activate="$spec"
  elif [[ -f "${spec}/bin/activate" ]]; then
    activate="${spec}/bin/activate"
  elif [[ -f "${spec}/Scripts/activate" ]]; then
    # Windows / Git Bash
    activate="${spec}/Scripts/activate"
  else
    echo "Error: venv not found: ${spec}" >&2
    echo "  Pass the venv root or the path to bin/activate." >&2
    echo "  E.g.: --venv ~/venv/idac_db   or   RUN_VENV=\$HOME/venv/idac_db_duckdb" >&2
    echo "  Or:  --no-venv  if the environment is already active." >&2
    exit 2
  fi
  # shellcheck disable=SC1090
  . "$activate"
}

if [[ "$SKIP_VENV" -eq 0 ]]; then
  activate_venv "$VENV_SPEC"
fi

# Precedence: (1) shell env  (2) .ini[--profile]  (3) unset
_ENV_PG_CONN="${PG_CONN-}"
_ENV_SCHEMA="${SCHEMA-}"
_ENV_DATA_DIR="${DATA_DIR-}"
_ENV_WORKERS="${WORKERS-}"
_ENV_DP="${DP-}"
_ENV_PARQUET_FILES="${PARQUET_FILES-}"
_ENV_INPUT_FILES="${INPUT_FILES-}"
_ENV_INPUT_FORMAT="${INPUT_FORMAT-}"
_ENV_FITS_HDU="${FITS_HDU-}"
_ENV_COLUMN_NAMES="${COLUMN_NAMES-}"
_ENV_NAMES="${NAMES-}"
_ENV_MAG_INDEX_BANDS="${MAG_INDEX_BANDS-}"
_ENV_BTREE_COLUMNS="${BTREE_COLUMNS-}"
_ENV_BTREE_PARTIAL_NOT_NULL="${BTREE_PARTIAL_NOT_NULL-}"
_ENV_ID_TRANSFORM="${ID_TRANSFORM-}"
_ENV_ID_BASE="${ID_BASE-}"
_ENV_ALLOW_ID_TRANSFORM="${ALLOW_ID_TRANSFORM-}"
_ENV_LAYOUT="${LAYOUT-}"
_ENV_TABLE_NAME="${TABLE_NAME-}"
_ENV_VIEW_NAME="${VIEW_NAME-}"
_ENV_COLUMN_DESCRIPTIONS="${COLUMN_DESCRIPTIONS-}"
_ENV_Q3C_RA_COL="${Q3C_RA_COL-}"
_ENV_Q3C_DEC_COL="${Q3C_DEC_COL-}"
_ENV_INGEST_LOG_LEVEL="${INGEST_LOG_LEVEL-}"
_ENV_INGEST_REPORT_DIR="${INGEST_REPORT_DIR-}"
_ENV_INGEST_ROLE="${INGEST_ROLE-}"
_ENV_CATALOG_OWNER="${CATALOG_OWNER-}"
_ENV_READ_ROLE="${READ_ROLE-}"
_ENV_READ_ROLE_COMMENT="${READ_ROLE_COMMENT-}"
_ENV_READ_ROLE_MEMBER="${READ_ROLE_MEMBER-}"
_ENV_DBA_ROLE="${DBA_ROLE-}"

# Limpa para o .ini preencher; o shell volta a sobrescrever abaixo
unset PG_CONN SCHEMA DATA_DIR WORKERS DP 2>/dev/null || true
unset PARQUET_FILES INPUT_FILES INPUT_FORMAT FITS_HDU COLUMN_NAMES NAMES 2>/dev/null || true
unset MAG_INDEX_BANDS BTREE_COLUMNS BTREE_PARTIAL_NOT_NULL 2>/dev/null || true
unset ID_TRANSFORM ID_BASE ALLOW_ID_TRANSFORM LAYOUT TABLE_NAME 2>/dev/null || true
unset VIEW_NAME COLUMN_DESCRIPTIONS Q3C_RA_COL Q3C_DEC_COL 2>/dev/null || true
unset INGEST_LOG_LEVEL INGEST_REPORT_DIR 2>/dev/null || true
unset INGEST_ROLE CATALOG_OWNER READ_ROLE READ_ROLE_COMMENT READ_ROLE_MEMBER DBA_ROLE 2>/dev/null || true

# Resolve the .ini path: absolute; relative to cwd; to the repo root; to SCRIPT_DIR
resolve_config_path() {
  local cand="$1"
  if [[ -z "$cand" ]]; then
    return 1
  fi
  if [[ -f "$cand" ]]; then
    # shellcheck disable=SC2164
    (cd "$(dirname "$cand")" && echo "$(pwd)/$(basename "$cand")")
    return 0
  fi
  if [[ "$cand" != /* && -f "${REPO_ROOT}/${cand}" ]]; then
    echo "${REPO_ROOT}/${cand}"
    return 0
  fi
  if [[ "$cand" != /* && -f "${SCRIPT_DIR}/${cand}" ]]; then
    echo "${SCRIPT_DIR}/${cand}"
    return 0
  fi
  return 1
}

# Default: conf/local.ini (novo). Compat: run.local.ini ao lado do script.
if [[ -z "${CONFIG_FILE}" ]]; then
  if [[ -f "${REPO_ROOT}/conf/local.ini" ]]; then
    CONFIG_FILE="${REPO_ROOT}/conf/local.ini"
  elif [[ -f "${SCRIPT_DIR}/run.local.ini" ]]; then
    CONFIG_FILE="${SCRIPT_DIR}/run.local.ini"
  else
    CONFIG_FILE="${REPO_ROOT}/conf/local.ini"
  fi
else
  if resolved="$(resolve_config_path "${CONFIG_FILE}")"; then
    CONFIG_FILE="$resolved"
  fi
fi

if [[ -f "${CONFIG_FILE}" ]]; then
  if [[ -z "${CONFIG_PROFILE}" ]]; then
    # Without -p: if the file has sections, require --profile.
    if grep -qE '^\s*\[' "${CONFIG_FILE}"; then
      echo "Error: ${CONFIG_FILE} has [profile] sections; pass --profile NAME" >&2
      echo "E.g.: $0 --config ${CONFIG_FILE} --profile validacao ${1:-run_create_tables}" >&2
      echo "Profiles:" >&2
      grep -E '^\s*\[' "${CONFIG_FILE}" | sed 's/[ 	]*//g' >&2 || true
      exit 2
    fi
  fi
  load_ini_profile "${CONFIG_FILE}" "${CONFIG_PROFILE}" || exit 2
else
  echo "Warning: INI configuration not found: ${CONFIG_FILE}" >&2
  echo "  cp conf/examples/profiles.ini conf/local.ini" >&2
  echo "  $0 --profile lsst_dp2 <target>" >&2
  echo "  Or export PG_CONN SCHEMA DATA_DIR WORKERS DP in the shell." >&2
fi

# Ambiente sobrescreve o .ini
[[ -n "${_ENV_PG_CONN}" ]] && PG_CONN="${_ENV_PG_CONN}"
[[ -n "${_ENV_SCHEMA}" ]] && SCHEMA="${_ENV_SCHEMA}"
[[ -n "${_ENV_DATA_DIR}" ]] && DATA_DIR="${_ENV_DATA_DIR}"
[[ -n "${_ENV_WORKERS}" ]] && WORKERS="${_ENV_WORKERS}"
[[ -n "${_ENV_DP}" ]] && DP="${_ENV_DP}"
[[ -n "${_ENV_PARQUET_FILES}" ]] && PARQUET_FILES="${_ENV_PARQUET_FILES}"
[[ -n "${_ENV_INPUT_FILES}" ]] && INPUT_FILES="${_ENV_INPUT_FILES}"
[[ -n "${_ENV_INPUT_FORMAT}" ]] && INPUT_FORMAT="${_ENV_INPUT_FORMAT}"
[[ -n "${_ENV_FITS_HDU}" ]] && FITS_HDU="${_ENV_FITS_HDU}"
[[ -n "${_ENV_COLUMN_NAMES}" ]] && COLUMN_NAMES="${_ENV_COLUMN_NAMES}"
[[ -n "${_ENV_NAMES}" ]] && NAMES="${_ENV_NAMES}"
[[ -n "${_ENV_MAG_INDEX_BANDS}" ]] && MAG_INDEX_BANDS="${_ENV_MAG_INDEX_BANDS}"
[[ -n "${_ENV_BTREE_COLUMNS}" ]] && BTREE_COLUMNS="${_ENV_BTREE_COLUMNS}"
[[ -n "${_ENV_BTREE_PARTIAL_NOT_NULL}" ]] && BTREE_PARTIAL_NOT_NULL="${_ENV_BTREE_PARTIAL_NOT_NULL}"
[[ -n "${_ENV_ID_TRANSFORM}" ]] && ID_TRANSFORM="${_ENV_ID_TRANSFORM}"
[[ -n "${_ENV_ID_BASE}" ]] && ID_BASE="${_ENV_ID_BASE}"
[[ -n "${_ENV_ALLOW_ID_TRANSFORM}" ]] && ALLOW_ID_TRANSFORM="${_ENV_ALLOW_ID_TRANSFORM}"
[[ -n "${_ENV_LAYOUT}" ]] && LAYOUT="${_ENV_LAYOUT}"
[[ -n "${_ENV_TABLE_NAME}" ]] && TABLE_NAME="${_ENV_TABLE_NAME}"
[[ -n "${_ENV_VIEW_NAME}" ]] && VIEW_NAME="${_ENV_VIEW_NAME}"
[[ -n "${_ENV_COLUMN_DESCRIPTIONS}" ]] && COLUMN_DESCRIPTIONS="${_ENV_COLUMN_DESCRIPTIONS}"
[[ -n "${_ENV_Q3C_RA_COL}" ]] && Q3C_RA_COL="${_ENV_Q3C_RA_COL}"
[[ -n "${_ENV_Q3C_DEC_COL}" ]] && Q3C_DEC_COL="${_ENV_Q3C_DEC_COL}"
[[ -n "${_ENV_INGEST_LOG_LEVEL}" ]] && INGEST_LOG_LEVEL="${_ENV_INGEST_LOG_LEVEL}"
[[ -n "${_ENV_INGEST_REPORT_DIR}" ]] && INGEST_REPORT_DIR="${_ENV_INGEST_REPORT_DIR}"
[[ -n "${_ENV_INGEST_ROLE}" ]] && INGEST_ROLE="${_ENV_INGEST_ROLE}"
[[ -n "${_ENV_CATALOG_OWNER}" ]] && CATALOG_OWNER="${_ENV_CATALOG_OWNER}"
[[ -n "${_ENV_READ_ROLE}" ]] && READ_ROLE="${_ENV_READ_ROLE}"
[[ -n "${_ENV_READ_ROLE_COMMENT}" ]] && READ_ROLE_COMMENT="${_ENV_READ_ROLE_COMMENT}"
[[ -n "${_ENV_READ_ROLE_MEMBER}" ]] && READ_ROLE_MEMBER="${_ENV_READ_ROLE_MEMBER}"
[[ -n "${_ENV_DBA_ROLE}" ]] && DBA_ROLE="${_ENV_DBA_ROLE}"

INGEST_ROLE="${INGEST_ROLE:-<ingest_role>}"
CATALOG_OWNER="${CATALOG_OWNER:-<catalog_owner>}"
DBA_ROLE="${DBA_ROLE:-<dba_role>}"

LAYOUT="${LAYOUT:-groups}"
INPUT_FORMAT="${INPUT_FORMAT:-parquet}"
FITS_HDU="${FITS_HDU:-1}"
VIEW_NAME="${VIEW_NAME:-object}"
Q3C_RA_COL="${Q3C_RA_COL:-coord_ra}"
Q3C_DEC_COL="${Q3C_DEC_COL:-coord_dec}"

RUN="${1:?Error: pass a target. Help: $0 help}"
shift || true

if is_dba_sql_target "$RUN"; then
  if [[ -z "${PG_CONN:-}" || -z "${SCHEMA:-}" ]]; then
    echo "Error: DBA targets require PG_CONN and SCHEMA." >&2
    echo "Set them in the .ini (--config / --profile) or export them in the shell." >&2
    echo "Help: $0 help" >&2
    exit 2
  fi
else
  if [[ "${LAYOUT}" != "groups" && "${LAYOUT}" != "groups_flat" && "${LAYOUT}" != "single" ]]; then
    echo "Error: invalid layout '${LAYOUT}'. Use groups, groups_flat, or single." >&2
    exit 2
  fi

  if [[ "${LAYOUT}" == "groups" || "${LAYOUT}" == "groups_flat" ]]; then
    if [[ -z "${DP:-}" ]]; then
      echo "Error: DP is unset. Set it in the .ini (--profile) or in the environment." >&2
      echo "Values: DP0 | DP1_MOCK | DP2" >&2
      echo "E.g.: $0 -p lsst_dp2 run_create_tables" >&2
      echo "Help: $0 help" >&2
      exit 2
    fi
    case "${DP}" in
      DP0|DP1_MOCK|DP2) ;;
      *)
        echo "Error: invalid DP: '${DP}'. Use DP0, DP1_MOCK, or DP2." >&2
        echo "Help: $0 help" >&2
        exit 2
        ;;
    esac
  else
    if [[ -z "${TABLE_NAME:-}" ]]; then
      echo "Error: layout=single requires table=... in the .ini (or TABLE_NAME in the environment)." >&2
      exit 2
    fi
    case "${INPUT_FORMAT}" in
      parquet|fits) ;;
      *)
        echo "Error: invalid format '${INPUT_FORMAT}'. Use parquet or fits." >&2
        exit 2
        ;;
    esac
  fi

  if [[ ( "${LAYOUT}" == "groups" || "${LAYOUT}" == "groups_flat" ) && "${INPUT_FORMAT}" != "parquet" ]]; then
    echo "Error: layout=${LAYOUT} accepts format=parquet only (got '${INPUT_FORMAT}')." >&2
    exit 2
  fi

  if [[ -z "${PG_CONN:-}" || -z "${SCHEMA:-}" || -z "${DATA_DIR:-}" || -z "${WORKERS:-}" ]]; then
    echo "Error: PG_CONN, SCHEMA, DATA_DIR, and/or WORKERS are missing." >&2
    echo "Set them in the .ini (--config / --profile) or export them in the shell." >&2
    echo "Help: $0 help" >&2
    exit 2
  fi
fi

REPORTS_DIR="./reports/${SCHEMA}"
if ! is_dba_sql_target "$RUN"; then
  mkdir -p "$REPORTS_DIR"
fi

SESSION_RECORD_NAME="session_record_${SCHEMA}_W${WORKERS:-0}_$(date +%FT%H%M%S)"

# Optional files for a partial ingest (pilot):
#   ./run.sh run_ingestion file1.parq file2.parq
#   INPUT_FILES='a.fits b.fits' ./run.sh run_ingestion
#   PARQUET_FILES='file1.parq file2.parq' ./run.sh run_ingestion
INPUT_FILES_ARGS=()
if [[ $# -gt 0 ]]; then
  INPUT_FILES_ARGS=("$@")
elif [[ -n "${INPUT_FILES-}" ]]; then
  # shellcheck disable=SC2206
  INPUT_FILES_ARGS=(${INPUT_FILES})
elif [[ -n "${PARQUET_FILES-}" ]]; then
  # shellcheck disable=SC2206
  INPUT_FILES_ARGS=(${PARQUET_FILES})
fi
# Legacy alias used by the echo / compatibility
PARQUET_FILES_ARGS=("${INPUT_FILES_ARGS[@]}")

_pg_conn_user() {
  local u=""
  if [[ "${PG_CONN}" =~ (^|[[:space:]])user=([^[:space:]]+) ]]; then
    u="${BASH_REMATCH[2]}"
  fi
  echo "$u"
}

require_dba_profile() {
  local u
  u="$(_pg_conn_user)"
  if [[ -z "$u" ]]; then
    echo "Error: could not extract user= from PG_CONN." >&2
    exit 2
  fi
  if [[ "$u" == "$INGEST_ROLE" ]]; then
    echo "Error: DBA target refused with user=${u} in PG_CONN." >&2
    echo "  Use a dba_* profile (personal login). The service role is ${INGEST_ROLE}." >&2
    exit 2
  fi
}

_default_read_role() {
  local slug
  if slug="$(_resolve_release_slug 2>/dev/null)"; then
    echo "grp_lsst_${slug}_ro"
    return 0
  fi
  echo "grp_${SCHEMA}_ro"
}

_default_read_role_comment() {
  local slug
  slug=""
  slug="$(_release_slug_from_schema 2>/dev/null)" || slug="$(_release_slug_from_dp 2>/dev/null)" || slug=""
  case "$slug" in
    dp0) echo "Restricted read for the LSST Data Preview 0 (DP0)" ;;
    dp1) echo "Restricted read for the LSST Data Preview 1 (DP1)" ;;
    dp2) echo "Restricted read for the LSST Data Preview 2 (DP2)" ;;
    dr*)
      echo "Restricted read for LSST $(echo "$slug" | tr '[:lower:]' '[:upper:]')"
      ;;
    *)
      echo "Restricted read for catalog schema ${SCHEMA}"
      ;;
  esac
}

# Release slug (dp1, dp2, dr1, …) from dp and/or schema — single source for read_role.
_resolve_release_slug() {
  local slug_dp="" slug_schema="" slug

  if [[ -n "${DP:-}" ]]; then
    if ! slug_dp="$(_release_slug_from_dp)"; then
      return 1
    fi
  fi

  if slug_schema="$(_release_slug_from_schema)"; then
    :
  else
    slug_schema=""
  fi

  if [[ -n "$slug_dp" && -n "$slug_schema" && "$slug_dp" != "$slug_schema" ]]; then
    echo "Error: dp=${DP} (release ${slug_dp}) does not match schema=${SCHEMA} (release ${slug_schema})." >&2
    return 1
  fi

  slug="${slug_dp:-$slug_schema}"
  [[ -n "$slug" ]] || return 1
  echo "$slug"
  return 0
}

_read_role_for_release() {
  local slug
  slug="$(_resolve_release_slug)" || return 1
  echo "grp_lsst_${slug}_ro"
}

# Release slug used to correlate dp / schema / read_role (e.g. dp2, dp1, dr1).
_release_slug_from_dp() {
  [[ -n "${DP:-}" ]] || return 1
  case "$(echo "$DP" | tr '[:upper:]' '[:lower:]')" in
    dp0) echo "dp0"; return 0 ;;
    dp1_mock) echo "dp1"; return 0 ;;
    dp2) echo "dp2"; return 0 ;;
    *)
      echo "Error: dp=${DP} is invalid for read_role (use DP0 | DP1_MOCK | DP2)." >&2
      return 1
      ;;
  esac
}

_release_slug_from_schema() {
  [[ -n "${SCHEMA:-}" ]] || return 1
  if [[ "$SCHEMA" =~ dp([0-9]+) ]]; then
    echo "dp${BASH_REMATCH[1]}"
    return 0
  fi
  if [[ "$SCHEMA" =~ dr([0-9]+) ]]; then
    echo "dr${BASH_REMATCH[1]}"
    return 0
  fi
  return 1
}

# Valida read_role contra o release inferido de dp e/ou schema.
# fatal=1 → exit 2; fatal=0 → warning only (useful before read_role is used).
_validate_read_role_release() {
  local fatal="${1:-1}"
  local expected slug rl

  if [[ -z "${READ_ROLE:-}" ]]; then
    return 0
  fi

  if ! slug="$(_resolve_release_slug 2>/dev/null)"; then
    if [[ -n "${SCHEMA:-}" && "$READ_ROLE" != *"$SCHEMA"* ]]; then
      echo "Error: read_role=${READ_ROLE} does not contain schema=${SCHEMA}." >&2
      echo "  E.g.: read_role=$(_default_read_role)" >&2
      [[ "$fatal" -eq 1 ]] && exit 2
      return 1
    fi
    return 0
  fi

  expected="$(_read_role_for_release)"
  rl="$(echo "$READ_ROLE" | tr '[:upper:]' '[:lower:]')"
  if [[ "$rl" != "$(echo "$expected" | tr '[:upper:]' '[:lower:]')" ]]; then
    echo "Error: read_role=${READ_ROLE} differs from the expected ${expected} (release ${slug})." >&2
    echo "  Omit read_role in the profile to derive it from schema/dp." >&2
    [[ "$fatal" -eq 1 ]] && exit 2
    return 1
  fi
}

resolve_read_role_for_grant() {
  local expected slug

  if slug="$(_resolve_release_slug 2>/dev/null)"; then
    expected="$(_read_role_for_release)"
    if [[ -z "${READ_ROLE:-}" ]]; then
      READ_ROLE="$expected"
    else
      _validate_read_role_release 1
    fi
    return 0
  fi

  if [[ -z "${READ_ROLE:-}" ]]; then
    READ_ROLE="$(_default_read_role)"
    echo "Warning: read_role omitted (schema has no dp/dr release); using ${READ_ROLE}." >&2
    return 0
  fi

  _validate_read_role_release 1
}

_ensure_read_role_sql() {
  local -a extra=(
    -v "read_role=${READ_ROLE}"
    -v "read_role_comment=${READ_ROLE_COMMENT:-$(_default_read_role_comment)}"
  )
  if [[ -n "${READ_ROLE_MEMBER:-}" ]]; then
    extra+=(-v "read_role_member=${READ_ROLE_MEMBER}")
  fi
  run_psql_file "${REPO_ROOT}/postgres/ingest/ensure_read_role.sql" "${extra[@]}"
}

run_ensure_read_role() {
  require_dba_profile
  resolve_read_role_for_grant
  _ensure_read_role_sql
}

run_grant_dr_read() {
  require_dba_profile
  resolve_read_role_for_grant
  _ensure_read_role_sql
  run_psql_file "${REPO_ROOT}/postgres/ingest/grant_dr_read.sql" \
    -v "read_role=${READ_ROLE}"
}

run_psql_file() {
  local sql_file="$1"
  shift
  if [[ ! -f "$sql_file" ]]; then
    echo "Error: SQL script not found: $sql_file" >&2
    exit 2
  fi
  local -a psql_extra=("$@")
  echo "psql: ${sql_file} (schema=${SCHEMA})"
  psql -X --set=ON_ERROR_STOP=1 \
    -v "schema=${SCHEMA}" \
    -v "ingest_role=${INGEST_ROLE}" \
    -v "catalog_owner=${CATALOG_OWNER}" \
    -v "dba_role=${DBA_ROLE}" \
    "${psql_extra[@]}" \
    "$PG_CONN" \
    -f "$sql_file"
}

run_open_ingest_window() {
  require_dba_profile
  run_psql_file "${REPO_ROOT}/postgres/ingest/open_ingest_window.sql"
}

run_close_ingest_window() {
  require_dba_profile
  run_psql_file "${REPO_ROOT}/postgres/ingest/close_ingest_window.sql"
}

run_with_args() {
  # $1 = extra flag (ex.: --create_table) ou vazio
  local extra="${1:-}"

  local -a cmd=(
    uv run ingest/load_parquet_file_to_pg_one_table.py
    --pg-conn "$PG_CONN"
    --schema-name "$SCHEMA"
    --data-dir "$DATA_DIR"
    --max-workers "$WORKERS"
    --layout "$LAYOUT"
  )
  if [[ "$LAYOUT" == "groups" || "$LAYOUT" == "groups_flat" ]]; then
    cmd+=(--dp "$DP")
  else
    cmd+=(--table-name "$TABLE_NAME")
  fi
  cmd+=(--format "${INPUT_FORMAT:-parquet}")
  if [[ "${INPUT_FORMAT:-parquet}" == "fits" ]]; then
    cmd+=(--fits-hdu "${FITS_HDU:-1}")
  fi
  _names="${COLUMN_NAMES:-${NAMES:-}}"
  if [[ -n "${_names}" ]]; then
    cmd+=(--column-names "$_names")
  fi
  if [[ -n "${COLUMN_DESCRIPTIONS-}" ]]; then
    cmd+=(--column-descriptions "$COLUMN_DESCRIPTIONS")
  fi
  local _idt="${ID_TRANSFORM:-none}"
  local _allow="${ALLOW_ID_TRANSFORM:-}"
  _allow="$(echo "$_allow" | tr '[:upper:]' '[:lower:]')"
  if [[ "$_idt" != "none" ]]; then
    if [[ "$LAYOUT" != "groups" && "$LAYOUT" != "groups_flat" ]]; then
      echo "Error: id_transform applies to layout=groups or groups_flat only." >&2
      exit 2
    fi
    case "$_allow" in
      1|true|yes|on) ;;
      *)
        echo "Error: id_transform=${_idt} requires an explicit opt-in." >&2
        echo "  In the .ini: allow_id_transform = true" >&2
        echo "  Or:          ALLOW_ID_TRANSFORM=1 $0 ..." >&2
        echo "  (default / production: omit id_transform → objectId from the Parquet)" >&2
        exit 2
        ;;
    esac
    echo "WARNING: id_transform=${_idt} changes objectId (PoC/test; do not use in production)." >&2
    cmd+=(--id-transform "$_idt" --allow-id-transform)
    if [[ -n "${ID_BASE-}" ]]; then
      cmd+=(--id-base "$ID_BASE")
    fi
  fi

  if [[ -n "$extra" ]]; then
    cmd+=("$extra")
  fi

  # File subset (used by ingest; create-tables ignores it)
  if [[ ${#INPUT_FILES_ARGS[@]} -gt 0 && -z "$extra" ]]; then
    cmd+=(--input-files "${INPUT_FILES_ARGS[@]}")
  fi

  # Ingest only (no --create-tables): log level + report dir
  if [[ -z "$extra" ]]; then
    cmd+=(--ingest-log-level "${INGEST_LOG_LEVEL:-errors}")
    if [[ -n "${INGEST_REPORT_DIR-}" ]]; then
      cmd+=(--ingest-report-dir "$INGEST_REPORT_DIR")
    fi
  fi

  local cmd_str
  printf -v cmd_str '%q ' "${cmd[@]}"

  script -f --timing="${REPORTS_DIR}/${SESSION_RECORD_NAME}.time" \
         -a "${REPORTS_DIR}/${SESSION_RECORD_NAME}.rec" \
         -c "$cmd_str"
}

require_layout_groups() {
  local action="$1"
  if [[ "${LAYOUT}" != "groups" && "${LAYOUT}" != "groups_flat" ]]; then
    echo "Error: ${action} requires layout=groups or groups_flat (LSST Object)." >&2
    exit 2
  fi
}

run_drop_pk_in_parallel() {
  require_layout_groups "run_drop_pk_in_parallel"
  local -a cmd=(
    uv run ingest/load_parquet_file_to_pg_one_table.py
    --pg-conn "$PG_CONN"
    --schema-name "$SCHEMA"
    --data-dir "$DATA_DIR"
    --max-workers "$WORKERS"
    --layout "$LAYOUT"
    --dp "$DP"
    --drop-pk-in-parallel
    --pg-max-parallel-workers "16"
    --pg-maintenance-work-mem "4GB"
  )

  local cmd_str
  printf -v cmd_str '%q ' "${cmd[@]}"

  echo "!!!!! Are you sure? Ctrl-C to cancel, or <enter><enter> to confirm"; read; read;

  script -f --timing="${REPORTS_DIR}/${SESSION_RECORD_NAME}_drop_pk.time" \
         -a "${REPORTS_DIR}/${SESSION_RECORD_NAME}_drop_pk.rec" \
         -c "$cmd_str"
}


run_create_pk_in_parallel() {
  require_layout_groups "run_create_pk_in_parallel"
  local -a cmd=(
    uv run ingest/load_parquet_file_to_pg_one_table.py
    --pg-conn "$PG_CONN"
    --schema-name "$SCHEMA"
    --data-dir "$DATA_DIR"
    --max-workers "$WORKERS"
    --layout "$LAYOUT"
    --dp "$DP"
    --create-pk-in-parallel
    --pk-column "$([[ "${LAYOUT}" == "groups_flat" ]] && echo objectId || echo 'objectId,tract')"
    --pg-max-parallel-workers "8"
    #--pg-maintenance-work-mem "8GB"
    --pg-maintenance-work-mem "4GB"
  )

  local cmd_str
  printf -v cmd_str '%q ' "${cmd[@]}"

  script -f --timing="${REPORTS_DIR}/${SESSION_RECORD_NAME}_pk_2.2bi_4GB.time" \
         -a "${REPORTS_DIR}/${SESSION_RECORD_NAME}_pki_2.2bi_4GB.rec" \
         -c "$cmd_str"
}

# Query view: groups = JOIN of the groups; single = SELECT on the one table (snake_case)
run_create_consolidated_view() {
  if [[ "${LAYOUT}" == "single" && -z "${VIEW_NAME:-}" ]]; then
    echo "Error: layout=single requires view_name= in the profile (and it must differ from table=)." >&2
    exit 2
  fi
  local -a cmd=(
    uv run ingest/load_parquet_file_to_pg_one_table.py
    --pg-conn "$PG_CONN"
    --schema-name "$SCHEMA"
    --data-dir "$DATA_DIR"
    --max-workers "$WORKERS"
    --layout "$LAYOUT"
    --format "${INPUT_FORMAT:-parquet}"
    --create-consolidated-view
    --view-name "${VIEW_NAME}"
    --view-normalize-names
  )
  if [[ "${LAYOUT}" == "groups" || "${LAYOUT}" == "groups_flat" ]]; then
    cmd+=(--dp "$DP")
  else
    cmd+=(--table-name "$TABLE_NAME")
  fi
  if [[ -n "${COLUMN_NAMES:-}" ]]; then
    cmd+=(--column-names "$COLUMN_NAMES")
  elif [[ -n "${NAMES:-}" ]]; then
    cmd+=(--column-names "$NAMES")
  fi

  local cmd_str
  printf -v cmd_str '%q ' "${cmd[@]}"

  script -f --timing="${REPORTS_DIR}/${SESSION_RECORD_NAME}_view.time" \
         -a "${REPORTS_DIR}/${SESSION_RECORD_NAME}_view.rec" \
         -c "$cmd_str"
}


run_create_tables() { run_with_args "--create-tables"; }
run_ingestion()     { run_with_args; }

# Q3C indexes (groups: coordinate-group partitions; single: profile table=)
run_create_q3c_indexes() {
  local -a cmd=(
    uv run ingest/load_parquet_file_to_pg_one_table.py
    --pg-conn "$PG_CONN"
    --schema-name "$SCHEMA"
    --data-dir "$DATA_DIR"
    --max-workers "$WORKERS"
    --layout "$LAYOUT"
    --create-q3c-indexes
    --q3c-ra-col "${Q3C_RA_COL}"
    --q3c-dec-col "${Q3C_DEC_COL}"
  )
  if [[ "${LAYOUT}" == "groups" || "${LAYOUT}" == "groups_flat" ]]; then
    cmd+=(--dp "$DP")
  else
    cmd+=(--table-name "$TABLE_NAME")
  fi

  local cmd_str
  printf -v cmd_str '%q ' "${cmd[@]}"

  script -f --timing="${REPORTS_DIR}/${SESSION_RECORD_NAME}_q3c.time" \
         -a "${REPORTS_DIR}/${SESSION_RECORD_NAME}_q3c.rec" \
         -c "$cmd_str"
}

# Magnitude indexes (g/r/i psf+cModel shortcut, partial NOT NULL)
run_create_mag_indexes() {
  local -a cmd=(
    uv run ingest/load_parquet_file_to_pg_one_table.py
    --pg-conn "$PG_CONN"
    --schema-name "$SCHEMA"
    --data-dir "$DATA_DIR"
    --max-workers "$WORKERS"
    --layout "$LAYOUT"
    --create-mag-indexes
    --mag-index-bands "${MAG_INDEX_BANDS:-g,r,i}"
  )
  if [[ "${LAYOUT}" == "groups" || "${LAYOUT}" == "groups_flat" ]]; then
    cmd+=(--dp "$DP")
  else
    cmd+=(--table-name "$TABLE_NAME")
  fi

  local cmd_str
  printf -v cmd_str '%q ' "${cmd[@]}"

  script -f --timing="${REPORTS_DIR}/${SESSION_RECORD_NAME}_mag_idx.time" \
         -a "${REPORTS_DIR}/${SESSION_RECORD_NAME}_mag_idx.rec" \
         -c "$cmd_str"
}

# Plain B-tree on chosen columns (BTREE_COLUMNS required)
run_create_btree_indexes() {
  if [[ -z "${BTREE_COLUMNS-}" ]]; then
    echo "Error: set BTREE_COLUMNS (e.g. BTREE_COLUMNS=g_psfMag,r_psfMag $0 run_create_btree_indexes)" >&2
    echo "Help: $0 help" >&2
    exit 2
  fi
  local -a cmd=(
    uv run ingest/load_parquet_file_to_pg_one_table.py
    --pg-conn "$PG_CONN"
    --schema-name "$SCHEMA"
    --data-dir "$DATA_DIR"
    --max-workers "$WORKERS"
    --layout "$LAYOUT"
    --create-btree-indexes
    --btree-columns "$BTREE_COLUMNS"
  )
  if [[ "${LAYOUT}" == "groups" || "${LAYOUT}" == "groups_flat" ]]; then
    cmd+=(--dp "$DP")
  else
    cmd+=(--table-name "$TABLE_NAME")
  fi
  if [[ "${BTREE_PARTIAL_NOT_NULL-}" == "1" || "${BTREE_PARTIAL_NOT_NULL-}" == "true" ]]; then
    cmd+=(--btree-partial-not-null)
  fi

  local cmd_str
  printf -v cmd_str '%q ' "${cmd[@]}"

  script -f --timing="${REPORTS_DIR}/${SESSION_RECORD_NAME}_btree_idx.time" \
         -a "${REPORTS_DIR}/${SESSION_RECORD_NAME}_btree_idx.rec" \
         -c "$cmd_str"
}

# pg_sphere (GiST) indexes on the coordinate-group partitions
run_create_pgsphere_indexes() {
  local -a cmd=(
    uv run ingest/load_parquet_file_to_pg_one_table.py
    --pg-conn "$PG_CONN"
    --schema-name "$SCHEMA"
    --data-dir "$DATA_DIR"
    --max-workers "$WORKERS"
    --layout "$LAYOUT"
    --create-pgsphere-indexes
    --pgs-ra-col "coord_ra"
    --pgs-dec-col "coord_dec"
  )
  if [[ "${LAYOUT}" == "groups" || "${LAYOUT}" == "groups_flat" ]]; then
    cmd+=(--dp "$DP")
  else
    cmd+=(--table-name "$TABLE_NAME")
  fi

  local cmd_str
  printf -v cmd_str '%q ' "${cmd[@]}"

  script -f --timing="${REPORTS_DIR}/${SESSION_RECORD_NAME}_pgs.time" \
         -a "${REPORTS_DIR}/${SESSION_RECORD_NAME}_pgs.rec" \
         -c "$cmd_str"
}

main() {
  echo "**"
  echo "** Loader runner **"
  echo "**"
  echo
  echo "-----------------"
  echo "Run settings"
  echo "-----------------"
  echo "CONFIG   = ${CONFIG_FILE}${CONFIG_PROFILE:+  profile=[${CONFIG_PROFILE}]}"
  if [[ "${SKIP_VENV}" -eq 1 ]]; then
    echo "VENV     = (skipped --no-venv)"
  else
    echo "VENV     = ${VENV_SPEC}"
  fi
  if is_dba_sql_target "$RUN"; then
    echo "PG_CONN  = ${PG_CONN}"
    echo "SCHEMA   = ${SCHEMA}"
    echo "INGEST_ROLE    = ${INGEST_ROLE}"
    echo "CATALOG_OWNER  = ${CATALOG_OWNER}"
    echo "READ_ROLE      = ${READ_ROLE:-(n/a)}"
    echo "READ_ROLE_MEMBER = ${READ_ROLE_MEMBER:-(omitted)}"
    echo "DBA_ROLE       = ${DBA_ROLE}"
    echo "TARGET   = ${RUN}  (psql)"
  else
    echo "LAYOUT   = ${LAYOUT}${TABLE_NAME:+  table=${TABLE_NAME}}"
    echo "FORMAT   = ${INPUT_FORMAT:-parquet}"
    if [[ "${INPUT_FORMAT:-parquet}" == "fits" ]]; then
      echo "FITS_HDU = ${FITS_HDU:-1}"
    fi
    echo "PG_CONN  = ${PG_CONN}"
    echo "SCHEMA   = ${SCHEMA}"
    echo "DATA_DIR = ${DATA_DIR}"
    echo "WORKERS  = ${WORKERS}"
    echo "DP       = ${DP:-(n/a)}"
    echo "INGEST_LOG = ${INGEST_LOG_LEVEL:-errors}"
    echo "ID_XFORM = ${ID_TRANSFORM:-none}${ALLOW_ID_TRANSFORM:+  allow=${ALLOW_ID_TRANSFORM}}"
    if [[ ${#INPUT_FILES_ARGS[@]} -gt 0 ]]; then
      echo "FILES    = ${INPUT_FILES_ARGS[*]}  (subset)"
    else
      echo "FILES    = (all ${INPUT_FORMAT:-parquet} files in DATA_DIR)"
    fi
    echo "Reports  = ${REPORTS_DIR}/${SESSION_RECORD_NAME}.{time,rec}"
  fi
  echo "-----------------"
  if is_dba_sql_target "$RUN"; then
    _validate_read_role_release 0 >&2 || true
  fi
  echo
  echo

  case "$RUN" in
    run_create_tables)         run_create_tables         ;;
    run_ingestion)             run_ingestion             ;;
    run_create_pk_in_parallel) run_create_pk_in_parallel ;;
    run_drop_pk_in_parallel)   run_drop_pk_in_parallel   ;;
    run_create_consolidated_view) run_create_consolidated_view ;;
    run_create_q3c_indexes)    run_create_q3c_indexes    ;;
    run_create_mag_indexes)    run_create_mag_indexes    ;;
    run_create_btree_indexes)  run_create_btree_indexes  ;;
    run_create_pgsphere_indexes) run_create_pgsphere_indexes ;;
    run_generate_report)
      uv run python ingest/report_logs.py \
        -i "./reports/${SCHEMA}*"/*.rec \
        -o "./reports/${SCHEMA}_summary.csv"
      ;;
    run_plot_report)
      uv run python ingest/report_logs.py \
        --plot \
        --csv "./reports/${SCHEMA}_summary.csv" \
        --outdir "./reports/${SCHEMA}/plots" \
        --x-axis datetime \
        --connect-lines
      ;;
    run_open_ingest_window)  run_open_ingest_window  ;;
    run_close_ingest_window) run_close_ingest_window ;;
    run_ensure_read_role)    run_ensure_read_role    ;;
    run_grant_dr_read)       run_grant_dr_read       ;;
    *)
      echo "Error: unknown target: '${RUN}'" >&2
      echo >&2
      usage >&2
      exit 1
      ;;
  esac
}

main
