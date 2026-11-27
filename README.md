# idacbr-pgloader

Load LSST catalogs (Parquet) into the IDAC-BR PostgreSQL database, with column groups and tract partitioning, a consolidated view, and helpers for primary keys, indexes, and session reports. Legacy catalogs in a single table (for example DES) use the same toolkit with `layout=single`.

> Operational split: **ingest server** (DuckDB / `run.sh`) → **database server** (PostgreSQL 18.1+, dedicated network).
> In the PoC the load ran on the database host. The loader's thread and RAM cost now sits on the ingest server.

---

## Contents

1. [Purpose](#1-purpose)
2. [Architecture and names](#2-architecture-and-names)
3. [Install and requirements](#3-install-and-requirements)
4. [Scripts and options](#4-scripts-and-options)
   - [4.1 Parallel ingest (`layout=groups`)](#41-parallel-ingest-layoutgroups)
   - [4.2 Single-table ingest (`layout=single`)](#42-single-table-ingest-layoutsingle)
   - [4.3 DBA window (both layouts)](#43-dba-window-both-layouts)
   - [4.4 INI configuration](#44-ini-configuration)
   - [4.5 Python and utilities](#45-python-and-utilities)
5. [Examples](#5-examples)
   - [5.1 Shared setup](#51-shared-setup)
   - [5.2 DBA window](#52-dba-window)
   - [5.3 Parallel ingest (groups)](#53-parallel-ingest-groups)
   - [5.4 Single-table ingest](#54-single-table-ingest)
   - [5.5 Pilot / validation (groups)](#55-pilot--validation-groups)
   - [5.6 Mock data](#56-mock-data)
   - [5.7 Python directly](#57-python-directly)
6. [Appendix: Postgres tuning and extensions](#6-appendix-postgres-tuning-and-extensions)

---

## 1. Purpose

This repository is the pipeline that:

- reads `.parq` / `.parquet` files (the Object catalog and similar products);
- creates parent tables and partitions in Postgres, by scientific column group and by tract range;
- loads in parallel (DuckDB → Postgres);
- materializes the DP2 logical schema, including **24 magnitudes** derived from fluxes that are absent from the physical Parquet;
- creates the primary key, the access view, spatial and B-tree indexes, and session reports.

| Release | Role in this pipeline |
|---|---|
| `DP0` | PoC group map (Object Lite) |
| `DP1_MOCK` | Test / mock variant |
| `DP2` | Dense groups plus derived magnitudes; current production map |

**IDAC access pattern (DP1 single table / DP2 multi-group):**

| Layer | Object | Column names |
|---|---|---|
| Physical | `objects_*` (parent / partitions) | LSST CamelCase (`"objectId"`, …) |
| Logical | view `SCHEMA.object` | **snake_case** (`object_id`, `g_psf_mag`, …) — SQL **without quotes** |

---

## 2. Architecture and names

| Role | Host | What to size |
|---|---|---|
| Loader / DuckDB | **Ingest server** | `WORKERS` (for example 12), Parquet storage I/O, network to the database |
| PostgreSQL | **Database server** | `shared_buffers`, `fsync`, `autovacuum`, … |

- **`--dp` / `DP`**: required with `layout=groups` — `DP0` \| `DP1_MOCK` \| `DP2` (the loader column map).
- **`schema`**: Postgres schema name (for example `lsst_dp2`, `lsst_dr1`, `validacao`) — set explicitly in the profile.
- **Tables**: physical identifiers are **lowercase**. Parent `objects_<group>`; partitions `objects_NNN_<group>`.
- **Tract in the file name**: `tract_<n>` (DP0/DP1) or `object_<n>` (DP2, for example `object_10053_....parq`).
- **`DATA_DIR`**: only the **first level** of the directory is listed (use symlinks if the files live in subfolders).
- Extension `.parq`: use `read_parquet('file.parq')` (the `FROM 'file'` shortcut may not detect it).
- Column order on ingest must match the Parquet file and the group map.

**DP2 magnitudes:** the physical Parquet has about **1224** columns; the logical schema has about **1248**. The 24 `*_psfMag` / `*_psfMagErr` / `*_cModelMag` / `*_cModelMagErr` values are computed in the `SELECT`. In the DP2 map, PSF magnitudes land in `grupo12` and cModel magnitudes in `grupo13`:

```text
mag    = CASE WHEN flux > 0 THEN -2.5 * log10(flux) + 31.4 ELSE NULL END
magErr = CASE WHEN flux > 0 THEN 1.0857362 * fluxErr / flux ELSE NULL END
```

---

## 3. Install and requirements

### 3.1 OS and Postgres

- Linux (Rocky / RHEL / AlmaLinux 8.x or similar) with a toolchain (`Development Tools`, and so on)
- PostgreSQL **18.1** (or 17+) on the destination cluster
- Extensions **`q3c`** and **`pg_sphere`**, installed **once** per database by a superuser / infrastructure DBA (before index builds; the loader only checks that they exist)
- **`psql`** on `PATH` (required by `run.sh`, including DBA targets)
- Destination schema: opened by the DBA with `run_open_ingest_window` (see §5.2)

### 3.2 DuckDB CLI and uv

```bash
# DuckDB CLI
curl https://install.duckdb.org | sh

# uv
curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"   # as the installer prints
```

### 3.3 Python environment

Python **3.8+** (3.10–3.13 recommended). On the ingest server `run.sh` activates a venv
(default `~/venv/idac_db`; override with `--venv` / `RUN_VENV` / `IDAC_DB_VENV`, or `--no-venv`).

```bash
uv venv ~/venv/idac_db --python 3.13
source ~/venv/idac_db/bin/activate   # adjust the path

# dependencies (load the env first; PyYAML is in requirements)
uv pip install -r ingest/requirements.txt

# examples
./ingest/run.sh --venv ~/venv/idac_db -p lsst_dp2 run_ingestion
RUN_VENV=$HOME/venv/idac_db ./ingest/run.sh -p lsst_dp1_ssobject run_create_tables
```

### 3.4 Credentials

Prefer `.pgpass`. Local profiles live in `*.local.ini` (gitignored); do not commit passwords.

---

## 4. Scripts and options

Main files:

| Path | Role |
|---|---|
| `ingest/run.sh` | Operational wrapper (logs, targets) — **preferred entry point** |
| `conf/examples/profiles.ini` | Versioned profile template |
| `conf/local.ini` | Local copy (gitignored); pick a profile with `--profile` |
| `ingest/load_parquet_file_to_pg_one_table.py` | Python loader (argparse) |
| `ingest/validate_dp2_magnitudes_sample.py` | Local sample of derived magnitudes, plus a suggested ADQL/TAP query |
| `ingest/report_logs.py` | CSV summary / plots from `.rec` logs |
| `ingest/releases/lsst/dp2/schemas/Object.csv` | Column descriptions for `COMMENT ON COLUMN` (DP2 Object) |
| `ingest/releases/lsst/dp1/schemas/` | Object, DiaObject, SSObject, SSSource (DP1) |
| `ingest/releases/README.md` | `manifest.yaml` contract (`names`, layouts, validation) |
| `sample/` | Fake sample Parquet (`*NOT_REAL_DATA*`) |

Quick help:

```bash
./ingest/run.sh help
```

Two ingest modes share `run.sh` and the `.ini` profiles. Choose with `layout=`:

| | **Parallel (`groups`)** | **Single (`single`)** |
|---|---|---|
| Typical use | LSST Object DP2 — tract partitions plus column groups | LSST DP1, DES, 2MASS — one table |
| Extra profile key | `dp = DP0` \| `DP1_MOCK` \| `DP2` | `table =` physical name |
| Physical tables | `objects_<group>` plus partitions (CamelCase columns) | Rubin: `"Object"` / `"SSObject"` (CamelCase); legacy: snake_case |
| Query view | `SCHEMA.object` (JOIN + snake_case) | Rubin: lowercase view + snake_case (`view_name`); legacy: query the table (no translation view) |
| Composite PK | yes (`objectId`, `tract`) | **no** |
| Q3C / pg_sphere indexes | coordinate-group partitions | physical table (if it has ra/dec) |

`layout=groups_flat` keeps the same column groups and the same `object` view, with one table per group and no `LIST (tract)`. See `./ingest/run.sh help`.

Full examples: [§5.3](#53-parallel-ingest-groups) and [§5.4](#54-single-table-ingest).

### 4.1 Parallel ingest (`layout=groups`)

LSST Object with **partitioning** by tract and by column group. Requires `dp` in the profile (column map; derived magnitudes on DP2).

| Target | Description |
|---|---|
| `run_create_tables` | Creates parents and partitions (`LIMIT 0` from one Parquet in `DATA_DIR`) |
| `run_ingestion [file.parq …]` | Loads Parquet files (all, or a subset) in parallel |
| `run_create_pk_in_parallel` | PK `("objectId","tract")` on every partition |
| `run_drop_pk_in_parallel` | Drops PKs (asks for confirmation) |
| `run_create_consolidated_view` | View `SCHEMA.object` — LEFT JOIN of the groups on `(objectId, tract)`, snake_case |
| `run_create_q3c_indexes` | Q3C on `coord_ra`/`coord_dec` in the coordinate-group partitions |
| `run_create_pgsphere_indexes` | GiST pg_sphere on the coordinate group |
| `run_create_mag_indexes` | Partial B-tree on `*Mag` (`MAG_INDEX_BANDS`, default `g,r,i`) |
| `run_create_btree_indexes` | B-tree on `BTREE_COLUMNS` (physical CamelCase). `objectId` and `tract` are already indexed by the PK |
| `run_generate_report` / `run_plot_report` | Session reports (`.rec`) |

### 4.2 Single-table ingest (`layout=single`)

One **physical table** per catalog (`table=` in the profile). **No PK** — q3c when ra/dec exist; btree on the identifiers.

Name style comes from the **survey / file** (`names` in the manifest; see `ingest/releases/README.md`):

| Origin | Physical table | Query |
|--------|----------------|-------|
| Rubin/LSST (`names: camel`) | Quoted CamelCase (`"SSObject"`, `"objectId"`) | Lowercase view (`view_name`) with **snake_case** columns (`ss_object_id`) |
| Legacy DES/2MASS (`names: snake`) | Already snake_case | No translation view — query the table |

DP1 profiles: `lsst_dp1_object` (alias `lsst_dp1_single`), `lsst_dp1_diaobject`, `lsst_dp1_ssobject`, `lsst_dp1_sssource`.

| Target | Description |
|---|---|
| `run_create_tables` | `CREATE TABLE … AS SELECT * FROM parquet LIMIT 0` |
| `run_ingestion [file.parq …]` | `INSERT` into the `table=` relation |
| `run_create_consolidated_view` | Rubin: view `view_name` (default `object`) in snake_case over the physical table. Legacy: do not use it (the table is already the query surface) |
| `run_create_q3c_indexes` | Q3C on the physical table (`q3c_ra_col` / `q3c_dec_col` in the profile) |
| `run_create_pgsphere_indexes` | GiST pg_sphere on the physical table |
| `run_create_mag_indexes` | Partial B-tree on `*Mag` (if those columns exist in the Parquet) |
| `run_create_btree_indexes` | B-tree on `BTREE_COLUMNS`; accepts view snake_case (`refBand` → `ref_band`). `objectId` and `tract` are already covered when a PK exists |
| `run_generate_report` / `run_plot_report` | Session reports |

**Do not use on single:** `run_create_pk_in_parallel`, `run_drop_pk_in_parallel`.

Indexes sit on the **physical table**. Rubin queries use the **view** (no quotes).

### 4.3 DBA window (both layouts)

Independent of `layout`. NiFi does **not** run these steps — only the DBA, via `psql` (`postgres/ingest/*.sql`).

| Target | Script | Effect |
|---|---|---|
| `run_open_ingest_window` | `open_ingest_window.sql` | Creates the schema; grants write to the service role |
| `run_close_ingest_window` | `close_ingest_window.sql` | Transfers ownership; revokes service-role write |
| `run_ensure_read_role` | `ensure_read_role.sql` | Creates `read_role` if missing (`NOLOGIN`; idempotent) |
| `run_grant_dr_read` | `ensure_read_role.sql` + `grant_dr_read.sql` | Ensures the role and `GRANT SELECT` on the schema |

DBA profile: a personal login (`usr_*`), not `<ingest_role>`. For LSST, **`read_role` is derived from the release** in `schema` or `dp`: `lsst_dp1` → `grp_lsst_dp1_ro`, `lsst_dp2` → `grp_lsst_dp2_ro`, `lsst_dr1` → `grp_lsst_dr1_ro`. Set `read_role` in the `.ini` only as an explicit override (it must match that pattern). Optional keys: `read_role_comment`, `read_role_member` (for example `<read_role_member>`), `ingest_role`, `catalog_owner`, `dba_role`.

### 4.4 INI configuration

**On the ingest server:** copy the template and name the profile:

```bash
cp conf/examples/profiles.ini conf/local.ini
# edit the [lsst_dp2], [validacao], … sections

./ingest/run.sh \
  --profile validacao \
  run_create_tables
```

Shortcuts: `-c` / `-p`. Without `--config`, `run.sh` uses `conf/local.ini` (and requires `--profile` when the file has sections).

Precedence: **export / command prefix** > **profile keys in the `.ini`**.

| INI key | Variable | `groups` | `single` |
|---|---|---|---|
| `layout` | `LAYOUT` | `groups` (default) | `single` |
| `schema` | `SCHEMA` | required | required |
| `pg_conn` | `PG_CONN` | required | required |
| `data_dir` | `DATA_DIR` | required | required |
| `workers` | `WORKERS` | required | required |
| `dp` | `DP` | **required** (`DP0` \| `DP1_MOCK` \| `DP2`) | — |
| `table` | `TABLE_NAME` | — | **required** (Rubin: CamelCase, for example `SSObject`) |
| `view_name` | `VIEW_NAME` | default `object` | Rubin: lowercase (`ssobject`); legacy: omit |
| `column_descriptions` | `COLUMN_DESCRIPTIONS` | default DP2 Object CSV | path to the release CSV |
| `q3c_ra_col` / `q3c_dec_col` | `Q3C_RA_COL` / `Q3C_DEC_COL` | default `coord_ra`/`coord_dec` | optional |
| `parquet_files` | `PARQUET_FILES` | optional | optional |
| `mag_index_bands` | `MAG_INDEX_BANDS` | optional | optional |
| `btree_columns` | `BTREE_COLUMNS` | optional (CamelCase) | optional (snake_case or CamelCase) |
| `btree_partial_not_null` | `BTREE_PARTIAL_NOT_NULL` | optional | optional |
| `id_transform` | `ID_TRANSFORM` | optional, PoC | rare |
| `allow_id_transform` | `ALLOW_ID_TRANSFORM` | with `id_transform` | with `id_transform` |
| `ingest_role` | `INGEST_ROLE` | DBA | DBA |
| `read_role` | `READ_ROLE` | DBA — optional; default `grp_lsst_<release>_ro` | same |
| `read_role_comment` | `READ_ROLE_COMMENT` | DBA (default per release) | DBA |
| `read_role_member` | `READ_ROLE_MEMBER` | DBA (for example `<read_role_member>`) | DBA |
| `catalog_owner` / `dba_role` | same | DBA | DBA |

`single` reads `.parquet` / `.parq`, and also FITS when `format=fits` (see the `visit_summary` profile).

Also: `RUN_CONFIG` / `RUN_PROFILE` are equivalent to `--config` / `--profile`.

**objectId:** the default is the Parquet value. Changing the id is optional and must be declared (`allow_id_transform = true` in the profile, or `ALLOW_ID_TRANSFORM=1` in the shell). Production profiles (`lsst_dp2`) must not set `id_transform`.

Session logs (local, **not in git**): `reports/${SCHEMA}/session_record_*.{time,rec}`.

### 4.5 Python and utilities

#### `load_parquet_file_to_pg_one_table.py`

Direct use (when not going through `run.sh`):

```bash
uv run ingest/load_parquet_file_to_pg_one_table.py --help
```

| Flag | Description |
|---|---|
| `--pg-conn` | Postgres connection string |
| `--schema-name` | Destination schema |
| `--layout` | `groups` (default, LSST Object) \| `groups_flat` \| `single` |
| `--table-name` | Required with `layout=single` |
| `--dp` | `DP0` \| `DP1_MOCK` \| `DP2` — required with `layout=groups` or `groups_flat` |
| `--data-dir` | Parquet directory |
| `--max-workers` | Parallel jobs |
| `--parquet-files` | Subset of files to load |
| `--create-tables` | Creates the destination from the template |
| `--create-temp-data` | Writes 5000 mock copies under `temp_data/` and exits |
| `--column-descriptions` | Comment CSV; DP2 default `releases/lsst/dp2/schemas/Object.csv` |
| `--id-transform` | `none` (default) \| `negate` \| `pow_base` — PoC; requires `--allow-id-transform` |
| `--id-base` | Factor for `pow_base` |
| `--allow-id-transform` | Explicit confirmation when `id-transform` is not `none` |
| `--create-pk-in-parallel` / `--drop-pk-in-parallel` | PK on the partitions |
| `--pk-column` | Default `objectId,tract` |
| `--create-consolidated-view` | Creates the consolidated view |
| `--view-name` | Default `object` |
| `--view-normalize-names` / `--no-view-normalize-names` | snake_case on the view (default: **on**) |
| `--create-q3c-indexes` | Q3C indexes (`--q3c-ra-col` / `--q3c-dec-col`) |
| `--create-pgsphere-indexes` | pg_sphere indexes (`--pgs-ra-col` / `--pgs-dec-col`) |
| `--create-mag-indexes` | Mag shortcut (`--mag-index-bands`) |
| `--create-btree-indexes` | Free B-tree (`--btree-columns`, optional `--btree-partial-not-null`) |
| `--pg-max-parallel-workers` / `--pg-maintenance-work-mem` | Session GUCs (PK / heavy indexes) |

#### `validate_dp2_magnitudes_sample.py`

Samples magnitudes with the same formulas as the loader (does not write to the database) and prints a suggested ADQL statement for the Rubin TAP.

| Argument | Description |
|---|---|
| `parquet` | Path to the `.parq` / `.parquet` |
| `-n` | Sample rows (default 20) |
| `--band` | `u\|g\|r\|i\|z\|y` (default `g`) |
| `--kind` | `psf` \| `cModel` (default `psf`) |

#### `report_logs.py`

Called by `run_generate_report` / `run_plot_report`. Folds `.rec` logs into a CSV and can draw plots.

---

## 5. Examples

Target reference: §4.1 (parallel), §4.2 (single), §4.3 (DBA).

### 5.1 Shared setup

```bash
cp conf/examples/profiles.ini conf/local.ini
# edit host, schema, data_dir, layout, dp or table, …
```

**Parallel profile (DP2 production)** — excerpt of `conf/local.ini`:

```ini
[lsst_dp2]
layout = groups
pg_conn = host=<HOST> dbname=<dbname> user=<ingest_role> port=5432
schema = lsst_dp2
data_dir = /data/ingest/lsst/download/dp2/Object
workers = 12
dp = DP2
```

**Single profile (DP1)** — excerpt of `conf/local.ini`:

```ini
[lsst_dp1_ssobject]
layout = single
table = SSObject
view_name = ssobject
column_descriptions = ingest/releases/lsst/dp1/schemas/SSObject.csv
pg_conn = host=<HOST> dbname=<dbname> user=<ingest_role> port=5432
schema = lsst_dp1
data_dir = /data/ingest/lsst/download/dp1/SSObject
workers = 2
btree_columns = ssObjectId
```

**DBA profile (DP1 single)** — `read_role` derived from `schema=lsst_dp1` → `grp_lsst_dp1_ro`:

```ini
[dba_lsst_dp1]
layout = single
pg_conn = host=<HOST> dbname=<dbname> user=usr_<login> port=5432
schema = lsst_dp1
# read_role_member = <read_role_member>
```

**DBA profile (DP2 groups)** — personal login (`usr_*`):

```ini
[dba_lsst_dp2]
layout = groups
pg_conn = host=<HOST> dbname=<dbname> user=usr_<login> port=5432
schema = lsst_dp2
data_dir = /data/ingest/lsst/download/dp2/Object
workers = 12
dp = DP2
# read_role → grp_lsst_dp2_ro (automatic)
```

One-off shell override (replaces the `.ini` value):

```bash
SCHEMA=validacao WORKERS=2 \
  ./ingest/run.sh -p lsst_dp2 run_ingestion
```

The `run.sh` header prints `CONFIG`, `profile`, `SCHEMA`, `DATA_DIR`, `WORKERS`, `DP` (groups) or `table` (single). Check it before a heavy load.

### 5.2 DBA window

Applies to **groups** and **single**. NiFi does not run these steps.

```bash
# open (before the load)
./ingest/run.sh -p dba_lsst_dp2 run_open_ingest_window

# close + read grant (after the load and indexes)
./ingest/run.sh -p dba_lsst_dp2 run_close_ingest_window
./ingest/run.sh -p dba_lsst_dp2 run_grant_dr_read
# optional: only create grp_lsst_dp2_ro on a test database, with no GRANT on the schema
# ./ingest/run.sh -p dba_lsst_dp2 run_ensure_read_role
```

For DP1 single, use profile `dba_lsst_dp1` with the matching `schema` and `read_role`.

Starting over (only with approval): `DROP SCHEMA … CASCADE` by hand, then `run_open_ingest_window`.

### 5.3 Parallel ingest (groups)

LSST DP2 production flow (`layout=groups`, profile `lsst_dp2`). Run it between opening and closing the DBA window (§5.2).

```bash
./ingest/run.sh -p lsst_dp2 run_create_tables
./ingest/run.sh -p lsst_dp2 run_ingestion
./ingest/run.sh -p lsst_dp2 run_create_pk_in_parallel
./ingest/run.sh -p lsst_dp2 run_create_consolidated_view

# indexes (optional, in whatever order you need)
./ingest/run.sh -p lsst_dp2 run_create_q3c_indexes
./ingest/run.sh -p lsst_dp2 run_create_pgsphere_indexes
./ingest/run.sh -p lsst_dp2 run_create_mag_indexes
BTREE_COLUMNS=g_psfMag,r_psfMag,i_psfMag \
  ./ingest/run.sh -p lsst_dp2 run_create_btree_indexes

# reports
./ingest/run.sh -p lsst_dp2 run_generate_report
./ingest/run.sh -p lsst_dp2 run_plot_report
```

NiFi / `app.nifi` (ingest only, in production):

```bash
./ingest/run.sh -p lsst_dp2 run_ingestion
# pilot subset:
./ingest/run.sh -p lsst_dp2 run_ingestion file1.parq file2.parq
```

Query through the view (no quotes):

```sql
SELECT object_id, g_psf_mag, g_psf_flux
FROM lsst_dp2.object
WHERE g_psf_mag BETWEEN 18 AND 22
LIMIT 20;
```

### 5.4 Single-table ingest

Flow with `layout=single` — **no PK**. Rubin: indexes on the CamelCase physical table, queries on the snake_case view. Legacy: query the table.

**LSST DP1 SSObject** (profile `lsst_dp1_ssobject` plus DBA `dba_lsst_dp1`):

```bash
./ingest/run.sh -p dba_lsst_dp1 run_open_ingest_window

./ingest/run.sh -p lsst_dp1_ssobject run_create_tables
./ingest/run.sh -p lsst_dp1_ssobject run_ingestion
./ingest/run.sh -p lsst_dp1_ssobject run_create_consolidated_view
./ingest/run.sh -p lsst_dp1_ssobject run_create_btree_indexes

./ingest/run.sh -p dba_lsst_dp1 run_close_ingest_window
./ingest/run.sh -p dba_lsst_dp1 run_grant_dr_read
```

Object / DiaObject / SSSource: the same targets with `-p lsst_dp1_object`, `lsst_dp1_diaobject`, `lsst_dp1_sssource`. Object has q3c (`coord_ra`/`coord_dec`).

**Legacy DES** (`names: snake`, no translation view):

```bash
# Gold
./ingest/run.sh -p des_y6_gold run_create_tables
./ingest/run.sh -p des_y6_gold run_ingestion

# Gold IR (WISE + DNF photo-z) — same Postgres schema des_y6_gold, table des_y6_gold_ir
./ingest/run.sh -p des_y6_gold_ir run_create_tables
./ingest/run.sh -p des_y6_gold_ir run_ingestion
./ingest/run.sh -p des_y6_gold_ir run_create_btree_indexes
# do not call run_create_consolidated_view
```

DP1 query (snake_case view):

```sql
SELECT ss_object_id, num_obs
FROM lsst_dp1.ssobject
LIMIT 10;
```

Physical table (CamelCase, for debugging):

```sql
SELECT "ssObjectId", "numObs"
FROM lsst_dp1."SSObject"
LIMIT 5;
```

### 5.5 Pilot / validation (groups)

Test schema (`validacao`), `layout=groups`, a few Parquet files — do not mix this with production.

```bash
./ingest/run.sh -p validacao run_create_tables

./ingest/run.sh -p validacao run_ingestion \
  object_10053_....parq

# or:
PARQUET_FILES='object_10053_....parq' \
  ./ingest/run.sh -p validacao run_ingestion
```

Magnitude sample plus TAP ([Object DP2](https://dp2.lsst.io/products/catalogs/object.html)):

```bash
uv run ingest/validate_dp2_magnitudes_sample.py \
  /path/object_10053_....parq -n 20 --band g --kind psf
```

View and indexes on the pilot:

```bash
./ingest/run.sh -p validacao run_create_pk_in_parallel
./ingest/run.sh -p validacao run_create_consolidated_view
./ingest/run.sh -p validacao run_create_mag_indexes
BTREE_COLUMNS=g_psfMag,r_psfMag,i_psfMag \
  ./ingest/run.sh -p validacao run_create_btree_indexes
```

### 5.6 Mock data

```bash
uv run ingest/load_parquet_file_to_pg_one_table.py --create-temp-data
# → temp_data/..._tract_0001.parquet … _5000.parquet
```

The copies are of `sample/dp1_object_scrambled_sample_NOT_REAL_DATA.parquet`. They are not a DP2 Object file.

### 5.7 Python directly (without `run.sh`)

**Groups:**

```bash
uv run ingest/load_parquet_file_to_pg_one_table.py \
  --pg-conn 'host=... dbname=... user=...' \
  --schema-name validacao \
  --data-dir /path/parquets \
  --max-workers 4 \
  --layout groups \
  --dp DP2 \
  --create-tables
```

**Single:**

```bash
uv run ingest/load_parquet_file_to_pg_one_table.py \
  --pg-conn 'host=... dbname=... user=...' \
  --schema-name lsst_dp1 \
  --data-dir /path/parquets \
  --max-workers 4 \
  --layout single \
  --table-name SSObject \
  --view-name ssobject \
  --column-descriptions ingest/releases/lsst/dp1/schemas/SSObject.csv \
  --create-consolidated-view
```

Prefer `run.sh` in normal operation (logs, profile, and `psql` for the DBA steps).

---

## 6. Appendix: Postgres tuning and extensions

### 6.1 Extensions

Install **once per database** as superuser (this is not part of the DBA window and not a job for `<ingest_role>`):

```sql
CREATE EXTENSION IF NOT EXISTS q3c;
CREATE EXTENSION IF NOT EXISTS pg_sphere;
```

`run_create_q3c_indexes` and `run_create_pgsphere_indexes` only **check** that the extension exists. If it is missing, they fail and ask for the `CREATE EXTENSION` above.

Build and install from the project documentation (`q3c`, `pgsphere`) if the cluster does not already have them.

### 6.2 Bulk-ingest window (database server)

Order: **1) record the settings → 2) ingest mode → 3) restore query mode**.

A typical query snapshot on `<dbname>` is `wal_level=logical`, high `shared_buffers`, `fsync=on`, `autovacuum=on`. With `wal_level=logical`, do **not** use the PoC setting `wal_level=minimal` unless the DBA agrees.

**Suggested reload for the load window (ingest server → database server):**

```sql
ALTER SYSTEM SET autovacuum = off;
-- optional (crash risk): ALTER SYSTEM SET fsync = off;
ALTER SYSTEM SET maintenance_work_mem = '10GB';
SELECT pg_reload_conf();
```

Avoid a huge `work_mem` with many parallel sessions. The loader already sets `maintenance_work_mem` / `max_parallel_workers` **for the session** while creating primary keys.

**After the load:** restore the recorded values (`fsync=on`, `autovacuum=on`, …), `pg_reload_conf()`, and `VACUUM ANALYZE` on the schema if the window allows it.

### 6.3 Temporary tablespace (optional)

```sql
CREATE TABLESPACE temp LOCATION '/path/to/temp_files';
ALTER SYSTEM SET temp_tablespaces = 'temp';
SELECT pg_reload_conf();
```

### 6.4 Read the current parameters

```sql
SELECT name, setting, unit, context, pending_restart
FROM pg_settings
WHERE name IN (
  'fsync','autovacuum','wal_level','max_wal_senders','shared_buffers',
  'work_mem','maintenance_work_mem','max_parallel_workers',
  'max_parallel_workers_per_gather','max_worker_processes'
)
ORDER BY name;
```

---

## Quick references

- Wrapper help: `./ingest/run.sh help`
- DP2 schema (SDM): https://sdm-schemas.lsst.io/ (Object)
- DP2 Object product / TAP: https://dp2.lsst.io/products/catalogs/object.html
