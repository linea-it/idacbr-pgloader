# Release manifests (`manifest.yaml`)

Contract **schema_version: 1**. `run.sh` and the loader do not read these files yet.
They are the versioned spec plus canonical examples.

## Layout

```
ingest/releases/
  <survey>/
    <release>/
      manifest.yaml
      schemas/          # COMMENT ON COLUMN CSVs (paths relative to the manifest)
      groups/           # layout=groups only — column maps (future)
```

Future lookup: `ingest/releases/${survey}/${release}/manifest.yaml`  
INI: `survey=` + `release=` (+ `table=`). Current DP1 profiles still set `layout` / `table` / `view_name` / `column_descriptions` explicitly (the manifest is not consumed yet).

| Path | Survey | Release | Role |
|------|--------|---------|------|
| `lsst/dp1/` | lsst | dp1 | `layout: single` (Object, DiaObject, SSObject, SSSource) |
| `lsst/dp2/` | lsst | dp2 | `layout: groups` (Object) and `layout: single` (`DiaObject`, `DiaSource`, `ForcedSourceOnDiaObject`, `VisitDetector`, `Source`, `ShearObject`, `IsolatedStarStellarMotions`, `ForcedSource`, `deep_coadd_input_summary` snake, **`visit_summary` FITS**) |
| `des/y6/` | des | y6 | `layout: single` (`des_y6_gold`, `des_y6_gold_ir`) |
| `twomass/psc/` | twomass | psc | `layout: single` + `format: csv` (target; scripts in `twomass/psc/legacy/`) |

DP1 profiles ready to ingest (in `conf/examples/profiles.ini`):
`lsst_dp1_object` (alias `lsst_dp1_single`), `lsst_dp1_diaobject`, `lsst_dp1_ssobject`, `lsst_dp1_sssource`.

`layout=single` has **no PK**. It gets q3c when the table has sky ra/dec, and a btree on the IDs. The PK exists only for `layout=groups` (Object partitions).

### Column names (`names`)

The style comes from the **survey / file**, not from the layout:

| `names` | When | Physical table | Query |
|---------|------|----------------|-------|
| `camel` | Rubin/LSST (CamelCase Parquet) | Keeps the names (`"SSObject"`, `"objectId"`) | Lowercase view + **snake_case** columns (`ssobject.ss_object_id`) |
| `snake` | Legacy (DES, 2MASS, …) or FITS with `names=snake` in the profile | Already snake_case (or renamed on load) | No translation view — query the table |

`names` is required for `layout=single`. DP2 `groups` is also `camel` (the `object` view already translates).

### FITS (`format=fits`, `layout=single` only)

Example profile: `lsst_dp2_visit_summary` in `conf/examples/profiles.ini`.

- `format=fits`, `fits_hdu=1` (per-detector table; ARCHIVE_* HDUs stay out)
- `data_dir` with one subdirectory per filter (`u`/`g`/`r`/…); recursive discovery
- `names=snake` renames FITS CamelCase on load (`photoCalib` → `photo_calib`)
- Useful indexes: Q3C on `ra`/`dec` plus btree (`visit`, `detector`, `id`). Do not use `run_create_mag_indexes` or pg_sphere with the Object defaults `coord_ra`/`coord_dec`.
- An optional view must be named **differently** from `table` (Postgres). With no view: omit `view_name` and run only create / ingest / indexes.

## Validation (parser)

```bash
# From the repo root (venv with ingest/requirements.txt, including PyYAML):
uv run ingest/validate_manifest.py
uv run ingest/validate_manifest.py --survey lsst --release dp1 --table SSObject
uv run ingest/validate_manifest.py --strict   # missing paths = error
```

API: `ingest/manifest.py` — `load_release`, `get_table`, `validate_manifest`,
`loader_flags_from_table` (map onto loader flags; not wired to `run.sh` yet).

## Boundary

| Manifest | INI / env |
|----------|-----------|
| layout, `names`, view, CSV, default indexes, groups.* | `pg_conn`, `data_dir`, `workers`, DBA roles |
| `pg_schema_default`, `read_role_*` | `schema=` (override), `parquet_files`, `id_transform` |

Future minimal profile:

```ini
[lsst_dp1_ssobject]
survey = lsst
release = dp1
table = SSObject
schema = lsst_dp1
data_dir = /data/ingest/lsst/download/dp1/SSObject
pg_conn = ...
workers = 4
```

Precedence: **env/CLI > INI > manifest**.

## LSST partitioning — what the manifest does

The manifest **does not change** the partitioning mechanics. It only **declares** that a table uses them, and with which parameters.

Two orthogonal partitions, both only with `layout: groups` (today: DP2 Object):

1. **Vertical (column groups)** — `GROUP_COLUMN_MAP` → `objects_*` tables, one slice of columns each; the `object` view JOINs on `(objectId, tract)`.
2. **Horizontal (tracts)** — `TRACT_TABLE_MAP` / `build_tract_table_map_from_files` — tracts in the Parquet names (`tract_<n>` or `object_<n>`) go to bases `objects_001`, `objects_002`, … (`max_tracts_per_table`).

`layout: single` (DP1 Object/Dia/SS, DES, 2MASS) is one physical table and has no PK.

Moving the map to `groups/Object.yaml` (a later phase) relocates config; the algorithm in the loader stays.

## 2MASS

Legacy scripts (behavior unchanged) live in `twomass/psc/legacy/` (`import_2mass.sh`, `index_2mass.sh`). `manifest.yaml` describes the target once that load moves to `layout: single` + `format: csv` in the toolkit. Until then, those scripts remain the operational source.
