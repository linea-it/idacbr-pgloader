# Ingest configuration

| Path | Role |
|---|---|
| `conf/examples/profiles.ini` | Versioned template (profiles `lsst_dp2`, `validacao`, `des_y6_gold`, …) |
| `conf/local.ini` | Local copy on the ingest server (**gitignored**) |

```bash
cp conf/examples/profiles.ini conf/local.ini
# edit pg_conn, data_dir, …

./ingest/run.sh --profile lsst_dp2 run_create_tables
./ingest/run.sh -p validacao run_ingestion
```

`--config` / `-c` points at another `.ini` when needed. Default: `conf/local.ini`.

Catalogs in a **single table** (DES Y6 Gold, 2MASS, and similar): set `layout=single` and `table=…` in the profile (for example `[des_y6_gold]` in the template). This repository has no separate directory or code path for that case.
