# ingest

DuckDB → PostgreSQL toolkit (LSST Object and single-table loads).

Main documentation: [README.md](../README.md) at the repository root.

```bash
./ingest/run.sh help
./ingest/run.sh -p lsst_dp2 run_create_tables

# Ingest: one transaction per file; default log = errors plus the summary
# INGEST_LOG_LEVEL=all|success|errors
# Reports: reports/<schema>/ingest_<ts>/{ingest_summary.txt,failed_files.txt,ingest_files.jsonl}
INGEST_LOG_LEVEL=errors ./ingest/run.sh -p validacao run_ingestion
```
