-- Open the ingest window: create the schema and grant broad privileges to the
-- service role in that schema only (DDL + load + indexes via run.sh / NiFi).
--
-- Release-agnostic: variables injected by run.sh from the profile (schema, …).
-- Manual use:
--   psql "host=… dbname=<dbname> user=usr_…" \
--     -v schema=lsst_dp2 -v ingest_role=<ingest_role> -v dba_role=<dba_role> \
--     -f postgres/ingest/open_ingest_window.sql
--
-- Prefer:
--   ./ingest/run.sh -p dba_lsst_dp2 run_open_ingest_window

\set ON_ERROR_STOP on

SET ROLE :"dba_role";

CREATE SCHEMA IF NOT EXISTS :"schema";

GRANT USAGE, CREATE ON SCHEMA :"schema" TO :"ingest_role";

GRANT ALL ON ALL TABLES IN SCHEMA :"schema" TO :"ingest_role";
GRANT ALL ON ALL SEQUENCES IN SCHEMA :"schema" TO :"ingest_role";

ALTER DEFAULT PRIVILEGES IN SCHEMA :"schema"
  GRANT ALL ON TABLES TO :"ingest_role";
ALTER DEFAULT PRIVILEGES IN SCHEMA :"schema"
  GRANT ALL ON SEQUENCES TO :"ingest_role";
