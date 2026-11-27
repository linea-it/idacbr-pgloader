-- Close the ingest window: transfer ownership to the catalog owner and revoke
-- write/DDL from the service role on the schema.
--
-- Release-agnostic: profile variables (schema set explicitly in the .ini).
--
--   ./ingest/run.sh -p dba_lsst_dp2 run_close_ingest_window

\set ON_ERROR_STOP on

SET ROLE :"dba_role";

REASSIGN OWNED BY :"ingest_role" TO :"catalog_owner";

REVOKE CREATE ON SCHEMA :"schema" FROM :"ingest_role";
REVOKE ALL ON ALL TABLES IN SCHEMA :"schema" FROM :"ingest_role";
REVOKE ALL ON ALL SEQUENCES IN SCHEMA :"schema" FROM :"ingest_role";
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA :"schema" FROM :"ingest_role";

ALTER DEFAULT PRIVILEGES FOR ROLE :"ingest_role" IN SCHEMA :"schema"
  REVOKE ALL ON TABLES FROM :"ingest_role";
ALTER DEFAULT PRIVILEGES FOR ROLE :"ingest_role" IN SCHEMA :"schema"
  REVOKE ALL ON SEQUENCES FROM :"ingest_role";

REVOKE USAGE ON SCHEMA :"schema" FROM :"ingest_role";
