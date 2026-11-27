-- Grant schema read to the Data Release group (after the window is closed).
-- Historical equivalent (LSST DP1):
--   GRANT USAGE ON SCHEMA lsst_dp1 TO grp_lsst_dp1_ro;
--   GRANT SELECT ON ALL TABLES IN SCHEMA lsst_dp1 TO grp_lsst_dp1_ro;
--   ALTER DEFAULT PRIVILEGES IN SCHEMA lsst_dp1 GRANT SELECT ON TABLES TO grp_lsst_dp1_ro;
--
-- Before this script, run_grant_dr_read runs ensure_read_role.sql (CREATE ROLE +
-- COMMENT; optional UserQuery member).
-- Registering the role in UserQuery is a separate step.
--
--   ./ingest/run.sh -p dba_lsst_dp1 run_grant_dr_read

\set ON_ERROR_STOP on

SET ROLE :"dba_role";

GRANT USAGE ON SCHEMA :"schema" TO :"read_role";
GRANT SELECT ON ALL TABLES IN SCHEMA :"schema" TO :"read_role";
GRANT SELECT ON ALL SEQUENCES IN SCHEMA :"schema" TO :"read_role";

ALTER DEFAULT PRIVILEGES FOR ROLE :"catalog_owner" IN SCHEMA :"schema"
  GRANT SELECT ON TABLES TO :"read_role";
ALTER DEFAULT PRIVILEGES FOR ROLE :"catalog_owner" IN SCHEMA :"schema"
  GRANT SELECT ON SEQUENCES TO :"read_role";
