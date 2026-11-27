-- Ensure the Data Release read role (LSST DP1 production pattern).
-- Historical equivalent:
--   CREATE ROLE grp_lsst_dp1_ro NOLOGIN;
--   COMMENT ON ROLE grp_lsst_dp1_ro IS 'Restricted read for the LSST Data Preview 1 (DP1)';
--   GRANT grp_lsst_dp1_ro TO <read_role_member>;  -- optional (read_role_member in the .ini)
--
-- Idempotent: CREATE only when missing; COMMENT is reapplied; member only when configured.
--
--   ./ingest/run.sh -p dba_lsst_dp1 run_ensure_read_role
--   (also called automatically by run_grant_dr_read)
--
-- Note: psql variables (:read_role) do not expand inside DO $$; we use set_config + current_setting.

\set ON_ERROR_STOP on

SET ROLE :"dba_role";

SELECT set_config('idac.read_role', :'read_role', false);

DO $do$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_roles WHERE rolname = current_setting('idac.read_role')
  ) THEN
    EXECUTE format(
      'CREATE ROLE %I NOLOGIN',
      current_setting('idac.read_role')
    );
    RAISE NOTICE 'Read role created: %', current_setting('idac.read_role');
  ELSE
    RAISE NOTICE 'Read role already exists: %', current_setting('idac.read_role');
  END IF;
END
$do$;

COMMENT ON ROLE :"read_role" IS :'read_role_comment';

\if :{?read_role_member}
GRANT :"read_role" TO :"read_role_member";
\endif
