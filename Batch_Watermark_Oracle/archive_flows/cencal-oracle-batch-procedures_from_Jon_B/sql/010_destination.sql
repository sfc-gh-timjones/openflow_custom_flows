/* ============================================================================
   010_destination.sql

   The database and two schemas the flow writes into. NO TABLES are created
   here: the flow creates both layers itself.

     STAGE.<TABLE>   created by the flow's `Ensure Stage Table`
                     (UpdateSnowflakeTable, Create Table If Not Exists) from the
                     fetched records. Append-only landing for Snowpipe Streaming.
                     Rows are DELETED once merged, so it holds only unmerged data.
     TARGET.<TABLE>  created by MERGE_STAGE (040) on first merge, LIKE its stage
                     table. One row per source primary key. THIS IS THE WATERMARK:
                     each cycle reads MAX(<last-updated column>) from here.

   There is no control table. The watermark is recomputed from TARGET every
   cycle, so there is no stored bound to drift from the data it describes.

   Run with:  snow sql -c <conn> -f 010_destination.sql -D "dest_db=<DEST_DB>" -D "runtime_role=<RUNTIME_ROLE>"
   ============================================================================ */
USE ROLE ACCOUNTADMIN;

CREATE DATABASE IF NOT EXISTS &dest_db
  COMMENT = 'Destination for the Oracle batch-watermark Openflow flow.';
CREATE SCHEMA IF NOT EXISTS &{ dest_db }.STAGE
  COMMENT = 'Snowpipe Streaming landing. Flow-created tables; merged rows are deleted.';
CREATE SCHEMA IF NOT EXISTS &{ dest_db }.TARGET
  COMMENT = 'Current state, one row per source PK. MAX(last-updated) here is the watermark.';

/* ----------------------------------------------------------------------------
   GRANTS TO THE RUNTIME'S EXECUTE-AS ROLE

   The flow runs as the runtime's execute_as_role, not as the role that created
   these objects; without these grants the first real execution fails with
   "Database '<db>' does not exist or not authorized", which reads like a typo.

   CREATE TABLE is needed on BOTH schemas because the flow creates every table.
   Tables the role creates it owns, so the FUTURE grants below are belt and
   braces for tables created any other way (for example by hand).
   DELETE on STAGE is how merged rows are cleared.
   ---------------------------------------------------------------------------- */
GRANT USAGE ON DATABASE &dest_db TO ROLE &{ runtime_role };
GRANT USAGE, CREATE TABLE ON SCHEMA &{ dest_db }.STAGE TO ROLE &{ runtime_role };
GRANT USAGE, CREATE TABLE, CREATE VIEW ON SCHEMA &{ dest_db }.TARGET TO ROLE &{ runtime_role };
GRANT SELECT, INSERT, UPDATE, DELETE ON FUTURE TABLES IN SCHEMA &{ dest_db }.STAGE TO ROLE &{ runtime_role };
GRANT SELECT, INSERT, UPDATE, DELETE ON FUTURE TABLES IN SCHEMA &{ dest_db }.TARGET TO ROLE &{ runtime_role };
GRANT USAGE ON FUTURE PROCEDURES IN SCHEMA &{ dest_db }.TARGET TO ROLE &{ runtime_role };
GRANT SELECT ON FUTURE VIEWS IN SCHEMA &{ dest_db }.TARGET TO ROLE &{ runtime_role };

SHOW GRANTS ON DATABASE &dest_db;
