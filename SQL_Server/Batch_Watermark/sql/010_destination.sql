/* ============================================================================
   010_destination.sql

   One-time setup: database, UTILITIES schema, and the grants the runtime role
   needs to operate the flow.

   WHAT THE FLOW CREATES AUTOMATICALLY (no manual DDL needed)
   ----------------------------------------------------------
   <dest_db>.<source_schema>_STAGE.<TABLE>
       Permanent table, DATA_RETENTION_TIME_IN_DAYS = 0.
       Created by `Ensure Stage Table` (UpdateSnowflakeTable, Create If Not Exists).
       Snowpipe Streaming landing zone; merged rows are DELETE-d each cycle.

   <dest_db>.<source_schema>.<TABLE>
       Permanent table, DATA_RETENTION_TIME_IN_DAYS = 1.
       Created by `Ensure Target Table` on first run, then by MERGE_STAGE on
       the first merge (CREATE TABLE IF NOT EXISTS ... LIKE stage_table).
       One row per source primary key. MAX(<watermark_col>) here is the watermark.

   Both schemas are also auto-created by the flow's `Create MSSQL Schema` and
   `Create MSSQL Stage Schema` processors (UpdateSnowflakeSchema). The runtime role
   therefore needs CREATE SCHEMA on the database — granted below.

   WHAT THIS SCRIPT CREATES
   ------------------------
   <dest_db>.UTILITIES   — shared schema for the MERGE_STAGE and FRESHNESS
                           stored procedures (run 040_merge.sql next).

   THERE IS NO CONTROL TABLE.
   The watermark is recomputed from the target table every cycle, so there is no
   stored bound that can drift from the data it describes.

   ============================================================================ */
USE ROLE ACCOUNTADMIN;

CREATE DATABASE IF NOT EXISTS FACETS_BRONZE
  COMMENT = 'Destination for the MSSQL batch-watermark Openflow flow.';

/* UTILITIES holds the shared MERGE_STAGE and FRESHNESS procedures.
   Source-schema target and stage schemas are created dynamically by the flow. */
CREATE SCHEMA IF NOT EXISTS FACETS_BRONZE.UTILITIES
  COMMENT = 'Shared stored procedures for all watermark flows in this database.';

/* ----------------------------------------------------------------------------
   GRANTS TO THE RUNTIME ROLE

   The flow runs as the runtime execute_as_role.

   CREATE SCHEMA — lets the flow's schema-creation processors auto-create
     <source>_STAGE and <source> schemas on first run.

   USAGE + CREATE TABLE on FUTURE SCHEMAS — ensures the runtime role can use
     and populate schemas it creates (belt-and-suspenders: as owner it already
     has these, but FUTURE grants cover schemas created by other roles too).

   SELECT/INSERT/UPDATE/DELETE on FUTURE TABLES — covers tables in any schema
     in the database, so merges and stage clears work without per-table grants.

   USAGE on UTILITIES — lets the runtime role call the stored procedures.

   CREATE PROCEDURE on UTILITIES — not needed for the runtime role (setup script
     creates the procs as ACCOUNTADMIN), but included so the runtime role can
     recreate them if needed.
   ---------------------------------------------------------------------------- */

SET runtime_role = 'OPENFLOW_RUNTIME_ROLE';

GRANT USAGE ON DATABASE FACETS_BRONZE TO ROLE IDENTIFIER($runtime_role);
GRANT CREATE SCHEMA ON DATABASE FACETS_BRONZE TO ROLE IDENTIFIER($runtime_role);

GRANT USAGE ON FUTURE SCHEMAS IN DATABASE FACETS_BRONZE        TO ROLE IDENTIFIER($runtime_role);
GRANT CREATE TABLE ON FUTURE SCHEMAS IN DATABASE FACETS_BRONZE TO ROLE IDENTIFIER($runtime_role);

GRANT SELECT, INSERT, UPDATE, DELETE
    ON FUTURE TABLES IN DATABASE FACETS_BRONZE
    TO ROLE IDENTIFIER($runtime_role);

GRANT USAGE, CREATE PROCEDURE ON SCHEMA FACETS_BRONZE.UTILITIES
    TO ROLE IDENTIFIER($runtime_role);

GRANT USAGE ON FUTURE PROCEDURES IN SCHEMA FACETS_BRONZE.UTILITIES
    TO ROLE IDENTIFIER($runtime_role);

SHOW GRANTS ON DATABASE FACETS_BRONZE;
