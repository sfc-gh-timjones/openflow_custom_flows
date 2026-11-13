/* ============================================================================
   010_destination.sql

   One-time setup: UTILITIES schema and the grants the runtime role needs to
   operate the flow.

   ROLES
   -----
   ACCOUNTADMIN  — grants OPENFLOW_ADMIN the privileges it needs to manage
                   schemas and procedures inside PROD_RAW.
   OPENFLOW_ADMIN — creates the UTILITIES schema and grants the runtime role
                   the privileges it needs to call procedures and manage tables.

   WHAT THE FLOW CREATES AUTOMATICALLY (no manual DDL needed)
   ----------------------------------------------------------
   PROD_RAW.<source_schema>_STAGE.<TABLE>
       Permanent table, DATA_RETENTION_TIME_IN_DAYS = 0.
       Created by `Ensure Stage Table` (UpdateSnowflakeTable, Create If Not Exists).
       Snowpipe Streaming landing zone; merged rows are DELETE-d each cycle.

   PROD_RAW.<source_schema>.<TABLE>
       Permanent table, DATA_RETENTION_TIME_IN_DAYS = 1.
       Created by `Ensure Target Table` on first run, then by MERGE_STAGE on
       the first merge (CREATE TABLE IF NOT EXISTS ... LIKE stage_table).
       One row per source primary key. MAX(<watermark_col>) here is the watermark.

   Both schemas are also auto-created by the flow's `Ensure Target Dest Schema` and
   `Ensure Target Stage Schema` processors (UpdateSnowflakeSchema). The runtime role
   therefore needs CREATE SCHEMA on the database.

   WHAT THIS SCRIPT CREATES
   ------------------------
   PROD_RAW.UTILITIES   — shared schema for the MERGE_STAGE and FRESHNESS
                          stored procedures (run 040_merge.sql next).

   THERE IS NO CONTROL TABLE.
   The watermark is recomputed from the target table every cycle, so there is no
   stored bound that can drift from the data it describes.

   ============================================================================ */

/* ============================================================================
   SECTION 1 — ACCOUNTADMIN
   Grant OPENFLOW_ADMIN the ability to manage objects in PROD_RAW.
   ============================================================================ */
USE ROLE ACCOUNTADMIN;

GRANT USAGE         ON DATABASE PROD_RAW TO ROLE OPENFLOW_ADMIN;
GRANT CREATE SCHEMA ON DATABASE PROD_RAW TO ROLE OPENFLOW_ADMIN;

SET runtime_role = 'OPENFLOW_ONPREM_EXECUTE_AS_RL';

/* Database-level grants to the runtime role — only ACCOUNTADMIN can issue these. */
GRANT USAGE         ON DATABASE PROD_RAW TO ROLE IDENTIFIER($runtime_role);
GRANT CREATE SCHEMA ON DATABASE PROD_RAW TO ROLE IDENTIFIER($runtime_role);

/* FUTURE grants ensure the runtime role automatically has access to any schema
   or table created later, including those auto-created by the flow. */
GRANT USAGE        ON FUTURE SCHEMAS IN DATABASE PROD_RAW TO ROLE IDENTIFIER($runtime_role);
GRANT CREATE TABLE ON FUTURE SCHEMAS IN DATABASE PROD_RAW TO ROLE IDENTIFIER($runtime_role);

GRANT SELECT, INSERT, UPDATE, DELETE
    ON FUTURE TABLES IN DATABASE PROD_RAW
    TO ROLE IDENTIFIER($runtime_role);

/* ALL grants cover schemas and tables that already exist (e.g. COHSADMIN,
   COHSADMIN_STAGE). Safe to run even if those schemas are empty or absent —
   Snowflake applies the grant to whatever currently exists without error. */
GRANT USAGE        ON ALL SCHEMAS IN DATABASE PROD_RAW TO ROLE IDENTIFIER($runtime_role);
GRANT CREATE TABLE ON ALL SCHEMAS IN DATABASE PROD_RAW TO ROLE IDENTIFIER($runtime_role);

GRANT SELECT, INSERT, UPDATE, DELETE
    ON ALL TABLES IN DATABASE PROD_RAW
    TO ROLE IDENTIFIER($runtime_role);

/* ============================================================================
   SECTION 2 — OPENFLOW_ADMIN
   Create the UTILITIES schema and grant the runtime role what it needs there.
   ============================================================================ */
USE ROLE OPENFLOW_ADMIN;

/* UTILITIES holds the shared MERGE_STAGE and FRESHNESS procedures.
   Source-schema target and stage schemas are created dynamically by the flow. */
CREATE SCHEMA IF NOT EXISTS PROD_RAW.UTILITIES
  COMMENT = 'Shared stored procedures for all watermark flows in this database.';

/* Runtime role needs USAGE to call procedures, and CREATE PROCEDURE so it can
   recreate them if needed. FUTURE PROCEDURES covers procs added later. */
GRANT USAGE, CREATE PROCEDURE ON SCHEMA PROD_RAW.UTILITIES
    TO ROLE IDENTIFIER($runtime_role);

GRANT USAGE ON FUTURE PROCEDURES IN SCHEMA PROD_RAW.UTILITIES
    TO ROLE IDENTIFIER($runtime_role);

/* Covers procedures already in UTILITIES if this script is re-run after 040. */
GRANT USAGE ON ALL PROCEDURES IN SCHEMA PROD_RAW.UTILITIES
    TO ROLE IDENTIFIER($runtime_role);

SHOW GRANTS ON DATABASE PROD_RAW;
