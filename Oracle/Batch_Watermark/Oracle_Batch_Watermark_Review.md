# Oracle Batch Watermark Flow

Incremental (watermark) load from Oracle into Snowflake using Openflow.

---

## Overview

For each table in **Source Tables**, the flow:
1. Reads the current UTC clock from Oracle (minus safety lag)
2. Looks up the primary key column(s) from `ALL_CONSTRAINTS`
3. Reads the current high-water mark from the Snowflake target table
4. Fetches the delta `(since, upper_bound]` from Oracle
5. Lands rows to the Snowflake stage table via Snowpipe Streaming
6. Calls the `MERGE_STAGE` stored procedure to merge stage → target

---

## Parameters

> **Note:** The current JSON still uses `sqlserver_*` parameter names (leftover from the MSSQL fork). After import, rename `sqlserver_connection_url`, `sqlserver_user`, `sqlserver_password`, and `sqlserver_jdbc_driver` to the `oracle_*` names below, then update the **Oracle Source Pool** controller service to reference the renamed parameters.

| Parameter | Sensitive | Description |
|-----------|-----------|-------------|
| `oracle_connection_url` | No | JDBC URL, e.g. `jdbc:oracle:thin:@//<hostname>:1521/<service_name>` |
| `oracle_user` | No | Oracle service account username |
| `oracle_password` | **Yes** | Oracle password — must be re-entered after every import |
| `oracle_jdbc_driver` | No | Select the `ojdbc11.jar` Reference asset uploaded in the Openflow UI |
| `Source Tables` | No | Comma-separated `schema.TABLE:watermark_col` entries, e.g. `COHSADMIN.PROV:LAST_MODIFIED_DATE,COHSADMIN.VENDOR:LAST_MODIFIED_DATE` |
| `Safety Lag Seconds` | No | Seconds to subtract from Oracle UTC for the upper bound (default: `10`) |
| `Destination Database` | No | Snowflake target database (pre-set: `PROD_RAW`) |
| `snowflake_destination_schema` | No | Snowflake destination schema. Default `${wm.schema}` mirrors the Oracle schema name automatically. |
| `merge_procedure_schema` | No | Schema holding the `MERGE_STAGE` procedure (pre-set: `UTILITIES`) |
| `Snowflake Warehouse` | No | Snowflake virtual warehouse (pre-set: `OPENFLOW_WH`) |
| `Snowflake Role` | No | Snowflake role (pre-set: `OPENFLOW_ONPREM_EXECUTE_AS_RL`) |
| `Snowflake Authentication Strategy` | No | Pre-set: `SNOWFLAKE_MANAGED` |

---

## Snowflake Prerequisites

Run the SQL scripts in the `sql/` folder once before starting the flow, in order:

```
sql/010_destination.sql   -- creates PROD_RAW.UTILITIES schema and grants
sql/040_merge.sql         -- creates PROD_RAW.UTILITIES.MERGE_STAGE and FRESHNESS procedures
```

- Stage table: `<Destination Database>.<oracle_schema>_STAGE.<table>` (e.g. `PROD_RAW.COHSADMIN_STAGE.PROV`)
- Target table: `<Destination Database>.<oracle_schema>.<table>` (e.g. `PROD_RAW.COHSADMIN.PROV`)
- Merge procedure: `<Destination Database>.UTILITIES.MERGE_STAGE(P_TABLE, P_PK, P_WM_COL, P_EXPECTED, P_BATCH, P_TARGET_SCHEMA, P_STAGE_SCHEMA)`

Stage and target schemas and tables are created automatically by the flow on first run.

---

## Oracle Requirements

- The service account needs `CREATE SESSION` and `SELECT` on all source tables.
- It also needs read access to `ALL_CONSTRAINTS` and `ALL_CONS_COLUMNS` for the PK lookup.
- Source tables must have a **watermark column** (e.g. `LAST_MODIFIED_DATE`) and a **single-column primary key**.

---

## Key Processor SQL

### Read Source Clock
Runs against Oracle. Returns the current UTC timestamp minus the safety lag.
```sql
SELECT TO_CHAR(
  SYS_EXTRACT_UTC(SYSTIMESTAMP) - NUMTODSINTERVAL(#{Safety Lag Seconds}, 'SECOND'),
  'YYYY-MM-DD"T"HH24:MI:SS.FF3'
) AS UPPER_BOUND
FROM DUAL
```

### Compose Source PK Query
Runs against Oracle. Looks up the primary key column(s) for the current table.
```sql
SELECT cc.COLUMN_NAME AS PK, COUNT(*) OVER () AS N
FROM ALL_CONSTRAINTS c
JOIN ALL_CONS_COLUMNS cc
  ON cc.OWNER = c.OWNER AND cc.CONSTRAINT_NAME = c.CONSTRAINT_NAME
WHERE c.OWNER = UPPER('${wm.schema}')
  AND c.TABLE_NAME = UPPER('${wm.table}')
  AND c.CONSTRAINT_TYPE = 'P'
```

### Compose Delta Query
Runs against Oracle. Fetches the delta window `(since, upper]`.
```sql
SELECT t.*, CAST(TO_TIMESTAMP('${wm.upper}', 'YYYY-MM-DD"T"HH24:MI:SS.FF3') AS TIMESTAMP(3)) AS INGESTED_AT
FROM "${wm.schema}"."${wm.table}" t
WHERE t."${wm.col}" > TO_TIMESTAMP('${wm.since}', 'YYYY-MM-DD"T"HH24:MI:SS.FF3')
  AND t."${wm.col}" <= TO_TIMESTAMP('${wm.upper}', 'YYYY-MM-DD"T"HH24:MI:SS.FF3')
```

### Compose Watermark Query
Runs against **Snowflake**. Reads the current high-water mark from the target table.
```sql
SELECT TO_CHAR(TRY_TO_TIMESTAMP(MAX("${wm.col}")), 'YYYY-MM-DD"T"HH24:MI:SS.FF3') AS SINCE
FROM PROD_RAW.${wm.schema}."${wm.table}"
```

---

## Processor Reference

Processors listed in pipeline order. Numbers match the flow as deployed in v9.

### Phase 1 — Scheduling & Setup

| # | Name | What It Does |
|---|---|---|
| 1 | **Trigger Pull** | Creates a blank FlowFile on a timer schedule to start one full pipeline run. The FlowFile carries no data — it's a timer tick. |
| 2 | **Read Source Clock** | Queries Oracle for the current UTC timestamp minus the safety lag. The result is the **upper bound** — rows newer than this are excluded to avoid catching in-flight transactions. |
| 3 | **Extract Source Clock** | Parses the JSON result and writes the upper-bound timestamp as `wm.upper` on the FlowFile so all downstream processors can reference it. |
| 4 | **Expand Table List** | Replaces the FlowFile content with the `#{Source Tables}` parameter value — a comma-separated list of `schema.table:watermark_col` entries. This bootstraps the per-table fan-out. |
| 5 | **Split Table List** | Splits the table list into individual FlowFiles, one per table. Everything after this point runs once per table, independently and in parallel. |
| 6 | **Parse Table Name** | Uses a regex to extract the schema and table name from the FlowFile content. |
| 7 | **Set Table Attributes** | Promotes the parsed values into the canonical `wm.table`, `wm.schema`, and `wm.col` attributes. From here on every processor uses these to reference the current table. |

### Phase 2 — Schema Preparation

| # | Name | What It Does |
|---|---|---|
| 8 | **Ensure Target Dest Schema** | Creates the destination schema (`${wm.schema}`) in Snowflake if it does not already exist. |
| 9 | **Ensure Target Stage Schema** | Creates the staging schema (`${wm.schema}_STAGE`) in Snowflake if it does not already exist. |

### Phase 3 — Primary Key Discovery

| # | Name | What It Does |
|---|---|---|
| 10 | **Compose Source PK Query** | Writes a SQL query into the FlowFile content that will look up the primary key column(s) from Oracle's `ALL_CONSTRAINTS`. Nothing is executed at this step. |
| 11 | **Get Source PK** | Executes the PK query against Oracle. Returns the PK column name and a count of PK columns (`N`) so the flow can detect composite keys. |
| 12 | **Set PK Attribute** | Parses the JSON result and sets `wm.pk` (column name) and `wm.pk.count` (number of PK columns) on the FlowFile. |
| 13 | **Check PK Is Single Column** | Routes to `ok` if `N == 1` (single-column PK). Routes to `Log Setup Errors` if the table has a composite PK, which this flow does not support. |

### Phase 4 — Watermark Lookup

The next processors determine whether the target table already exists in Snowflake before reading a watermark from it, preventing an error on first run.

| # | Name | What It Does |
|---|---|---|
| 14 | **Check Target Table Exists** | Queries Snowflake's `INFORMATION_SCHEMA.TABLES` and returns `1` if the target table exists, `0` if it doesn't. |
| 15 | **Set Target Table Exists Flag** | Parses the JSON result and writes the `TABLE_EXISTS` flag (0 or 1) as `wm.table_exists` on the FlowFile. |
| 16 | **Route: Table Already Exists?** | If `wm.table_exists == 1`, routes to `Compose Watermark Query`. If `0` (new table), routes directly to `Default Watermark If Empty`, skipping the watermark query entirely. |
| 17 | **Compose Watermark Query** | Writes a `SELECT MAX(watermark_column)` query into the FlowFile content. Nothing is executed at this step. |
| 18 | **Get Watermark From Target** | Executes the watermark query against the Snowflake target table. Routes two ways: `success` → `Set Watermark Attribute`; `failure` → `Default Watermark If Empty` (permissions or connection error — falls back to epoch start rather than stopping). |
| 19 | **Set Watermark Attribute** | Parses the JSON result and writes the watermark timestamp as `wm.since` on the FlowFile. |
| 20 | **Default Watermark If Empty** | If `wm.since` is already set, passes through unchanged. If empty (new table, empty table, or query failure), sets it to `1900-01-01T00:00:00.000` so the delta query fetches all rows. |

### Phase 5 — Delta Fetch

| # | Name | What It Does |
|---|---|---|
| 21 | **Compose Delta Query** | Writes the incremental SELECT query into the FlowFile — fetches all rows where the watermark column falls in `(wm.since, wm.upper]`. Nothing is executed at this step. |
| 22 | **Pull Delta Rows** | Executes the delta query against Oracle and returns the new or updated rows as Avro records. This is the main data pull step. |
| 23 | **Skip Table If No Changes** | If `executesql.row.count` is zero, routes to `unmatched` (auto-terminated — FlowFile is cleanly dropped). If rows exist, routes to `has_rows` and continues loading. |

### Phase 6 — Load to Snowflake

| # | Name | What It Does |
|---|---|---|
| 24 | **Sync Stage Table Schema** | Creates the Snowflake stage table from the Avro schema if it does not already exist. If the table exists and the Avro schema has a **new column**, runs `ALTER TABLE … ADD COLUMN` automatically. Type changes and column removals are ignored. |
| 25 | **Sync Target Table Schema** | Creates the Snowflake target table from the Avro schema if it does not already exist. Same partial schema evolution as the stage table. |
| 26 | **Load to Stage Table** | Streams the Avro records into the Snowflake stage table via Snowpipe Streaming. |
| 27 | **Compose Merge Call** | Writes a `CALL MERGE_STAGE(...)` SQL statement into the FlowFile, passing table name, PK column, watermark column, row count, and batch bounds. Nothing is executed at this step. |
| 28 | **Run Merge From Stage to Target** | Executes the `MERGE_STAGE` stored procedure in Snowflake, which upserts rows from stage into the target table by PK, then clears the merged rows from stage. Retries automatically on failure. |

### Error Routing

| # | Name | What It Does |
|---|---|---|
| 29 | **Log Setup Errors** | Catches and logs failure FlowFiles from the setup and discovery phases (scheduling, table parsing, schema creation, PK lookup, and the pre-flight table existence check). |
| 30 | **Log Load Errors** | Catches and logs failure FlowFiles from the load phase (delta fetch, stage/target table creation, row streaming, and the merge call). |

---

## Notes

- **First run:** The `UTILITIES` schema and `MERGE_STAGE` procedure must exist before the flow starts (run `sql/010_destination.sql` and `sql/040_merge.sql`). Stage and target schemas and tables are created automatically by the flow on the first run. If the target table is empty, the watermark query returns NULL and the flow falls back to `1900-01-01`.
- **Watermark column type:** Must be a `TIMESTAMP` or `DATE` type in Oracle. The flow formats and parses timestamps using `FF3` (millisecond) precision.
- **UTC watermarks assumed:** The upper bound is taken from Oracle's UTC clock (`SYS_EXTRACT_UTC`). If the source watermark column holds local (non-UTC) time, point `Source Tables` at a view that normalizes it to UTC first.
- **Multi-column PKs:** Tables with composite primary keys are routed to `Log Setup Errors` and skipped.
- **Monitoring:** Call `PROD_RAW.UTILITIES.FRESHNESS('LAST_MODIFIED_DATE', 'COHSADMIN', 'COHSADMIN_STAGE')` to check row counts, max watermark, and unmerged staged rows per table.
