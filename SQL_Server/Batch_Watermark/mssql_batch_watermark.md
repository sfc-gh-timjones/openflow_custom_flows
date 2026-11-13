# MSSQL Batch Watermark Flow

Incremental (watermark) load from SQL Server into Snowflake using Openflow.  
Forked from `Oracle_Batch_Watermark/Oracle_Batch_Watermark_Original.json`.

---

## Overview

For each table in **Source Tables**, the flow:
1. Reads the current UTC clock from SQL Server (minus safety lag)
2. Looks up the primary key column(s) from `INFORMATION_SCHEMA`
3. Reads the current high-water mark from the Snowflake target table
4. Fetches the delta `(since, upper_bound]` from SQL Server
5. Lands rows to the Snowflake stage table via Snowpipe Streaming
6. Calls the `MERGE_STAGE` stored procedure to merge stage → target

---

## Parameters

| Parameter | Sensitive | Description |
|-----------|-----------|-------------|
| `sqlserver_connection_url` | No | JDBC URL, e.g. `jdbc:sqlserver://host:1433;database=mydb;encrypt=true` |
| `sqlserver_user` | No | SQL Server service account username |
| `sqlserver_password` | **Yes** | SQL Server service account password |
| `sqlserver_jdbc_driver` | No | Path to `mssql-jdbc-<version>.jre11.jar` (upload as a Reference asset) |
| `MSSQL Source Schema` | No | Source schema name, e.g. `dbo` |
| `Source Tables` | No | Comma-separated `table:watermark_col` entries, e.g. `dbo.CUSTOMERS:UPDATED_AT,dbo.ORDERS:UPDATED_AT` |
| `Safety Lag Seconds` | No | Seconds to subtract from current UTC for the upper bound (default: `10`) |
| `Destination Database` | No | Snowflake target database, e.g. `FACETS_BRONZE` |
| `snowflake_destination_schema` | No | Snowflake destination schema. Default `${wm.schema}` mirrors the source schema name automatically. Hard-code to a fixed name to land all tables in one schema. |
| `merge_procedure_schema` | No | Schema holding the `MERGE_STAGE` procedure. Default: `UTILITIES` |
| `Snowflake Warehouse` | No | Snowflake virtual warehouse |
| `Snowflake Role` | No | Snowflake role |
| `Snowflake Authentication Strategy` | No | Default: `SNOWFLAKE_MANAGED` |
| `Snowflake Connection Strategy` | No | Default: `STANDARD` |

---

## Snowflake Prerequisites

The destination objects are created by the SQL scripts in the `sql/` folder of the watermark setup guide.

- Stage table: `<Destination Database>.<snowflake_destination_schema>_STAGE.<table>` (e.g. `FACETS_BRONZE.dbo_STAGE.CUSTOMERS`)
- Target table: `<Destination Database>.<snowflake_destination_schema>.<table>` (e.g. `FACETS_BRONZE.dbo.CUSTOMERS`)
- Merge procedure: `<Destination Database>.UTILITIES.MERGE_STAGE(P_TABLE, P_PK, P_WM_COL, P_EXPECTED, P_BATCH, P_TARGET_SCHEMA, P_STAGE_SCHEMA)`

The `UTILITIES` schema and `MERGE_STAGE` procedure must be created by running `sql/010_destination.sql` then `sql/040_merge.sql` before the flow starts. The stage/target schemas and tables are created automatically by the flow on first run.

---

## SQL Server Requirements

- The service account needs `SELECT` on source tables and `VIEW DEFINITION` (or access to `INFORMATION_SCHEMA`) to query primary keys.
- Source tables must have a **watermark column** (e.g. a `DATETIME2` `updated_at` column) and a **primary key**.

---

## Key Processor SQL

### Read Source Clock
Runs against SQL Server. Returns the current UTC timestamp minus the safety lag.
```sql
SELECT CONVERT(varchar(30), DATEADD(SECOND, -#{Safety Lag Seconds}, GETUTCDATE()), 126) AS UPPER_BOUND
```

### Build PK Query
Runs against SQL Server. Looks up the primary key column(s) for the current table.
```sql
SELECT cu.COLUMN_NAME AS PK, COUNT(*) OVER () AS N
FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc
JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE cu
  ON cu.CONSTRAINT_NAME = tc.CONSTRAINT_NAME
  AND cu.TABLE_SCHEMA = tc.TABLE_SCHEMA
WHERE tc.TABLE_SCHEMA = '#{MSSQL Source Schema}'
  AND tc.TABLE_NAME = '${wm.table}'
  AND tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
```

### Build Query
Runs against SQL Server. Fetches the delta window `(since, upper]`.
```sql
SELECT t.*, CAST('${wm.upper}' AS DATETIME2(3)) AS INGESTED_AT
FROM [#{MSSQL Source Schema}].[${wm.table}] t
WHERE t.[${wm.col}] > CAST('${wm.since}' AS DATETIME2(3))
  AND t.[${wm.col}] <= CAST('${wm.upper}' AS DATETIME2(3))
```

### Build Max Query
Runs against **Snowflake** (no change from Oracle version). Reads the current high-water mark.
```sql
SELECT TO_CHAR(MAX("${wm.col}"), 'YYYY-MM-DD"T"HH24:MI:SS.FF3') AS SINCE
FROM #{Destination Database}.TARGET."${wm.table}"
```

---

## Processor Reference

Processors listed in canvas order (top → bottom). Numbers match the flow as deployed in v8.

### Phase 1 — Scheduling & Setup

| # | Name | What It Does |
|---|---|---|
| 1 | **Trigger Pull** | Creates a blank FlowFile on a 10-minute schedule to start one full pipeline run. The FlowFile carries no data — it's a timer tick. |
| 2 | **Read Source Clock** | Queries SQL Server for current UTC minus the safety lag. The result is the **upper bound** — rows newer than this timestamp are excluded from the batch to avoid catching partial in-flight transactions. |
| 3 | **Extract Source Clock** | Parses the JSON result from the previous step and writes the upper-bound timestamp as `wm.upper` on the FlowFile so all downstream processors can reference it. |
| 4 | **Expand Table List** | Replaces the FlowFile content with the `#{Source Tables}` parameter value — a comma-separated list of table names. This bootstraps the per-table fan-out. |
| 5 | **Split Table List** | Splits the table list into individual FlowFiles, one per table. Everything after this point runs once per table, independently and in parallel. |
| 6 | **Parse Table Name** | Uses a regex to extract the table name from the FlowFile content and holds it as a raw attribute. |
| 7 | **Set Table Attributes** | Promotes the parsed table name into the canonical `wm.table` attribute and sets `wm.schema`. From here on every processor uses `${wm.table}` and `${wm.schema}` to reference the current table. |

### Phase 2 — Schema Preparation

| # | Name | What It Does |
|---|---|---|
| 8 | **Ensure Target Dest Schema** | Creates the destination schema in Snowflake if it does not already exist. Runs against Snowflake, not SQL Server. |
| 9 | **Ensure Target Stage Schema** | Creates the staging schema in Snowflake if it does not already exist. Runs against Snowflake, not SQL Server. |

### Phase 3 — Primary Key Discovery

| # | Name | What It Does |
|---|---|---|
| 10 | **Compose Source PK Query** | Writes a SQL query into the FlowFile content that will look up the primary key column(s) for the current table from SQL Server's `INFORMATION_SCHEMA`. Nothing is executed at this step. |
| 11 | **Get Source PK** | Executes the PK query against SQL Server. Returns the PK column name and a count of PK columns (`N`) so the flow can detect composite keys. |
| 12 | **Set PK Attribute** | Parses the JSON result and sets `wm.pk` (column name) and `wm.pk.count` (number of PK columns) on the FlowFile. |
| 13 | **Check PK Is Single Column** | Routes to `ok` if `N == 1` (single-column PK). Routes to `Log Setup Errors` if the table has a composite PK, which this flow does not support. |

### Phase 4 — Watermark Lookup

The next four processors run on a side track to the right of the main pipeline. They determine whether the target table already exists in Snowflake before trying to read a watermark from it, preventing a red error indicator on first run.

| # | Name | What It Does |
|---|---|---|
| 14 | **Check Target Table Exists** | Queries Snowflake's `INFORMATION_SCHEMA.TABLES` and returns `1` if the target table exists, `0` if it doesn't. |
| 15 | **Set Target Table Exists Flag** | Parses the JSON result and writes the `TABLE_EXISTS` flag (0 or 1) as `wm.table_exists` on the FlowFile. |
| 16 | **Route: Table Already Exists?** | If `wm.table_exists == 1`, routes to `Compose Watermark Query` to read the current high-water mark. If `0` (new table), routes directly to `Set Default Start`, skipping the watermark query entirely. |
| 17 | **Compose Watermark Query** | Writes a `SELECT MAX(watermark_column)` query into the FlowFile content. Nothing is executed at this step. |
| 18 | **Get Watermark From Target** | Executes the watermark query against the Snowflake target table. Routes two ways: `success` → `Set Watermark Attr` (query ran, even if the table is empty and MAX returns NULL); `failure` → `Set Default Start` (query itself failed, e.g. a permissions or connection error — the flow gracefully falls back to epoch start rather than stopping). |
| 19 | **Set Watermark Attribute** | Parses the JSON result and writes the watermark timestamp as `wm.since` on the FlowFile. |
| 20 | **Default Watermark If Empty** | Runs on every FlowFile that passes through this section. Uses a conditional expression: if `wm.since` already has a value (set by `Set Watermark Attribute`), it passes through unchanged. If `wm.since` is empty (new table, empty table, or watermark query failure), it sets it to `1900-01-01T00:00:00.000` so the delta query fetches all rows. |

### Phase 5 — Delta Fetch

| # | Name | What It Does |
|---|---|---|
| 21 | **Compose Delta Query** | Writes the incremental SELECT query into the FlowFile — fetches all rows where the watermark column falls in the window `(wm.since, wm.upper]`. Nothing is executed at this step. |
| 22 | **Pull Delta Rows** | Executes the delta query against SQL Server and returns the new or updated rows as Avro records. This is the main data pull step. |
| 23 | **Skip Table If No Changes** | If `executesql.row.count` is zero, routes to `unmatched` (auto-terminated — FlowFile is cleanly dropped and the pipeline stops for this table). If rows exist, routes to `has_rows` and continues loading. |

### Phase 6 — Load to Snowflake

| # | Name | What It Does |
|---|---|---|
| 24 | **Sync Stage Table Schema** | Creates the Snowflake stage table from the Avro schema if it does not already exist. If the table exists and the Avro schema contains a **new column**, it runs `ALTER TABLE … ADD COLUMN` automatically. Type changes and column removals are ignored. |
| 25 | **Sync Target Table Schema** | Creates the Snowflake target table from the Avro schema if it does not already exist. Same partial schema evolution as the stage table: new columns are added via `ALTER TABLE`, type changes and removals are ignored. |
| 26 | **Load to Stage Table** | Streams the Avro records into the Snowflake stage table via Snowpipe Streaming. |
| 27 | **Compose Merge Call** | Writes a `CALL MERGE_STAGE(...)` SQL statement into the FlowFile, passing the table name, PK column, watermark column, and batch bounds as arguments. Nothing is executed at this step. |
| 28 | **Run Merge From Stage to Target** | Executes the `MERGE_STAGE` stored procedure in Snowflake, which upserts rows from the stage table into the target table by PK, then truncates the stage. Retries automatically on failure (paced 5 s). |

### Error Routing

| # | Name | What It Does |
|---|---|---|
| 29 | **Log Setup Errors** | Catches and logs failure FlowFiles from the setup and discovery phases (scheduling, table parsing, schema creation, PK lookup, and the pre-flight table existence check). |
| 30 | **Log Load Errors** | Catches and logs failure FlowFiles from the load phase (delta fetch, stage/target table creation, row streaming, and the merge call). |

---

## Notes

- **First run:** The `UTILITIES` schema and `MERGE_STAGE` procedure must exist before the flow starts (run `sql/010_destination.sql` and `sql/040_merge.sql`). Stage and target schemas and tables are created automatically by the flow on the first run. If the target table is empty, the watermark query returns NULL and the flow falls back to the default start date (`1900-01-01`).
- **Watermark column type:** Must be `DATETIME2` (or `DATETIME`) in SQL Server. The flow casts ISO 8601 strings using `CAST(... AS DATETIME2(3))`.
- **Multi-column PKs:** The flow handles them via the `Single Column PK` branch; verify your tables have a single-column PK or extend the merge procedure accordingly.
