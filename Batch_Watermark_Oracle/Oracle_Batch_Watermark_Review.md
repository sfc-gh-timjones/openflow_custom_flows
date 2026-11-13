# Oracle Batch Watermark — Deployment Guide

Incremental (watermark-based) load from Oracle into Snowflake using Openflow.
Each scheduled run fetches only rows newer than the last-seen watermark for each configured table.

---

## Folder Contents

| File / Folder | Purpose |
|---|---|
| `oracle_batch_watermark_v9.json` | Flow to import into Openflow |
| `sql/010_destination.sql` | One-time Snowflake setup — UTILITIES schema and grants |
| `sql/040_merge.sql` | Creates the `UTILITIES.MERGE_STAGE` stored procedure |
| `archive_flows/` | Previous versions — do not import |

---

## Step 1 — Run the SQL setup scripts

Run these once against the destination Snowflake account, in order. `010_destination.sql` requires ACCOUNTADMIN for the initial grants section.

```
sql/010_destination.sql   -- creates PROD_RAW.UTILITIES schema, grants to OPENFLOW_ONPREM_EXECUTE_AS_RL
sql/040_merge.sql         -- creates PROD_RAW.UTILITIES.MERGE_STAGE procedure and FRESHNESS procedure
```

These only need to be run once. Re-running them is safe — all statements are idempotent.

---

## Step 2 — Upload the Oracle JDBC driver

If not already uploaded to this Openflow deployment:

1. Download `ojdbc11.jar` from [Oracle JDBC Downloads](https://www.oracle.com/database/technologies/appdev/jdbc-downloads.html)
2. In the Openflow UI go to **Assets → Upload** and select the JAR
3. Note the asset name — you will reference it in Step 4

---

## Step 3 — Import the flow

In the Openflow UI:

1. Go to **Flow Registry → Import**
2. Upload `oracle_batch_watermark_v9.json`

> **Note:** The parameter context is currently named **MSSQL Batch Watermark Parameters** and uses `sqlserver_*` parameter names — a known leftover from the MSSQL fork. After import, rename the context and the four connection parameters to `oracle_connection_url`, `oracle_user`, `oracle_password`, and `oracle_jdbc_driver`, then update the **Oracle Source Pool** controller service to reference the renamed parameters.

---

## Step 4 — Configure parameters

### Pre-set — no changes needed

| Parameter | Pre-set value |
|---|---|
| `Destination Database` | `PROD_RAW` |
| `Snowflake Warehouse` | `OPENFLOW_WH` |
| `Snowflake Role` | `OPENFLOW_ONPREM_EXECUTE_AS_RL` |
| `Source Tables` | `COHSADMIN.PROV:LAST_MODIFIED_DATE, COHSADMIN.VENDOR:LAST_MODIFIED_DATE, COHSADMIN.VENDOR_ADDRESS:LAST_MODIFIED_DATE` |
| `Safety Lag Seconds` | `10` |
| `merge_procedure_schema` | `UTILITIES` |
| `Snowflake Authentication Strategy` | `SNOWFLAKE_MANAGED` |

### Must fill after import

| Parameter | Description |
|---|---|
| `oracle_connection_url` | JDBC URL, e.g. `jdbc:oracle:thin:@//<hostname>:1521/<service_name>` |
| `oracle_user` | Oracle service account username |
| `oracle_password` | Oracle password — **sensitive**, must be re-entered after every import |
| `oracle_jdbc_driver` | Select the `ojdbc11.jar` Reference asset uploaded in Step 2 |

---

## Step 5 — Enable controller services and start

1. In the Openflow canvas, enable the **Oracle Source Pool** controller service
2. Enable the **Snowflake Connection Service** controller service
3. Start all processors (right-click the process group → **Start**)

The flow runs on a timer schedule. It processes each table in `Source Tables` independently per run.

---

## How it works

For each table listed in `Source Tables` (`schema.TABLE:watermark_col` format):

```
Trigger Pull
 → Read Oracle UTC clock − Safety Lag Seconds           → upper bound (wm.upper)
 → Split table list into one FlowFile per table
 → Look up primary key from Oracle ALL_CONSTRAINTS      → wm.pk
 → Read MAX(watermark_col) from PROD_RAW target table   → lower bound (wm.since)
 → Fetch rows WHERE watermark_col IN (wm.since, wm.upper]
 → Stream rows to PROD_RAW.<schema>_STAGE.<table>       via Snowpipe Streaming
 → CALL PROD_RAW.UTILITIES.MERGE_STAGE(...)             upsert stage → target, clear stage
```

**Schemas and tables are created automatically on first run.** Stage tables are permanent (Snowpipe Streaming requires a stable channel).

The watermark lower bound is recalculated from the target table every run — there is no stored watermark that can drift.

---

## Monitoring

Call the `FRESHNESS` procedure to check lag and unmerged rows:

```sql
CALL PROD_RAW.UTILITIES.FRESHNESS('LAST_MODIFIED_DATE', 'COHSADMIN', 'COHSADMIN_STAGE');
```

Returns: table name, row count, max watermark, and unmerged staged rows per table.

---

## Limitations

| Limitation | Detail |
|---|---|
| **Single-column PKs only** | Tables with composite primary keys are skipped — logged as a setup error |
| **No delete capture** | Rows deleted in Oracle remain in Snowflake indefinitely |
| **UTC watermarks assumed** | If Oracle columns store local (non-UTC) time, point `Source Tables` at a UTC-normalized view instead |
| **No initial bulk load** | First run fetches from `1900-01-01` if the target is empty — large tables may time out; consider a one-time full load first |
