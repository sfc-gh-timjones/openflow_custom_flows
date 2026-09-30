# MSSQL Full Load Ingestion - Snowpipe Streaming

Openflow (NiFi) flow: `mssql_full_load_ingestion_snowpipe_streaming.json`

Daily full load of SQL Server **views** into Snowflake. Every run replaces each production table with a fresh copy of its source view. Readers see the previous day's data until the new load commits atomically.

Every processor also has a `comments` field in the JSON explaining its role. This doc covers the overall design and the reasoning behind it.

## Pipeline (per table)

```
Trigger Ingestion (daily)
 → Set Table List               #{included_table_names} → table_list attribute
 → Build MSSQL Object List JSON  "a, b" → [{"fqn":"a"},{"fqn":"b"}]
 → Split MSSQL Object List       one FlowFile per table
 → Extract Names                 source.fqn
 → Derive Table Attributes       source.*, dest.*, load.id, chunk.rows
 → Fetch Source Table Schema     JSON table schema from SQL Server metadata
 → Extract Column List           source.columns (JSON array of names)
 → Create Snowflake Schema       #{snowflake_schema}
 → Create Stage Schema           #{snowflake_schema}_STAGE
 → Add Load Timestamp Column     schema JSON + _LOADED_AT
 → Create Production Table       Permanent, if not exists
 → Reconcile Production Schema   ALTER to match source (+ _LOADED_AT)
 → Remove Load Timestamp Column  schema JSON back to source columns only
 → Create Stage Table            Permanent, retention 0, if not exists
 → Reconcile Stage Schema        ALTER to match source
 → Clear Stage Table             DELETE FROM stage          ← once per table
 → Query MSSQL Object            SELECT *, chunked          ← fan-out: N chunks
 → Write to Snowflake Table      exactly-once Snowpipe Streaming into stage
 → Clear Chunk Content           empty the written chunk
 → Route by Chunk Count          N>1 → gate, N=1 → overwrite
 → Wait for All Chunks           MergeContent Defragment    ← fan-in: 1 FlowFile
 → Overwrite Production from Stage   INSERT OVERWRITE (explicit columns, _LOADED_AT = SYSDATE())  ← once per table
```

All failure relationships route to **Log Table Load Failure** (LogMessage, level error).

## Parameters

| Parameter | Purpose |
|---|---|
| `included_table_names` | Comma-separated 3-part SQL Server FQNs: `db.schema.view, ...` |
| `snowflake_database` | Target database |
| `snowflake_schema` | Target schema. Either a fixed name, or `${dest.schema}` to use the source schema name (resolved per FlowFile at runtime) |
| `snowflake_warehouse`, `snowflake_role` | Runtime warehouse and role |
| `sqlserver_connection_url`, `sqlserver_user`, `sqlserver_password`, `sqlserver_jdbc_driver` | SQL Server connection |

Stage tables go in `#{snowflake_schema}_STAGE` and use the same table names as production.

Tunable in-flow attribute: `chunk.rows` (default `500000`) in **Derive Table Attributes**.

## Required Snowflake privileges

The runtime role needs:
- `CREATE SCHEMA` on the database
- `CREATE TABLE` in both schemas
- `INSERT`, `SELECT` and `DELETE` on both schemas' tables
- Ownership or `ALTER` on the tables, for schema reconcile

## Design decisions

### Stage then INSERT OVERWRITE (not truncate-and-load)
The SQL Server connector's re-snapshot truncates the destination and streams straight back into it, so readers see an empty or partial table during the load. That's acceptable for a one-off CDC seed, but not for a daily reload of a table people are querying.

Instead, this flow loads a stage table and then runs `INSERT OVERWRITE`, which swaps the data atomically.

### Stage tables are persistent, in a separate `_STAGE` schema
An earlier version dropped and recreated `<TABLE>_STAGE` every run. That invalidated open Snowpipe Streaming channels (`Failed to flush rows to Invalid Ingest Channels`) and forced retry churn.

Stage tables now:
- live in `<schema>_STAGE` with the production table names
- are schema-reconciled each run
- are cleared with `DELETE` rather than dropped

### Tables must be Permanent
Snowpipe Streaming rejects temporary and transient tables. The stage table uses `DATA_RETENTION_TIME_IN_DAYS = 0`, which removes Time Travel. Permanent tables still get 7-day Fail-safe on deleted rows, and that can't be disabled.

### DDL runs before the query
`UpdateSnowflakeTable` with `Table Schema Strategy = FlowFile Content` needs a **JSON** table schema as FlowFile content. `MultiDatabaseFetchSourceTableSchema` produces it. This is the same pattern as the connector's *Perform Snapshot Load*.

ExecuteSQL replaces the content with Avro. That's why every create and reconcile step has to come before the query.

### `_LOADED_AT` load timestamp
Production tables get an extra column, `_LOADED_AT TIMESTAMP_NTZ`: the UTC time (`SYSDATE()`) the overwrite ran, the same value for every row in one load. Source columns such as `SYS_LAST_UPD_DTM` are copied through unchanged and reflect SQL Server time.

Why the column is added to the schema JSON rather than with an `ALTER`:
- Reconcile Production Schema drops columns that aren't in the source, so a plain `ALTER TABLE ADD COLUMN` would be undone on the next run.
- Instead, `_LOADED_AT` is appended to the schema JSON before the production DDL steps and removed again before the stage DDL steps. This is the same pattern as the connector's Add/Remove Snowflake Specific Columns, using UpdateRecord with the JSON Schema Reader and JSON Schema Writer services.
- As a result, stage tables contain source columns only.

### Explicit column list in the overwrite
Extract Column List saves the source column names (`source.columns`) before the query replaces the FlowFile content. The overwrite then uses them:

`INSERT OVERWRITE INTO prod ("A","B",...,"_LOADED_AT") SELECT "A","B",..., SYSDATE() FROM stage`

- The names are uppercased and quoted to match the `CASE_INSENSITIVE` DDL.
- Columns match by name, so the order of columns in the stage and production tables no longer matters.

### Chunking and the completion gate
- ExecuteSQL splits each table into chunks of `chunk.rows` rows (`Max Rows Per FlowFile = ${chunk.rows}`). Each chunk gets `fragment.identifier`, `fragment.index` and `fragment.count`.
- Everything before the query runs once per table, because each table is still a single FlowFile at that point. So `Clear Stage Table` never runs per chunk.
- **Wait for All Chunks** (MergeContent, Defragment mode) holds chunks until all `fragment.count` of them have arrived, then releases one FlowFile. That makes the overwrite run exactly once, after the whole table is in stage. It plays the same role as the connector's `Check if All Rows Stored`.
- `Clear Chunk Content` empties each chunk before the gate, so merging doesn't copy the table's data again on disk.
- `Output Batch Size` must stay **0**. ExecuteSQL only sets `fragment.count` when it's 0, and the gate needs that count.
  - Tradeoff: chunks are released only when the query finishes, so the runtime's content repository must be able to hold the largest table (or tables) loading at the same time.

### Exactly-once streaming
Without offsets, retrying a partially committed chunk would duplicate its rows in stage, and then in production. The write step uses:
- `Delivery Guarantee = Exactly once`
- `Record Offset = fragment.index × chunk.rows`. The offsets are deterministic, so a retried chunk resends the same offsets, and the rows already committed are skipped.
- `Snowpipe Channel Index = ${load.id}-(fragment.index mod 4)`
  - This gives 4 parallel channels per table.
  - They are new each load, so yesterday's committed offsets can't cause today's rows to be skipped.
- `Concurrency Group = <table>-<load.id>-<channel>` with `Max Tasks Per Group = 1`
  - This allows one writer per channel, so chunks on the same channel commit in order.
  - Otherwise a later chunk could commit first, and an earlier chunk's lower offsets would then be treated as already loaded.
- Retry 5× with `YIELD_PROCESSOR`, which keeps the queue order (`PENALIZE_FLOWFILE` would reorder it).

## Failure behavior

| Failure | Result |
|---|---|
| Any DDL, clear or query step fails | Retries where configured, then Log. Production is untouched. |
| A chunk's write fails after retries | That chunk goes to Log. Its siblings never complete the gate, and after `Max Bin Age` (24h) they go to Log too. Production keeps the previous load. |
| Overwrite fails | Log. Production keeps the previous load. The stage table holds the new data until the next run clears it. |

The next daily run reloads the table from scratch, so there's no manual clean-up.

## Operational notes and known limits
- **Schedule daily and never overlap runs.** A second run would `DELETE` stage while the first is still streaming into it.
- **Log Table Load Failure must be running.** Otherwise failures sit in its queue.
- **Channels accumulate:** 4 per table per load. Check with `SHOW CHANNELS IN SCHEMA <db>.<schema>_STAGE`.
- **`chunk.rows` is used in two places**, chunking and the offset math, so change it only in Derive Table Attributes.
- **Parameter substitution quirk:** `#{param}` isn't substituted inside EL string literals such as `${literal('#{x}')}`. Copy the parameter into an attribute first (see Set Table List).

## Alternative considered: COPY INTO
The planned fork, `mssql_full_load_ingestion_copy_into.json`, would:
1. upload Avro chunks to an internal stage;
2. run `BEGIN; DELETE FROM prod; COPY INTO prod ... MATCH_BY_COLUMN_NAME; COMMIT;`.

It needs no stage table and no channels. COPY's load history makes retries idempotent, and the transaction acts as the completion gate. Streaming is designed for continuous low-latency writes, while COPY is often the better fit for large daily full reloads.
