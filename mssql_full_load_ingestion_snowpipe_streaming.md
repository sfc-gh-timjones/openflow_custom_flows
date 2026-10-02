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
 → Save Production Schema        schema JSON → prod.schema.json attribute
 → Remove Load Timestamp Column  schema JSON back to source columns only
 → Create Stage Table            Permanent, retention 0, if not exists
 → Reconcile Stage Schema        ALTER to match source
 → Clear Stage Table             DELETE FROM stage          ← once per table
 → Query MSSQL Object            SELECT *, chunked          ← fan-out: N chunks
 → Write to Snowflake Table      exactly-once Snowpipe Streaming into stage
 → Clear Chunk Content           empty the written chunk
 → Route by Chunk Count          N>1 → gate, N=1 → skip the gate
 → Wait for All Chunks           MergeContent Defragment    ← fan-in: 1 FlowFile
 → Restore Production Schema     prod.schema.json → FlowFile content
 → Create Production Table       Transient, 1-day Time Travel, if not exists
 → Reconcile Production Schema   ALTER to match source (+ _LOADED_AT)
 → Overwrite Production from Stage   INSERT OVERWRITE (explicit columns, _LOADED_AT = SYSDATE())  ← once per table
```

Every failure relationship (no failures are auto-terminated) goes to its own **Tag Failure: <step>** step (UpdateAttribute), then to **Log Table Load Failure** (LogMessage, level error). The Tag Failure steps sit in the column to the right of the main pipeline.

## Parameters

Parameter context: **SQL Server Ingestion Parameters**.

| Parameter | Purpose |
|---|---|
| `included_table_names` | Comma-separated 3-part SQL Server FQNs: `db.schema.view, ...` |
| `snowflake_database` | Target database |
| `snowflake_schema` | Target schema. Either a fixed name, or `${dest.schema}` to use the source schema name (resolved per FlowFile at runtime) |
| `snowflake_warehouse`, `snowflake_role` | Runtime warehouse and role |
| `sqlserver_connection_url`, `sqlserver_user`, `sqlserver_password`, `sqlserver_jdbc_driver` | SQL Server connection |
| `chunk_rows` | Rows per chunk, default `500000`. Size it by bytes: aim for roughly 50–500 MB per chunk (rows × average row width). It applies to all tables, and a load that's already running keeps the value it started with. |

Stage tables go in `#{snowflake_schema}_STAGE` and use the same table names as production.

Derive Table Attributes copies `#{chunk_rows}` into the `chunk.rows` attribute for each table.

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

### Stage tables are Permanent, production tables are Transient
- **Stage** must be permanent: Snowpipe Streaming rejects temporary and transient tables.
  - It uses `DATA_RETENTION_TIME_IN_DAYS = 0`, which removes Time Travel.
  - Permanent tables still get 7-day Fail-safe on deleted rows, which can't be disabled.
- **Production** is transient, with `DATA_RETENTION_TIME_IN_DAYS = 1`. Streaming never writes to it; only `INSERT OVERWRITE` does.
  - A daily full overwrite of a permanent table would keep every previous copy in 7-day Fail-safe. That's a large storage cost, and the data can be reloaded from SQL Server anyway.
  - The 1-day Time Travel still lets you undo a bad load.
- **Converting existing tables:** a permanent table can't be altered to transient. Production tables created before this change must be dropped (or recreated with `CREATE TRANSIENT TABLE … CLONE`), then re-granted.

### Schema handling: stage DDL before the load, production DDL after it
`UpdateSnowflakeTable` with `Table Schema Strategy = FlowFile Content` needs a **JSON** table schema as FlowFile content. `MultiDatabaseFetchSourceTableSchema` produces it. This is the same pattern as the connector's *Perform Snapshot Load*.

- **Stage DDL runs before the query**, because ExecuteSQL replaces the content with Avro and the stage table has to exist before streaming starts.
- **Production DDL runs after the gate, immediately before the overwrite.** Reconciling production at the start of the run would expose schema changes hours before the matching data: new columns would appear as all-NULL, and removed columns would vanish while the data was still the old load's. If the load then failed, production would be left with the new schema and the old data.
- **How the schema gets there:** Save Production Schema stores the schema JSON (with `_LOADED_AT`) in the `prod.schema.json` attribute early in the run. Restore Production Schema puts it back as content after the gate. This also guarantees production is built from the same schema the stage table was loaded with.
- **Result:**
  - The schema change and the new data reach production seconds apart.
  - If anything fails before that point, production keeps both its old schema and its old data.
  - Snowflake DDL commits on its own, so the `ALTER` and the `INSERT OVERWRITE` aren't one transaction. A few seconds is the practical minimum without `CREATE OR REPLACE … AS SELECT` or a table swap, and both of those lose grants, policies or streams.

### `_LOADED_AT` load timestamp
Production tables get an extra column, `_LOADED_AT TIMESTAMP_NTZ`: the UTC time (`SYSDATE()`) the overwrite ran, the same value for every row in one load. Source columns such as `SYS_LAST_UPD_DTM` are copied through unchanged and reflect SQL Server time.

Why the column is added to the schema JSON rather than with an `ALTER`:
- Reconcile Production Schema drops columns that aren't in the source, so a plain `ALTER TABLE ADD COLUMN` would be undone on the next run.
- Instead, `_LOADED_AT` is appended to the schema JSON and saved in `prod.schema.json` for the production DDL steps, then removed again before the stage DDL steps. This is the same pattern as the connector's Add/Remove Snowflake Specific Columns, using UpdateRecord with the JSON Schema Reader and JSON Schema Writer services.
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
| Any DDL, clear or query step fails | Retried 3× (`failure`, and PutSQL `retry` for transient errors), then Log. Production is untouched. |
| Production create or reconcile fails (after the load) | Retried 3×, then Log. Production keeps its old schema and old data; stage holds the new load. |
| A chunk's write fails after retries | That chunk goes to Log. Its siblings never complete the gate, and after `Max Bin Age` (24h) they go to Log too. Production keeps the previous load. |
| Overwrite fails | Retried 3× (`failure` and `retry`), then Log. Production keeps the previous load. The stage table holds the new data until the next run clears it. |

The next daily run reloads the table from scratch, so there's no manual clean-up.

## Failure logging and the event table

Each Tag Failure step stamps three attributes, in the same way as the connector's "Update Failure Reason With …" steps:
- `failure.step`: the name of the step that failed
- `failure.reason`: an error code, such as `SOURCE_QUERY_FAILED`, `SNOWPIPE_UPLOAD_FAILED`, `SCHEMA_RECONCILE_FAILED` or `CHUNK_GATE_FAILED`
- `failure.detail`: likely causes and what to check

The logger then writes one line per failure:

```
LOAD_FAILED reason=<code> step="<step>" source=<db.schema.view> target=<TABLE> load_id=<id> flowfile_uuid=<uuid> detail="<...>" error="<...>"
```

- `error` holds the SQL Server error message when the query step fails (`executesql.error.message`).
- Other processors don't put their error text on the FlowFile. Instead, the failing processor writes its own ERROR log entry, with the exception and stack trace, which normally includes the FlowFile uuid. Use `flowfile_uuid` to find it.

Openflow sends runtime logs to the **event table bound to the deployment**, so no extra setup is needed. To find the table:

```sql
SHOW OPENFLOW DATA PLANE INTEGRATIONS;
DESCRIBE OPENFLOW DATA PLANE INTEGRATION <integration_name>;  -- EVENT_TABLE property
```

Query failures:

```sql
SELECT TIMESTAMP, VALUE
FROM <event_table>
WHERE TIMESTAMP >= DATEADD(day, -1, CURRENT_TIMESTAMP())
  AND VALUE ILIKE '%LOAD_FAILED%'
ORDER BY TIMESTAMP DESC;

-- full error / stack trace for one failure
SELECT TIMESTAMP, VALUE
FROM <event_table>
WHERE TIMESTAMP >= DATEADD(day, -1, CURRENT_TIMESTAMP())
  AND VALUE ILIKE '%<flowfile_uuid>%'
ORDER BY TIMESTAMP;
```

## Alert: source column type changes

When a source column's type changes, the reconcile steps fail on purpose (`Alter Column Type Strategy = Fail`). The flow logs `SCHEMA_RECONCILE_FAILED` (production) or `STAGE_SCHEMA_RECONCILE_FAILED` (stage), and that table stops refreshing. Production keeps its last good load until someone fixes it.

**Fix:**
1. Drop the production and stage tables for that view.
2. The next run recreates both with the new types.
3. Re-apply any grants, policies or tags on production.

This alert, run in the account that hosts the Openflow deployment, emails when that happens:

```sql
CREATE OR REPLACE ALERT <db>.<schema>.OPENFLOW_SCHEMA_RECONCILE_FAILED
  WAREHOUSE = <warehouse>
  SCHEDULE = 'USING CRON 0 * * * * UTC'
  IF (EXISTS (
    SELECT 1
    FROM <event_table>
    WHERE TIMESTAMP >  SNOWFLAKE.ALERT.LAST_SUCCESSFUL_SCHEDULED_TIME()
      AND TIMESTAMP <= SNOWFLAKE.ALERT.SCHEDULED_TIME()
      AND VALUE::STRING ILIKE '%LOAD_FAILED%'
      AND VALUE::STRING ILIKE '%SCHEMA_RECONCILE_FAILED%'
  ))
  THEN CALL SYSTEM$SEND_EMAIL(
    '<email_notification_integration>',
    '<you@company.com>',
    'Openflow: SQL Server view column type changed - table not refreshing',
    'A reconcile step failed with SCHEMA_RECONCILE_FAILED. Query the event table for LOAD_FAILED to see which table, then drop its production and stage tables so the next run recreates them.');

ALTER ALERT <db>.<schema>.OPENFLOW_SCHEMA_RECONCILE_FAILED RESUME;
```

To alert on every load failure instead, remove the `SCHEMA_RECONCILE_FAILED` line.

## Operational notes and known limits
- **Schedule daily and never overlap runs.** A second run would `DELETE` stage while the first is still streaming into it.
- **Log Table Load Failure must be running.** Otherwise failures sit in its queue.
- **Channels accumulate:** 4 per table per load. Check with `SHOW CHANNELS IN SCHEMA <db>.<schema>_STAGE`.
- **`chunk.rows` is used in two places**, chunking and the offset math. Change it only through the `chunk_rows` parameter, never by editing either processor.
- **Parameter substitution quirk:** `#{param}` isn't substituted inside EL string literals such as `${literal('#{x}')}`. Copy the parameter into an attribute first (see Set Table List).

## Alternative considered: COPY INTO
The planned fork, `mssql_full_load_ingestion_copy_into.json`, would:
1. upload Avro chunks to an internal stage;
2. run `BEGIN; DELETE FROM prod; COPY INTO prod ... MATCH_BY_COLUMN_NAME; COMMIT;`.

It needs no stage table and no channels. COPY's load history makes retries idempotent, and the transaction acts as the completion gate. Streaming is designed for continuous low-latency writes, while COPY is often the better fit for large daily full reloads.

## Processor reference (top to bottom)

1. **Trigger Ingestion** (GenerateFlowFile): Starts a run by creating one empty FlowFile on a schedule. Set it to CRON driven (daily) with Execution = Primary node, so only one run happens at a time.
2. **Set Table List** (UpdateAttribute): Copies the `included_table_names` parameter into a `table_list` attribute. This is needed because parameters aren't substituted inside Expression Language string literals.
3. **Build MSSQL Object List JSON** (ReplaceText): Converts the comma-separated table list into a JSON array such as `[{"fqn":"db.schema.view"}, ...]`. This gives the next step a structure it can split.
4. **Split MSSQL Object List** (SplitJson): Splits the JSON array into one FlowFile per table. From here until the query, every step runs exactly once per table.
5. **Extract Names** (EvaluateJsonPath): Reads the `fqn` value from each split FlowFile into the `source.fqn` attribute. Later steps parse this name.
6. **Derive Table Attributes** (UpdateAttribute): Parses the database, schema and view names out of `source.fqn` and builds uppercase Snowflake names (`dest.table`, `dest.schema`). It also sets `load.id`, which gives each load fresh streaming channels, and `chunk.rows`, the number of rows per chunk, from the `chunk_rows` parameter.
7. **Fetch Source Table Schema** (MultiDatabaseFetchSourceTableSchema): Reads the view's column definitions from SQL Server and outputs them as a JSON table schema. The Snowflake create and reconcile steps use this schema.
8. **Extract Column List** (EvaluateJsonPath): Saves the source column names into the `source.columns` attribute before the query replaces the FlowFile content. The final overwrite uses it to build an explicit column list.
9. **Create Snowflake Schema** (UpdateSnowflakeSchema): Creates the production schema (`#{snowflake_schema}`) if it doesn't exist. It does nothing if the schema is already there.
10. **Create Stage Schema** (UpdateSnowflakeSchema): Creates the stage schema (`#{snowflake_schema}_STAGE`) if it doesn't exist. Stage tables live here, with the same names as production.
11. **Add Load Timestamp Column** (UpdateRecord): Adds a `_LOADED_AT` column to the schema JSON. This lets the production table steps create the column, and stops reconcile from dropping it.
12. **Save Production Schema** (EvaluateJsonPath): Stores the production schema JSON (with `_LOADED_AT`) in the `prod.schema.json` attribute. The production DDL runs after the load, when the FlowFile content is no longer the schema.
13. **Remove Load Timestamp Column** (UpdateRecord): Removes `_LOADED_AT` from the schema JSON again. Stage tables then contain only the source columns.
14. **Create Stage Table** (UpdateSnowflakeTable): Creates the permanent stage table, with Time Travel retention 0, if it doesn't exist. The table is kept between runs so its streaming channels stay valid.
15. **Reconcile Stage Schema** (UpdateSnowflakeTable): Alters the stage table to match the source schema. Source column changes are picked up without dropping the table.
16. **Clear Stage Table** (PutSQL): Runs `DELETE FROM` on the stage table to empty it before the new load. It runs once per table, before chunking, so chunks never clear each other's rows.
17. **Query MSSQL Object** (ExecuteSQL): Runs `SELECT *` against the SQL Server view and splits the result into Avro chunks of `chunk.rows` rows. Each chunk is tagged with its position and the total chunk count, which the later steps use. The query times out after 60 minutes (`Max Wait Time`).
18. **Write to Snowflake Table** (PutSnowpipeStreaming): Streams each chunk into the stage table over 4 parallel channels, using exactly-once delivery. Each chunk always uses the same row offsets, so a retry skips rows Snowflake has already committed instead of duplicating them.
19. **Clear Chunk Content** (ReplaceText): Empties each chunk once its rows have been written. This keeps the merge step from copying the table's data again on disk.
20. **Route by Chunk Count** (RouteOnAttribute): Sends tables with more than one chunk to the completion gate. Single-chunk tables skip the gate and go straight to Restore Production Schema.
21. **Wait for All Chunks** (MergeContent, Defragment): Holds a table's chunks until every one of them has arrived, then releases a single FlowFile. If any chunk fails, the group never completes, and production keeps the previous load.
22. **Restore Production Schema** (ReplaceText): Puts the saved `prod.schema.json` back as FlowFile content. The production table steps that follow need the schema as content.
23. **Create Production Table** (UpdateSnowflakeTable): Creates the production table as **transient**, with 1-day Time Travel, if it doesn't exist. It runs after the load, so a brand-new table appears only once its data is ready to be written.
24. **Reconcile Production Schema** (UpdateSnowflakeTable): Alters production to match the source right before the overwrite, so schema changes and the matching data arrive seconds apart. Column type changes fail on purpose; production then keeps its old schema and data.
25. **Overwrite Production from Stage** (PutSQL): Runs `INSERT OVERWRITE` into production from stage with an explicit column list, setting `_LOADED_AT = SYSDATE()`. The swap is atomic, so readers see the previous data until it commits.
26. **Tag Failure: <step>** (UpdateAttribute, one for each step that can fail): Stamps `failure.step`, `failure.reason` and `failure.detail` on the failed FlowFile. This tells the logger which step failed and why, instead of only that something failed.
27. **Log Table Load Failure** (LogMessage): Writes one structured `LOAD_FAILED` ERROR line per failure, with the reason, step, table, load_id, flowfile_uuid and error text. That line reaches the deployment's event table, and the processor must be running, or failed FlowFiles queue up in front of it.
