# Oracle Full Load Ingestion - Snowpipe Streaming

Openflow (NiFi) flow: `oracle_full_load_ingestion_snowpipe_streaming.json`

Daily full load of Oracle **tables or views** into Snowflake. Every run replaces each production table with a fresh copy of its source object. Readers see the previous day's data until the new load commits atomically.

Forked from `mssql_full_load_ingestion_snowpipe_streaming.json`. The Snowpipe Streaming pipeline is identical; only the source connection and FQN format differ. See that file's design doc for the full rationale behind stage tables, INSERT OVERWRITE, chunking, exactly-once streaming, and the schema-save/restore pattern.

Every processor also has a `comments` field in the JSON explaining its role.

## Pipeline (per table)

```
Trigger Ingestion (daily)
 → Set Table List               #{included_table_names} → table_list attribute
 → Build Oracle Object List JSON  "a, b" → [{"fqn":"a"},{"fqn":"b"}]
 → Split Oracle Object List       one FlowFile per table
 → Extract Names                 source.fqn
 → Derive Table Attributes       source.*, dest.*, load.id, chunk.rows
 → Fetch Source Table Schema     JSON table schema from Oracle metadata
 → Extract Column List           source.columns (JSON array of names)
 → Create Snowflake Schema       #{snowflake_schema}
 → Create Stage Schema           #{snowflake_schema}_STAGE
 → Add Load Timestamp Column     schema JSON + _LOADED_AT
 → Save Production Schema        schema JSON → prod.schema.json attribute
 → Remove Load Timestamp Column  schema JSON back to source columns only
 → Create Stage Table            Permanent, retention 0, if not exists
 → Reconcile Stage Schema        ALTER to match source
 → Clear Stage Table             DELETE FROM stage          ← once per table
 → Query Oracle Object           SELECT *, chunked          ← fan-out: N chunks
 → Write to Snowflake Table      exactly-once Snowpipe Streaming into stage
 → Clear Chunk Content           empty the written chunk
 → Route by Chunk Count          N>1 → gate, N=1 → skip the gate
 → Wait for All Chunks           MergeContent Defragment    ← fan-in: 1 FlowFile
 → Restore Production Schema     prod.schema.json → FlowFile content
 → Create Production Table       Transient, 1-day Time Travel, if not exists
 → Reconcile Production Schema   ALTER to match source (+ _LOADED_AT)
 → Overwrite Production from Stage   INSERT OVERWRITE (explicit columns, _LOADED_AT = SYSDATE())  ← once per table
```

## Parameters

Parameter context: **Oracle Ingestion Parameters**.

| Parameter | Purpose |
|---|---|
| `included_table_names` | Comma-separated 3-part Oracle source names: `database.owner.table, ...` |
| `oracle_database_name` | Oracle source database/PDB/CDB or logical database name. Must match the first segment of every table-list entry and the database used by the JDBC connection. |
| `snowflake_database` | Target database |
| `snowflake_schema` | Target schema. Either a fixed name, or `${dest.schema}` to use the Oracle owner as the schema name (resolved per FlowFile at runtime) |
| `snowflake_warehouse`, `snowflake_role` | Runtime warehouse and role |
| `oracle_connection_url` | Oracle JDBC URL, e.g. `jdbc:oracle:thin:@//host:1521/service_name` |
| `oracle_user` | Oracle username |
| `oracle_password` | Oracle password |
| `oracle_jdbc_driver` | ojdbc11.jar asset reference |
| `chunk_rows` | Rows per chunk, default `500000`. Size it by bytes: aim for roughly 50–500 MB per chunk (rows × average row width). |

Stage tables go in `#{snowflake_schema}_STAGE` and use the same table names as production.

## Oracle vs. SQL Server differences

### FQN format: 3-part source identifier
The flow uses the logical source name expected by the multi-database schema processor: `database.owner.table`. The first segment identifies the Oracle PDB/CDB or logical database associated with the JDBC connection; the second is the Oracle owner/schema; the third is the table or view name.

- `included_table_names` entries must be `DATABASE_NAME.OWNER.TABLE_NAME`
- `oracle_database_name` must match the first segment of every entry and the source database used by the connection
- `Derive Table Attributes` extracts field 1 as `source.database.name`, field 2 as the owner (`source.schema.name`, maps to `dest.schema`), and field 3 as the table name (`source.table.name`, maps to `dest.table`)
- `source.view` intentionally remains `OWNER.TABLE` because the Oracle query uses the owner and table, not the three-part logical source identifier

### `Fetch Source Table Schema`: Database Name
`MultiDatabaseFetchSourceTableSchema` requires a non-empty `Database Name`. The flow supplies `#{oracle_database_name}` through the per-table `source.database.name` attribute. Set this parameter to the PDB/CDB or logical database name used by the Oracle connection; do not use the Snowflake destination database.

### JDBC driver
The Oracle JDBC driver is **not** bundled with NiFi/Openflow. Download `ojdbc11.jar` (requires a free Oracle account) from:

```
https://www.oracle.com/database/technologies/appdev/jdbc-downloads.html
```

Upload it as an asset in the Openflow UI and set `oracle_jdbc_driver` to reference it.

### Connection URL formats

| Scenario | URL format |
|---|---|
| Service name (recommended) | `jdbc:oracle:thin:@//host:1521/service_name` |
| SID (legacy) | `jdbc:oracle:thin:@host:1521:SID` |
| TNS alias | `jdbc:oracle:thin:@(DESCRIPTION=...)` |
| Wallet / mTLS | `jdbc:oracle:thin:@tcps://host:2484/service_name` |

### Column type caveats
Oracle `LONG`, `LONG RAW`, and `XMLTYPE` columns cannot be read with a plain `SELECT *` by some JDBC drivers or require special handling. If a table contains these types, use the **Table Column Filter** service to exclude them, or pre-process them in a wrapper view.

`NUMBER` columns with no precision/scale (unbounded `NUMBER`) don't report a precision to the JDBC driver, so `Query Oracle Object` falls back to `Default Decimal Precision = 38` and `Default Decimal Scale = 10`. Values with more than 10 decimal places are rounded. If that matters, declare explicit precision in the source or expose a casted view. Verify the resulting Snowflake column types against a table with plain `NUMBER` columns before relying on this.

The Oracle JDBC pool also has `Validation Query = SELECT 1 FROM DUAL`, so stale connections are detected before a long query starts.

## Required Snowflake privileges

The runtime role needs:
- `CREATE SCHEMA` on the database
- `CREATE TABLE` in both schemas
- `INSERT`, `SELECT` and `DELETE` on both schemas' tables
- Ownership or `ALTER` on the tables, for schema reconcile

## Failure behavior

| Failure | Result |
|---|---|
| Any DDL, clear or query step fails | Retried 3× (`failure`, and PutSQL `retry` for transient errors), then Log. Production is untouched. |
| Production create or reconcile fails (after the load) | Retried 3×, then Log. Production keeps its old schema and old data; stage holds the new load. |
| A chunk's write fails after retries | That chunk goes to Log. Its siblings never complete the gate, and after `Max Bin Age` (24h) they go to Log too. Production keeps the previous load. |
| Overwrite fails | Retried 3× (`failure` and `retry`), then Log. Production keeps the previous load. The stage table holds the new data until the next run clears it. |

The next daily run reloads the table from scratch, so there's no manual clean-up.

## Failure logging

Each Tag Failure step stamps three attributes:
- `failure.step`: the name of the step that failed
- `failure.reason`: an error code (e.g. `SOURCE_QUERY_FAILED`, `SNOWPIPE_UPLOAD_FAILED`, `SCHEMA_RECONCILE_FAILED`)
- `failure.detail`: likely causes and what to check

Log message format:
```
LOAD_FAILED reason=<code> step="<step>" source=<database.owner.table> target=<TABLE> load_id=<id> flowfile_uuid=<uuid> detail="<...>" error="<...>"
```

Query the deployment's event table (see `SHOW OPENFLOW DATA PLANE INTEGRATIONS`) for `VALUE ILIKE '%LOAD_FAILED%'`.

## Alert: source column type changes

When a source column's type changes, the reconcile steps fail on purpose. Fix:
1. Drop the production and stage tables for that object.
2. The next run recreates both with the new types.
3. Re-apply any grants, policies or tags on production.

## Operational notes
- **Schedule daily and never overlap runs.** A second run would `DELETE` stage while the first is still streaming into it.
- **`chunk.rows` is used in two places** (chunking and the offset math). Change it only through the `chunk_rows` parameter.
- **Oracle synonyms:** public/private synonyms are transparent to JDBC; use the underlying `OWNER.TABLE` name as the second and third segments of `included_table_names`, prefixed with the connected source database name.
- **Case sensitivity:** Oracle identifiers are uppercase by default. The flow uppercases all names (`toUpper()`) before using them as Snowflake identifiers, so `hr.employees` and `HR.EMPLOYEES` both produce a Snowflake table named `EMPLOYEES`.
