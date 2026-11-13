# Oracle to Snowflake Openflow: Setup Guide

Covers both Oracle flows:

| | Full load | Incremental (watermark) |
|---|---|---|
| Flow file | `Oracle_Full_Load/oracle_full_load_ingestion_snowpipe_streaming.json` | `Oracle_Batch_Watermark/Oracle_Batch_Watermark_Original.json` |
| Pattern | Replace each production table daily (stage, then `INSERT OVERWRITE`) | Pull rows changed since the last run, merge by primary key |
| Table list format | `DATABASE_NAME.OWNER.TABLE, DATABASE_NAME.OWNER.TABLE` | `TABLE:LAST_UPDATED_COLUMN, ...` (single owner) |
| Snowflake setup scripts | None. The flow creates its own schemas and tables | `sql/010_destination.sql` and `sql/040_merge.sql` (run first) |
| Default schedule | Daily at midnight (cron, primary node) | Every 60 seconds (timer, all nodes) |
| Status | Forked from the SQL Server flow you tested. **Not yet tested against Oracle** | Received from the flow author. Not tested here |

Do the **Common prerequisites** first, then follow the section for the flow you are deploying.

---

## 1. Common prerequisites

Work through these once, whichever flow you deploy.

### 1.1 Information to collect

- [ ] Oracle host, port (usually `1521`) and **service name**
- [ ] Oracle username and password for a **read-only** user
- [ ] Owner (schema) names and table names to ingest, in **uppercase**
- [ ] Snowflake database, warehouse and the runtime's execute-as role
- [ ] Whether the Openflow deployment is a **Snowflake deployment** or **BYOC**

### 1.2 Oracle user

The Oracle user needs:

- `CREATE SESSION`
- `SELECT` on every table or view you plan to ingest

Example (adjust names; run as a DBA):

```sql
CREATE USER openflow_reader IDENTIFIED BY "<password>";
GRANT CREATE SESSION TO openflow_reader;
GRANT SELECT ON HR.EMPLOYEES TO openflow_reader;
```

The incremental flow also reads primary-key metadata from `ALL_CONSTRAINTS` and `ALL_CONS_COLUMNS`. Those views only show objects the user can access, so the `SELECT` grants above are what make the keys visible. If the PK lookup comes back empty for a table, the table is rejected (see section 3.8).

To list objects and owners:

```sql
SELECT OWNER, OBJECT_NAME, OBJECT_TYPE
FROM ALL_OBJECTS
WHERE OBJECT_NAME = 'EMPLOYEES';
```

### 1.3 Network access from Openflow to Oracle

| Deployment type | What to do |
|---|---|
| **BYOC** | Direct network access. No EAI needed. Make sure the Oracle host and port are reachable from the runtime's network |
| **Snowflake deployment** | Create a network rule and an External Access Integration (EAI), grant it to the runtime's execute-as role, and attach it to the runtime |

Check the deployment type:

```sql
SHOW OPENFLOW DEPLOYMENTS;   -- type column: SNOWFLAKE or BYOC
```

For a Snowflake deployment (run as a role with `CREATE INTEGRATION`, for example `SECURITYADMIN`):

```sql
CREATE NETWORK RULE <db>.<schema>.oracle_openflow_network_rule
  TYPE = HOST_PORT
  MODE = EGRESS
  VALUE_LIST = ('<oracle-host>:1521')
  COMMENT = 'Oracle egress for Openflow. [openflow]';

CREATE EXTERNAL ACCESS INTEGRATION oracle_openflow_eai
  ALLOWED_NETWORK_RULES = (<db>.<schema>.oracle_openflow_network_rule)
  ENABLED = TRUE
  COMMENT = 'Oracle access for Openflow. [openflow]';

GRANT USAGE ON INTEGRATION oracle_openflow_eai TO ROLE <execute_as_role>;

ALTER OPENFLOW RUNTIME <db>.<schema>.<runtime_name>
  SET EXTERNAL_ACCESS_INTEGRATIONS = (oracle_openflow_eai);
```

Notes:

- Always include the port in `VALUE_LIST`.
- The host must **resolve in DNS when the rule is created**, or the statement fails. Use the real hostname, not a placeholder.
- `ALTER OPENFLOW RUNTIME ... SET EXTERNAL_ACCESS_INTEGRATIONS` **replaces** the whole list. Include any EAIs already attached to the runtime.
- On accounts without the gen 2 SQL grammar, attach the EAI in the Openflow Control Plane UI instead (runtime "..." menu, then External access integrations).
- If the Oracle database is only reachable from a private network, a plain network rule will not be enough. The Data Connectivity Proxy (DCP) or BYOC is needed.

Verify the integration allows the endpoint:

```sql
SELECT SYSTEM$VERIFY_EAI_NETWORK_ACCESS('oracle_openflow_eai', '<oracle-host>', 1521);
```

Check for an `error` field first, then for `allowed`. This checks rule configuration only; it does not prove the host is reachable.

### 1.4 Oracle JDBC driver

The driver is **not bundled** with Openflow.

1. Download `ojdbc11.jar` from <https://www.oracle.com/database/technologies/appdev/jdbc-downloads.html> (an Oracle account may be required).
2. After importing the flow (section 2.1), open its parameter context.
3. On the driver parameter, choose **Reference asset** and upload the jar.
   - Full load parameter: `oracle_jdbc_driver`
   - Incremental parameter: `Oracle JDBC Driver`
4. A parameter that references an asset keeps a `null` value. That is expected.

### 1.5 Snowflake role

Use the runtime's execute-as role, found with:

```sql
SHOW OPENFLOW RUNTIMES IN ACCOUNT;
DESCRIBE OPENFLOW RUNTIME <db>.<schema>.<runtime_name>;   -- execute_as_role
```

Its privileges differ per flow. See sections 3.2 and 4.1.

### 1.6 Keep the two flows apart

If you run both flows, point them at **different Snowflake databases**. They create overlapping kinds of objects (stage and target tables) and are not designed to share a destination. Never run two copies of the same flow against one destination database.

---

## 2. Importing a flow (both flows)

### 2.1 Import

1. Open the runtime canvas in Openflow.
2. Upload or import the flow JSON as a process group.
3. A parameter context is created or linked:
   - Full load: **Oracle Ingestion Parameters**
   - Incremental: **Oracle Batch Watermark Parameters**
4. Imported controller services arrive **disabled**. Enable them only after the parameters are set (step 2.3).

### 2.2 Set the parameters

See section 3.3 (full load) or 4.3 (incremental). Enter every password as a **sensitive** parameter.

### 2.3 Enable controller services

Enable them in the process group's controller services list. Check that none shows as invalid.

| Full load | Incremental |
|---|---|
| Snowflake Connection Service | Snowflake Connection |
| Oracle JDBC Connection Pool | Oracle Source Pool |
| Avro Reader | Web Client |
| Table Column Filter | JSON Writer, JSON Reader, Schema Reader, NDJSON Writer |
| JSON Schema Reader, JSON Schema Writer | |

If the Oracle pool will not enable, the usual causes are the jar not uploaded or referenced, a wrong URL, or the EAI not attached.

### 2.4 Start order

1. Enable controller services.
2. Start the failure logger first (full load: `Log Table Load Failure`).
3. Start the rest of the flow, or use "start" on the whole process group.
4. Watch bulletins during the first run.

---

## 3. Full load flow

`Oracle_Full_Load/oracle_full_load_ingestion_snowpipe_streaming.json`

### 3.1 What it does

Once a day, for each table in the list: reads the Oracle schema, creates or reconciles a permanent stage table, clears it, streams the table in chunks with exactly-once delivery, waits for all chunks, creates or reconciles a transient production table, then runs `INSERT OVERWRITE` from stage into production. Readers see the previous day's data until the new load commits. Each production table gets a `_LOADED_AT` column.

### 3.2 Snowflake privileges (the flow creates everything)

Nothing needs to be pre-created. The execute-as role needs:

- `CREATE SCHEMA` on the database
- `CREATE TABLE` in both the production and `_STAGE` schemas
- `INSERT`, `SELECT` and `DELETE` on tables in both schemas
- Ownership of, or `ALTER` on, the tables (for schema reconcile)
- `USAGE` on the database and the warehouse

Example, with the database and role names replaced:

```sql
GRANT USAGE ON DATABASE <db> TO ROLE <execute_as_role>;
GRANT CREATE SCHEMA ON DATABASE <db> TO ROLE <execute_as_role>;
GRANT USAGE ON WAREHOUSE <wh> TO ROLE <execute_as_role>;
```

Objects created, per source table `DATABASE_NAME.OWNER.TABLE`:

| Object | Type |
|---|---|
| `<db>.<schema>_STAGE.<TABLE>` | Permanent, Time Travel 0 |
| `<db>.<schema>.<TABLE>` | Transient, Time Travel 1 day |

### 3.3 Parameters (Oracle Ingestion Parameters)

| Parameter | Value |
|---|---|
| `included_table_names` | `DATABASE_NAME.OWNER.TABLE, DATABASE_NAME.OWNER.TABLE`. **Uppercase**, 3-part, comma-separated. The first segment must match `oracle_database_name`. Empty by default, so the flow does nothing until set |
| `oracle_database_name` | Oracle source database/PDB/CDB or logical database name used by the JDBC connection. It must match the first segment of every `included_table_names` entry |
| `snowflake_schema` | Fixed schema name, or `${dest.schema}` (default) to use each table's Oracle owner as the Snowflake schema |
| `snowflake_warehouse` | Warehouse for DDL and the overwrite |
| `snowflake_role` | The execute-as role |
| `oracle_connection_url` | `jdbc:oracle:thin:@//<host>:1521/<service_name>` |
| `oracle_user` / `oracle_password` | Oracle credentials (password sensitive) |
| `oracle_jdbc_driver` | Reference asset: `ojdbc11.jar` |
| `chunk_rows` | Rows per chunk. Default `500000`. Size by bytes: aim for roughly 50 to 500 MB per chunk |

**Table name rules**

- `DATABASE_NAME` is the Oracle PDB/CDB or logical database name associated with the JDBC connection.
- `OWNER` is the Oracle schema that owns the table, not necessarily the login user.
- Enter names uppercase (`MYPDB.HR.EMPLOYEES`). The Snowflake side uppercases names, and the Oracle metadata lookup uses the source database, owner, and table segments.
- No quotes, no semicolons, no `TABLE:COLUMN` syntax.

Other URL forms: SID `jdbc:oracle:thin:@host:1521:SID`; TLS `jdbc:oracle:thin:@tcps://host:2484/service_name`.

### 3.4 Changes already made to this fork

Compared with the SQL Server flow you tested, the Snowflake-side processors are unchanged. The Oracle-side changes are:

- Oracle JDBC pool with validation query `SELECT 1 FROM DUAL`
- 3-part source FQN parsing in `Derive Table Attributes`: `DATABASE_NAME.OWNER.TABLE`
- `oracle_database_name` parameter supplies the non-empty source database to `Fetch Source Table Schema`
- Oracle SQL query remains `OWNER.TABLE` after the source database is parsed
- `Query Oracle Object` decimal defaults set to precision `38`, scale `10`

### 3.5 Schedule

`Trigger Ingestion` is cron-driven, `0 0 0 * * ?` (daily at midnight), execution node **Primary**. Change the cron to suit. Never let runs overlap: a second run would `DELETE` the stage table while the first is streaming into it.

### 3.6 First run: test with one table

Do **not** start with the full list.

1. Set `oracle_database_name` to the Oracle PDB/CDB or logical database name used by the connection.
2. Set `included_table_names` to one small table using the three-part format, for example `MYPDB.HR.EMPLOYEES`. Pick one with a mix of `VARCHAR2`, `NUMBER(p,s)`, plain `NUMBER` (no precision), `DATE`, `TIMESTAMP` and nullable columns.
3. Start the flow. To avoid waiting for midnight, run `Trigger Ingestion` once (right-click, Run once) or temporarily set a near-term cron.
4. Watch bulletins and the `Log Table Load Failure` output.

**Things to confirm on the first run**

| Check | Why |
|---|---|
| `Fetch Source Table Schema` succeeds | The non-empty `oracle_database_name` matches the first table-list segment and the connected Oracle database |
| Plain `NUMBER` columns keep their values | Unbounded `NUMBER` has no declared precision, so the 38/10 defaults apply. More than 10 decimal places are rounded |
| `DATE` columns | Oracle `DATE` carries a time part. Check one row |
| Column types in Snowflake | Compare against Oracle's data types |

### 3.7 Verify

```sql
-- Row counts
SELECT COUNT(*) FROM <db>.<schema>.<TABLE>;
SELECT COUNT(*) FROM <db>.<schema>_STAGE.<TABLE>;

-- Load timestamp (same value for every row in one load)
SELECT MIN(_LOADED_AT), MAX(_LOADED_AT) FROM <db>.<schema>.<TABLE>;

-- Column types
DESCRIBE TABLE <db>.<schema>.<TABLE>;

-- Streaming channels (4 per table per load)
SHOW CHANNELS IN SCHEMA <db>.<schema>_STAGE;
```

Compare the Snowflake count with `SELECT COUNT(*) FROM OWNER.TABLE` in Oracle, and spot-check some values. The `DATABASE_NAME` segment is the logical source identifier used for metadata lookup, not part of the Oracle SQL object reference.

Failures are logged as `LOAD_FAILED reason=... step=... source=... target=...`. Find the deployment's event table with:

```sql
SHOW OPENFLOW DATA PLANE INTEGRATIONS;
DESCRIBE OPENFLOW DATA PLANE INTEGRATION <name>;   -- EVENT_TABLE
```

```sql
SELECT TIMESTAMP, VALUE FROM <event_table>
WHERE TIMESTAMP >= DATEADD(day, -1, CURRENT_TIMESTAMP())
  AND VALUE ILIKE '%LOAD_FAILED%'
ORDER BY TIMESTAMP DESC;
```

### 3.8 Rollout

Once one table is clean, add the rest of the list. Large tables are held in the runtime's content repository until the query finishes, so size the runtime for the biggest table.

### 3.9 Troubleshooting (full load)

| Symptom | Likely cause |
|---|---|
| `SOURCE_SCHEMA_FETCH_FAILED` | Table not found (check uppercase and `DATABASE_NAME.OWNER.TABLE`), missing `SELECT` grant, mismatched `oracle_database_name`, or Oracle unsupported by the schema-fetch processor |
| `SOURCE_QUERY_FAILED` | Query error or the 60-minute timeout |
| `SNOWPIPE_UPLOAD_FAILED` | Streaming write failed. The other chunks later expire as `CHUNK_GATE_FAILED` (24 hours) |
| `SCHEMA_RECONCILE_FAILED` / `STAGE_SCHEMA_RECONCILE_FAILED` | A source column type changed. Fix: drop the production and stage tables for that object, let the next run recreate them, then re-apply grants and tags |
| `UnknownHostException` / `SocketTimeoutException` | Network rule or EAI missing the host or port |
| `Database ... does not exist or not authorized` | Role missing privileges on the database |
| Nothing happens | `included_table_names` is empty, a controller service is disabled, or the trigger has not fired |

---

## 4. Incremental (watermark) flow

`Oracle_Batch_Watermark/Oracle_Batch_Watermark_Original.json`, with scripts in `Oracle_Batch_Watermark/cencal-oracle-batch-procedures/sql/`.

See also `Oracle_Batch_Watermark/Oracle_Batch_Watermark_Review.md` for the design review and open questions.

### 4.1 Snowflake setup (do this before the flow runs)

The flow does **not** create the database, the schemas or the merge procedure. Run both scripts once per destination database, **in order**.

| File | Creates |
|---|---|
| `sql/010_destination.sql` | Destination database, `STAGE` and `TARGET` schemas, grants to the runtime role |
| `sql/040_merge.sql` | `TARGET.MERGE_STAGE(...)` (required) and `TARGET.FRESHNESS(...)` (optional monitoring helper) |

No tables are created by the scripts. The flow creates `STAGE.<TABLE>`, and `MERGE_STAGE` creates `TARGET.<TABLE>` on its first merge.

```bash
snow sql -c <connection> -f sql/010_destination.sql \
  -D "dest_db=<DEST_DB>" -D "runtime_role=<RUNTIME_ROLE>"

snow sql -c <connection> -f sql/040_merge.sql \
  -D "dest_db=<DEST_DB>" -D "runtime_role=<RUNTIME_ROLE>"
```

- `dest_db` must match the flow's **Destination Database** parameter.
- `runtime_role` must match the flow's **Snowflake Role** parameter.
- Both variables have no defaults, so a missing `-D` fails on the first statement.
- Both scripts start with `USE ROLE ACCOUNTADMIN`. Change that line if CenCal wants a less-privileged owner that can create the database and grant on it.
- The `&{ var }` substitution is Snowflake CLI syntax. In a Snowsight worksheet, replace the variables by hand.
- `040_merge.sql` uses `CREATE OR REPLACE PROCEDURE`, so re-running it replaces both procedures.

**Do not skip the grants.** The flow runs as the runtime role, not the role that created the objects. Without the grants, the first cycle fails with `Database '<db>' does not exist or not authorized`, which looks like a typo but is a privilege problem.

Verify:

```sql
SHOW SCHEMAS IN DATABASE <DEST_DB>;                     -- STAGE and TARGET
SHOW PROCEDURES IN SCHEMA <DEST_DB>.TARGET;             -- MERGE_STAGE, FRESHNESS
SHOW GRANTS ON DATABASE <DEST_DB>;
```

### 4.2 How the objects relate

| Object | Created by |
|---|---|
| Destination database, `STAGE` and `TARGET` schemas | `010_destination.sql` |
| `MERGE_STAGE`, `FRESHNESS` | `040_merge.sql` |
| `STAGE.<TABLE>` | The flow (`Ensure Stage Table`), on the first run that returns rows |
| `TARGET.<TABLE>` | `MERGE_STAGE`, on its first merge (`CREATE TABLE IF NOT EXISTS ... LIKE` the stage table) |

There is no control table. **`TARGET` is the watermark**: each cycle reads `MAX(<last-updated column>)` from `TARGET.<table>`. Do not manually delete or truncate `TARGET` rows unless you intend to re-pull that range.

### 4.3 Parameters (Oracle Batch Watermark Parameters)

| Parameter | Value |
|---|---|
| `Destination Database` | Same as `dest_db` |
| `Snowflake Role` | Same as `runtime_role` |
| `Snowflake Warehouse` | Any warehouse the role can use |
| `Snowflake Authentication Strategy` | `SNOWFLAKE_MANAGED` (default) |
| `Snowflake Connection Strategy` | `STANDARD` (default) |
| `Oracle Connection URL` | `jdbc:oracle:thin:@//<host>:1521/<service_name>` |
| `Oracle Username` / `Oracle Password` | Read-only user (password sensitive) |
| `Oracle JDBC Driver` | Reference asset: `ojdbc11.jar` |
| `Oracle Source Schema` | Owner of the source tables, **uppercase**. One owner for all tables |
| `Source Tables` | `TABLE:LAST_UPDATED_COLUMN,...`, for example `PROVIDER:UPDATED_AT,PROV_ADDRESS:LAST_MOD_DT` |
| `Safety Lag Seconds` | Default `10`. Set it to the longest write transaction at the source |

Rules for `Source Tables`:

- Each entry is `TABLE:COLUMN`, letters, digits and underscores only.
- Names are uppercased by the flow.
- Each table needs a **single-column primary key**. Tables without one, or with a composite key, are routed to `Log Rejects` and not loaded.
- At CenCal, **PROV_ASSOCIATE** and **PROV_LANGUAGE** fall in that group. They need the separate full-snapshot flow agreed on 10-19, and `MERGE_STAGE` is not used for them.

### 4.4 Time zone: normalize the watermark column to UTC

The flow computes its upper bound from Oracle's **UTC** clock (`SYS_EXTRACT_UTC(SYSTIMESTAMP)` minus the safety lag). The watermark column must therefore be UTC. If `LAST_MODIFIED` holds Pacific wall-clock time, the window is off by 7 or 8 hours.

Fix it in the source with a view that exposes a UTC column, and put that column in `Source Tables`:

```sql
CAST(
  FROM_TZ(last_modified, 'America/Los_Angeles')
    AT TIME ZONE 'UTC'
  AS TIMESTAMP
) AS LAST_MODIFIED_UTC
```

- The region name makes Oracle apply PST or PDT correctly. Do not hard-code `-07:00` or `-08:00`.
- This is only correct if the column really holds Pacific local time. Applying it to a value that is already UTC shifts it.
- The fall-back hour in November is ambiguous for a timezone-less `TIMESTAMP`.
- The `TARGET` table must hold the same UTC column, because `since` is read from it.
- The flow formats timestamps at millisecond precision (`FF3`).

### 4.5 Schedule: change to daily

As shipped, `Trigger Pull` runs every 60 seconds on **all** nodes. To run once a day:

1. Open `Trigger Pull` (GenerateFlowFile).
2. Scheduling Strategy: **CRON driven**.
3. Schedule, for example `0 0 2 * * ?` (daily at 02:00).
4. Execution: **Primary node**.

Pick a time **after** the nightly COSE Dev restore has finished. Confirm which time zone NiFi evaluates the cron in for your runtime.

A daily run reads a full day of changes in one pass. `Fetch Delta` is not chunked and has a 30-second `Max Wait Time`, so test the first daily delta for size and duration.

### 4.6 First run: test with one table

1. Run the two SQL scripts (section 4.1).
2. Set parameters, enable controller services (section 2.3).
3. Set `Source Tables` to one table, for example `PROVIDER:UPDATED_AT`.
4. Start the flow. Run `Trigger Pull` once if you changed it to a cron.
5. Watch bulletins.

**Expected behavior**

- A `-20102` ("staged rows not yet visible, retry") in bulletins is **normal**. It happens when Snowpipe Streaming reports success before the rows are queryable. In the author's testing it happened on 7 of 52 calls in an hour, and every one succeeded on retry. A run of them that never clears is not normal.
- The first run has no `TARGET` table, so `since` defaults to `1900-01-01` and the whole table is pulled. Choose a small table.

### 4.7 Verify

```sql
CALL <DEST_DB>.TARGET.FRESHNESS('<LAST_UPDATED_COLUMN>');
```

It returns, per `TARGET` table, the row count, the max watermark and the number of unmerged staged rows. It takes one column name, so it suits tables that share the same last-updated column name.

```sql
SELECT COUNT(*) FROM <DEST_DB>.TARGET.<TABLE>;
SELECT COUNT(*) FROM <DEST_DB>.STAGE.<TABLE>;     -- should be near 0 after a merge
SELECT MAX(<LAST_UPDATED_COLUMN>) FROM <DEST_DB>.TARGET.<TABLE>;
```

Compare the target count with the Oracle table's count.

### 4.8 Troubleshooting (incremental)

| Symptom | Likely cause |
|---|---|
| `Database '<db>' does not exist or not authorized` | `010_destination.sql` grants not applied, or the `Snowflake Role` parameter differs from `runtime_role` |
| `MERGE_STAGE` does not exist | `040_merge.sql` not run, or run against a different database |
| `-20101` identifier failed validation | A table, PK or column name contains something other than `A-Z`, `0-9`, `_` |
| `-20102` that never clears | Rows never became visible, or the batch is missing from STAGE. Check the stage table and the `Land Rows` processor |
| Table appears in `Log Rejects` | No single-column primary key, malformed `Source Tables` entry, or a PK that cannot be read |
| Every run reloads everything | `Read Target Max` failed. That failure path falls through to the 1900 default, so a read error looks like a first load. Check Snowflake grants on `TARGET` |
| Rows missing | Watermark column not UTC, rows with equal timestamps at the boundary, or `Safety Lag Seconds` shorter than the longest source transaction |
| Deleted Oracle rows still in Snowflake | Expected. Watermark loads do not capture deletes |
| Merge fails repeatedly | The `Merge` failure path loops back to `Merge`. Check bulletins and `STAGE` for the cause rather than waiting |

Also check the current-database dependency: `MERGE_STAGE` builds its names from `CURRENT_DATABASE()`. The flow's Snowflake connection sets the database to **Destination Database**, so it should line up, but confirm it on the first run.

### 4.9 Known limits

- Single-column primary key required.
- Deletes are not captured.
- Schema changes are not handled: a column added in Oracle does not appear in an existing `STAGE` or `TARGET` table.
- Do not run two copies of the flow against one destination database.
- COSE Dev is restored every night. If the restore resets last-updated values to earlier times, rows changed before the restore are not re-pulled, because the watermark comes from `TARGET`. If it rewrites them to the restore time, every row is pulled again. Neither case has been tested. Schedule the flow after the restore and check the first post-restore run.

---

## 5. Pre-go-live checklist

**Both flows**

- [ ] Oracle host reachable from the runtime (EAI attached, or BYOC network open)
- [ ] `SYSTEM$VERIFY_EAI_NETWORK_ACCESS` returns `allowed` (Snowflake deployment)
- [ ] `ojdbc11.jar` uploaded and the Oracle pool enables
- [ ] All controller services enabled, none invalid
- [ ] Passwords entered as sensitive parameters
- [ ] One-table test passed, row counts and values compared
- [ ] Trigger schedule and execution node set deliberately
- [ ] Failure logging confirmed (event table query, or bulletins)

**Full load**

- [ ] `oracle_database_name` matches the Oracle PDB/CDB or logical database used by the connection
- [ ] `included_table_names` uses uppercase `DATABASE_NAME.OWNER.TABLE` entries
- [ ] `Fetch Source Table Schema` worked against Oracle
- [ ] Plain `NUMBER`, `DATE` and `TIMESTAMP` columns checked
- [ ] `Log Table Load Failure` running

**Incremental**

- [ ] `010_destination.sql` then `040_merge.sql` run, grants verified
- [ ] Watermark columns confirmed UTC (or normalized through a view)
- [ ] Schedule changed to daily and set to Primary node, if wanted
- [ ] Schedule runs after the COSE Dev restore
- [ ] Tables without a single-column PK identified and routed to the full-load flow
- [ ] Open questions from `Oracle_Batch_Watermark_Review.md` answered by the flow author
