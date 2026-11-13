# Oracle batch-watermark flow: Snowflake-side objects

The custom Openflow flow (`Oracle_Batch_Watermark.json`, the same file sent to
Kirk on 2026-10-20) depends on Snowflake objects that the flow does **not**
create. Run these two scripts once per destination database, before the first
time the flow runs.

| File | Creates | Required? |
|---|---|---|
| `sql/010_destination.sql` | Destination database, `STAGE` and `TARGET` schemas, grants to the runtime role | Yes |
| `sql/040_merge.sql` | `TARGET.MERGE_STAGE(...)`, which the flow calls once per table per cycle, and `TARGET.FRESHNESS(...)`, a monitoring helper | `MERGE_STAGE` yes; `FRESHNESS` optional |

No tables are created here. The flow creates `STAGE.<TABLE>` from the fetched
rows, and `MERGE_STAGE` creates `TARGET.<TABLE>` the first time it merges.

## 1. Run the scripts

Both scripts take two variables and have no defaults, so a missing `-D` fails
on the first statement instead of creating a wrongly named object.

- `dest_db`: the destination database. Must match the flow's `Destination Database` parameter.
- `runtime_role`: the role the Openflow runtime executes as. Must match the flow's `Snowflake Role` parameter. This is the role that gets the grants.

```bash
snow sql -c <conn> -f sql/010_destination.sql -D "dest_db=<DEST_DB>" -D "runtime_role=<RUNTIME_ROLE>"
snow sql -c <conn> -f sql/040_merge.sql       -D "dest_db=<DEST_DB>" -D "runtime_role=<RUNTIME_ROLE>"
```

Run them in order: `040` creates its procedures inside the schema `010`
creates. Both scripts start with `USE ROLE ACCOUNTADMIN`. If CenCal wants a
less-privileged owner, change that line to a role that can create the database
and grant on it.

The `&{ var }` substitution is Snowflake CLI (`snow sql`) syntax. If you run
the scripts from a Snowsight worksheet instead, replace the variables by hand.

**Do not skip the grants.** The flow runs as the runtime role, not as the role
that created the objects. Without the grants the first cycle fails with
`Database '<db>' does not exist or not authorized`, which looks like a typo but
is a privilege problem. The runtime role needs `CREATE TABLE` on **both**
schemas because the flow creates every table.

## 2. Configure the flow

Set these parameters in the flow's parameter context:

| Parameter | Value |
|---|---|
| `Destination Database` | same as `dest_db` above |
| `Snowflake Role` | same as `runtime_role` above |
| `Snowflake Warehouse` | any warehouse the runtime role can use |
| `Oracle Connection URL` | `jdbc:oracle:thin:@//<host>:1521/<service_name>` |
| `Oracle Username` / `Oracle Password` | the read-only Oracle user. Enter the password as a **sensitive** parameter |
| `Oracle Source Schema` | owner of the source tables, UPPER case |
| `Oracle JDBC Driver` | the uploaded `ojdbc11` jar (the upload steps Kirk already has) |
| `Source Tables` | `TABLE:LAST_UPDATED_COLUMN,...`, e.g. `PROVIDER:UPDATED_AT,PROV_ADDRESS:LAST_MOD_DT` |
| `Safety Lag Seconds` | default `10`. Set it to the longest write transaction at the source |

Imported controller services arrive **disabled**. Enable them after the
parameters are set. Do not run two copies of the flow against one destination
database.

## How MERGE_STAGE works

The flow calls this once per table per cycle, after rows have landed in
`STAGE`:

```
CALL <DEST_DB>.TARGET.MERGE_STAGE('<table>', '<pk>', '<wm_col>', <rows_landed>, '<batch_bound>')
```

1. **Visibility guard.** Each row a cycle fetches carries `INGESTED_AT` set to
   that cycle's upper bound. If the procedure sees fewer rows for this batch
   than the flow landed, Snowpipe Streaming has not made them queryable yet, so
   it raises `-20102` and the flow retries. In testing this happened on 7 of 52
   calls in an hour, and every one succeeded on retry. A `-20102` in the
   bulletins is normal; a run of them that never clears is not.
2. Creates `TARGET.<table>` `LIKE` its stage table if it does not exist yet.
3. In **one transaction**, merges the latest row per primary key into `TARGET`,
   then deletes from `STAGE` only the rows it merged. Rows that land during the
   merge stay in `STAGE` for the next call.

**The watermark is `TARGET` itself.** Each cycle reads
`MAX(<last-updated column>)` from `TARGET.<table>`. There is no control table.
Do not manually delete or truncate `TARGET` rows unless you intend to re-pull
that range.

Table, PK and column names come from flow attributes, so every one is checked
against `^[A-Z0-9_]+$` before it goes into dynamic SQL. Anything else raises
`-20101`.

## Checking freshness

```sql
CALL <DEST_DB>.TARGET.FRESHNESS('<LAST_UPDATED_COLUMN>');
```

Returns row count, max watermark, and unmerged staged rows for each `TARGET`
table. It takes a single column name, so it suits tables that share the same
last-updated column name.

## Limits for CenCal

- **Single-column primary key required.** The flow reads the PK from Oracle's
  `ALL_CONS_COLUMNS`. Any table without one, or with a composite key, is routed
  to `Log Rejects` and not loaded. That covers **PROV_ASSOCIATE** and
  **PROV_LANGUAGE**, which need the separate full-snapshot (truncate and reload)
  flow that was agreed on 10-19. `MERGE_STAGE` is not used for those two.
- **Deletes are not captured.** A watermark batch only sees rows whose
  last-updated column moved. A row deleted in Oracle stays in `TARGET`. If that
  matters for a table, add a periodic full reconcile for it.
- **COSE Dev is fully restored every night.** If the restore resets
  last-updated values to earlier times, rows changed before the restore are not
  re-pulled, because the watermark comes from `TARGET`. If it rewrites them to
  the restore time, every row is pulled again. Neither case has been tested.
  Schedule the flow after the restore finishes, and check the first post-restore
  run.
- **Schema changes are not handled.** A column added in Oracle does not appear
  in an existing `STAGE`/`TARGET` table. That is the enhancement I mentioned.
