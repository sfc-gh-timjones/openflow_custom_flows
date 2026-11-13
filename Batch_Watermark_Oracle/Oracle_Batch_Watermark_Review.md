# Oracle Batch Watermark — Flow Review

Flow file: `Oracle_Batch_Watermark_Original.json` (kept unmodified; this is the original as received).

> **Status update (current):** The companion SQL files (`010_destination.sql` and `040_merge.sql`) have been received and are in the `sql/` folder. `MERGE_STAGE` lives in the `UTILITIES` schema (not `TARGET`), takes 7 parameters, and handles stage schema / target schema as separate arguments. Oracle v9 (`oracle_batch_watermark_v9.json`) has been created addressing several issues from this review: schema auto-creation, structured error routing, improved processor naming, and CenCal parameters pre-set. The analysis below reflects the **original** flow as received.

Flow name **Oracle Batch Watermark**, parameter context **Oracle Batch Watermark Parameters**. 23 processors, 30 connections, 7 controller services.

It's an incremental (watermark-based) load from Oracle into Snowflake. It isn't a full reload, and it isn't CDC.

## Follow-up with the flow author

The flow depends on Snowflake setup that wasn't included with it. Until that setup is in hand, the end-to-end behavior can't be verified.

### Missing files to request

| File | Why we know it exists | What it most likely contains |
|---|---|---|
| `010_destination.sql` | Named in the `Destination Database` parameter description: *"provisioned with 010_destination.sql and 040_merge.sql"* | **Received — see `sql/` folder.** The destination database, `UTILITIES` schema, grants to the runtime role. |
| `040_merge.sql` | Named in the same parameter description | **Received — see `sql/` folder.** The `PROD_RAW.UTILITIES.MERGE_STAGE(table, pk, watermark_col, row_count, batch, target_schema, stage_schema)` stored procedure called by the **Merge** processor. |
| `020_*.sql`, `030_*.sql` | **Inferred** from the 010/040 numbering, so they may not exist | Possibly target table DDL, Oracle-side grants, a watermark or audit table, or an initial seed |
| Any Oracle-side setup script | Inferred: the `Oracle Username` description calls for a read-only user with `CREATE SESSION` + `SELECT` | Oracle user creation and grants, including access to `ALL_CONSTRAINTS` / `ALL_CONS_COLUMNS` |
| Any README or runbook | Not referenced; worth asking | Intended schedule, sizing, known limitations |

### Questions for the flow author

**`MERGE_STAGE` procedure (the most important group)**
1. Can you send `040_merge.sql`? The flow calls `CALL <db>.TARGET.MERGE_STAGE('<table>', '<pk>', '<watermark_col>', <row_count>, '<upper>')`, but the procedure isn't in what I received.
2. Is it a `MERGE` upsert on the PK? What does it do with `row_count` and `upper`? Is `row_count` a sanity check against the stage row count, and is `upper` written to an audit or watermark table?
3. Does it de-duplicate STAGE by PK, for example keeping the latest by watermark or `INGESTED_AT`, before merging? `Land Rows` has offset tracking disabled, so a retried Snowpipe Streaming batch can land duplicate rows in STAGE.
4. Does it clear STAGE after a successful merge (`DELETE` / `TRUNCATE`)? The flow never clears STAGE itself.
5. Does it create the TARGET table on the first load, or does `010_destination.sql` (or another script) create it ahead of time?
6. How does it handle schema drift? The stage table adds new columns but ignores dropped columns and type changes.
7. Is the merge transactional? If it fails partway through, what state is left behind?

**Setup**

8. Can you send `010_destination.sql`, and are there `020` or `030` scripts I should run as well? In what order?
9. Do the `STAGE` and `TARGET` schemas need to exist before the flow starts? The flow doesn't create schemas.
10. What privileges does the runtime role need? Does it own the STAGE tables and the procedure, or only have `USAGE`?

**Watermark and time zone**

11. Are the watermark columns in the source tables UTC? `wm.upper` is computed as Oracle UTC (`SYS_EXTRACT_UTC(SYSTIMESTAMP)`). Our source `LAST_MODIFIED` columns may hold Pacific wall-clock time, which would push the window 7–8 hours off.
12. What are the source column types: `DATE`, `TIMESTAMP(n)`, `WITH TIME ZONE` or `WITH LOCAL TIME ZONE`? The flow formats timestamps with `FF3` (milliseconds), so `TIMESTAMP(6/9)` gets truncated.
13. Was a strict `>` on a single timestamp intended? Rows that share the same watermark value, or commit later than the 10-second safety lag, could be missed.

**Operations and concurrency**

14. Was the flow tested on a multi-node runtime? `Trigger Pull` uses `executionNode = ALL`, so every node fires every 60 s. Should it be **Primary**?
15. What happens if a run takes longer than 60 s? I don't see an overlap guard, and two runs would read the same `since` and race on STAGE and the merge.
16. On a first load (`since` = 1900) of a large table, `Fetch Delta` returns one unchunked FlowFile with a 30 s `Max Wait Time`. Is there an intended way to do the initial load, such as a one-off bulk load first?

**Failure handling**

17. `Read Target Max` failure routes to `Default Since`, so a Snowflake permission or network error would trigger a full reload from 1900. Is that intentional, or should a failed read stop the run?
18. The `Merge` failure relationship loops back to itself with no terminal log. Is there alerting somewhere I'm not seeing?
19. Several `ReplaceText` failures are auto-terminated (Load Table List, Build PK Query, Build Max Query, Build Query, Build Merge Call). Is that deliberate?

**Scope**

20. Deletes in Oracle aren't captured by a watermark load. Is that acceptable, or is there a periodic reconcile or a soft-delete column?
21. Tables with composite primary keys are rejected by `Single Column PK`. Is there a plan for those?
22. Is this intended for production, or as a reference / proof of concept?

### Draft message

> Hi <name>, thanks for sending over the Oracle Batch Watermark flow. I've gone through it and the watermark design makes sense to me: a `(since, upper]` window, with the upper bound taken from the Oracle UTC clock minus the safety lag, `since` taken from the target max, streaming into STAGE, then `MERGE_STAGE`.
>
> A few things weren't in what I received, and I'd like to review them before I stand it up:
> - **`010_destination.sql` and `040_merge.sql`**, which the `Destination Database` parameter refers to, plus any `020`/`030` scripts and the order to run them in.
> - Mainly I want to see **`TARGET.MERGE_STAGE`**. Does it de-dupe STAGE by PK (`Land Rows` has offset tracking disabled, so retries can duplicate rows), clear STAGE after the merge, and create the TARGET table on the first load?
>
> A few design questions:
> 1. Our `LAST_MODIFIED` columns may be in Pacific time, while `wm.upper` is UTC. Did you assume UTC watermark columns? I'm planning to expose a UTC column through a view using `FROM_TZ(..., 'America/Los_Angeles') AT TIME ZONE 'UTC'`.
> 2. `Trigger Pull` runs on all nodes every 60 s with no overlap guard. Should that be Primary-only?
> 3. A failed `Read Target Max` falls through to `Default Since` (1900), which would trigger a full reload. Was that intentional?
> 4. How do you handle the initial load of large tables, given `Fetch Delta` isn't chunked and has a 30 s timeout?
> 5. Was it meant to be acceptable that deletes aren't captured?
>
> Thanks!

## What it does

```
Trigger Pull (every 60 s)
 → Read Source Clock      Oracle: UTC now − Safety Lag Seconds  → wm.upper
 → Extract Clock
 → Load Table List        #{Source Tables}: "TABLE:WATERMARK_COL, ..."
 → Split Table List       one FlowFile per entry
 → Parse Entry            regex TABLE:COLUMN → wm.table, wm.col (uppercased)
 → Build PK Query / Read Source PK / Extract PK
                          Oracle ALL_CONSTRAINTS + ALL_CONS_COLUMNS → wm.pk, wm.pkn
 → Single Column PK       only tables with exactly 1 PK column continue
 → Build Max Query / Read Target Max / Extract Since
                          Snowflake: MAX(wm.col) FROM <db>.TARGET.<table> → wm.since
 → Default Since          empty → 1900-01-01T00:00:00.000
 → Build Query / Fetch Delta
                          Oracle: SELECT t.*, <wm.upper> AS INGESTED_AT
                                  WHERE col > wm.since AND col <= wm.upper
 → Skip Empty             0 rows → dropped
 → Ensure Stage Table     Snowflake: CREATE TABLE IF NOT EXISTS <db>.STAGE.<table>
 → Land Rows              Snowpipe Streaming → <db>.STAGE.<table>
 → Build Merge Call / Merge
                          CALL <db>.UTILITIES.MERGE_STAGE(table, pk, col, row_count, upper, target_schema, stage_schema)
```

Rejects and most failures go to **Log Rejects** (LogAttribute, WARN).

### Where the watermark bounds come from

| Value | Attribute | Source |
|---|---|---|
| Lower bound (`since`) | `wm.since` | `MAX(<watermark col>)` from the Snowflake **TARGET** table. Defaults to `1900-01-01` if it's empty. |
| Upper bound | `wm.upper` | Oracle `SYS_EXTRACT_UTC(SYSTIMESTAMP) − Safety Lag Seconds` (default 10 s), read `FROM DUAL` |

The window is `(since, upper]`. `wm.upper` is also written into every row as `INGESTED_AT` and passed to `MERGE_STAGE`.

## Objects: created by the flow vs. not

### Created by the flow

| Object | Created by | Notes |
|---|---|---|
| `<Destination Database>.STAGE.<TABLE>` | **Ensure Stage Table** (UpdateSnowflakeTable, `Create Table If Not Exists`, Permanent) | Columns are inferred from the delta's record schema (source columns + `INGESTED_AT`). New columns are added with `ALTER`. Dropped columns and type changes are **ignored**. Only created when a run returns at least one row. |

That's the only object the flow creates.

### Not created by the flow (must exist beforehand)

| Object | Used by | Notes |
|---|---|---|
| `<Destination Database>` | everything | The parameter description says it's "provisioned with **010_destination.sql** and **040_merge.sql**". **Received — see `sql/` folder.** |
| Schema `<Destination Database>.STAGE` | Ensure Stage Table, Land Rows | In the original flow this schema is not auto-created. **In v9 this is auto-created by `Ensure Target Stage Schema`.** |
| Schema `<Destination Database>.TARGET` | Read Target Max, Merge | Same: not auto-created in original. **In v9 auto-created by `Ensure Target Dest Schema`.** |
| `<Destination Database>.TARGET.<TABLE>` | Read Target Max, `MERGE_STAGE` | The flow never creates or reconciles target tables in the original. **In v9, `MERGE_STAGE` creates the target table on first merge.** |
| **Stored procedure `<Destination Database>.UTILITIES.MERGE_STAGE(table, pk, watermark_col, row_count, batch, target_schema, stage_schema)`** | Merge | **Received — in `sql/040_merge.sql`.** Lives in the `UTILITIES` schema (not `TARGET`). Takes 7 parameters. |
| Oracle source tables in `#{Oracle Source Schema}` | Fetch Delta | Read-only user needs `CREATE SESSION` + `SELECT`. It also needs read access to `ALL_CONSTRAINTS` and `ALL_CONS_COLUMNS` for the PK lookup. |
| Oracle JDBC driver asset (`ojdbc11`) | Oracle Source Pool | This has to be uploaded as a parameter asset. |

### Missing companion files

See [Follow-up with the flow author](#follow-up-with-the-flow-author) for the full list of missing files and open questions.

## What's good

- The `(since, upper]` window is sound, and the upper bound comes from the **source** clock, not the runtime's clock.
- The safety lag avoids reading rows from transactions that are still in flight.
- Single-column-PK validation stops ambiguous merges early.
- Empty deltas skip the stage write and the merge.
- Keeping the merge logic in a Snowflake procedure keeps the flow simple.
- Credentials are parameterized, and the password is marked sensitive.

## Risks and considerations

### Correctness

1. **Time zones.** `wm.upper` is UTC. If the source watermark column holds **Pacific (or any non-UTC) wall-clock time**, the window is wrong by 7–8 hours, and the safety lag means nothing. See [Time zone handling](#time-zone-handling).
2. **Target-read failure is treated as a first load.** `Read Target Max` sends **failure** to `Default Since`, so a permissions or network error resets `since` to 1900 and reloads the whole table, when it should stop instead.
3. **Duplicates on retry.** `Land Rows` has `Offset Tracking Resolution = DISABLED` and no deterministic offsets. If a partly written batch is retried, its rows can be duplicated in STAGE. This is only safe if `MERGE_STAGE` de-duplicates by PK.
4. **Rows sharing the watermark value.** The comparison is a strict `>` on a single timestamp. A row committed late with the same timestamp as `since` is skipped. The safety lag reduces this risk but doesn't remove it.
5. **Millisecond precision.** The format strings use `FF3`. Source columns that are `TIMESTAMP(6/9)` get truncated at the boundary, so rows can be reread or missed.
6. **Deletes aren't captured.** A watermark load only sees inserts and updates. Rows deleted in Oracle stay in Snowflake.

### Concurrency

7. **Duplicate runs on a multi-node runtime.** `Trigger Pull` uses `executionNode = ALL`, so every node fires every 60 s. This should be **Primary**.
8. **No overlap guard.** If a run takes longer than 60 s, the next trigger starts another run for the same tables. Both runs read the same `since` and race on STAGE and `MERGE_STAGE`.

### Failure handling and observability

9. **Silent failures.** `Load Table List`, `Build PK Query`, `Build Max Query`, `Build Query` and `Build Merge Call` auto-terminate **failure**. Those errors disappear.
10. **Merge failure retries itself forever.** The `Merge` failure relationship loops back to `Merge`, with no path to a terminal log and no alert.
11. **Merge success is auto-terminated.** There's no record of what was merged.
12. **Generic logging.** Log Rejects dumps every attribute at WARN without saying which step failed or why. Compare this with the Tag Failure pattern in `mssql_full_load_ingestion_snowpipe_streaming.json`.

### Scale and schema

13. **No chunking.** `Fetch Delta` has `Max Rows Per FlowFile = 0`. A first load (since = 1900) or a large backlog becomes a single FlowFile, which strains the content repository and the 30 s query timeout (`Max Wait Time = 30 seconds`).
14. **Stage schema drift is ignored.** Type changes and dropped columns aren't applied to STAGE. Whether TARGET handles them depends on `MERGE_STAGE`.
15. **Identifiers.** Names are uppercased and quoted, so Oracle objects with quoted mixed-case names won't work. Table and column names are also interpolated into SQL. The `Parse Entry` regex (`[A-Za-z0-9_]+`) limits injection, which is good, but `Oracle Source Schema` isn't validated.
16. **Composite PKs are rejected**, by design. Those tables need another approach.

## Time zone handling

The flow assumes the watermark column is in UTC. If it holds Pacific wall-clock time, normalize it to UTC **in the source**, using a view, and point `Source Tables` at the view's UTC column:

```sql
CAST(
  FROM_TZ(last_modified, 'America/Los_Angeles')
    AT TIME ZONE 'UTC'
  AS TIMESTAMP
) AS LAST_MODIFIED_UTC
```

- With a region name (`America/Los_Angeles`), Oracle applies PST or PDT per timestamp from its time-zone files. Don't hard-code `-07:00` or `-08:00`.
- `last_modified` has to actually be Pacific local time. Applying this to a value that's already UTC shifts it incorrectly.
- **Fall-back ambiguity:** local times such as `01:30` on the November transition happen twice, and a timezone-less `TIMESTAMP` can't say which one is meant. If that hour matters, the source needs an offset-aware or UTC column.
- The **target** watermark (`Read Target Max`) must use the same UTC column, or `since` and `upper` will again be on different time bases.

If the column is `TIMESTAMP WITH TIME ZONE` or `WITH LOCAL TIME ZONE`, the current `TO_CHAR`/`TO_TIMESTAMP` round trip drops the zone, and the result depends on the session time zone. That case should be normalized the same way.

## Recommended changes (if this goes beyond a demo)

In priority order:

1. Get `010_destination.sql`, `040_merge.sql` (and any `020`/`030` scripts) and review `MERGE_STAGE` (see [Follow-up with the flow author](#follow-up-with-the-flow-author)).
2. Set `Trigger Pull` to **Primary node** and add an overlap guard (for example, a lock row, or a longer period than the worst-case run).
3. Have `Read Target Max` **fail closed**: send failure to the log, not to `Default Since`. Seed `since` explicitly only when the target table is missing or empty.
4. Normalize watermark columns to UTC (see above).
5. Route every failure, including the `Merge` loop, to a structured failure logger instead of auto-terminating.
6. Add deterministic offsets or confirm that `MERGE_STAGE` de-duplicates by PK.
7. Chunk `Fetch Delta` (`Max Rows Per FlowFile`) and raise `Max Wait Time` for initial loads.
8. Decide how deletes should be handled (periodic full reconcile, soft-delete flag in the source, or accept the gap).

## Verdict

This is a reasonable design for **small-volume incremental loads, in a demo or proof of concept**. The core watermark logic is sound. It isn't production-ready as-is, mainly because of duplicate runs, the fail-open target read, silent failures and the merge retry loop, plus correctness that depends on an external procedure we don't have.

Compared with `oracle_full_load_ingestion_snowpipe_streaming.json`, it moves far less data per run. It's weaker on exactly-once delivery, failure isolation, schema drift and observability.
