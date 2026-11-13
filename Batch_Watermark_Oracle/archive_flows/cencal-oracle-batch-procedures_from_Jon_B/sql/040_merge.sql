/* ============================================================================
   040_merge.sql

   MERGE_STAGE(table, pk, wm_col, expected_rows, batch): fold one table's staged rows
   into TARGET and clear exactly the rows it folded. The flow calls it once per
   table per cycle, after `Land Rows` reports success.

   WHY A PROCEDURE AND NOT A MERGE IN THE FLOW
   The column list differs per table and is only known once the flow has
   created the stage table, and the merge and the stage clear must commit
   together. One CALL per table keeps NiFi's PutSQL to a single statement and
   puts the logic where a customer can read and test it.

   THE VISIBILITY GUARD, PER BATCH
   Snowpipe Streaming reporting success is not, by itself, evidence that the rows
   are queryable yet. Every row a cycle fetches carries INGESTED_AT = that
   cycle's source-clock bound (`batch`), so a batch is identifiable. The guard
   counts THIS batch only:
     batch rows >= expected  -> visible; merge everything staged up to MAX bound
     batch rows  = 0 and TARGET already holds INGESTED_AT >= batch
                             -> an earlier call (for a later cycle) merged it: OK
     otherwise               -> RAISE; the caller retries and the rows arrive
   Counting the whole stage instead was a real bug found by running: one call
   would merge a later cycle's rows, and that cycle's call then waited forever
   for rows that had already been folded in.

   THE CLEAR IS BOUNDED, NOT A TRUNCATE
   The bound is MAX(INGESTED_AT) captured at the start. Only rows at or below it
   are merged and deleted, so rows that land while the merge runs survive to
   the next call instead of being deleted unmerged.

   Identifiers arrive from flow attributes, so every one is checked against
   ^[A-Z0-9_]+$ before it is used in dynamic SQL. Snowflake RLIKE is anchored.

   Run with:  snow sql -c <conn> -f 040_merge.sql -D "dest_db=<DEST_DB>" -D "runtime_role=<RUNTIME_ROLE>"
   ============================================================================ */
USE ROLE ACCOUNTADMIN;

CREATE OR REPLACE PROCEDURE &{ dest_db }.TARGET.MERGE_STAGE(
    P_TABLE STRING, P_PK STRING, P_WM_COL STRING, P_EXPECTED NUMBER, P_BATCH STRING)
RETURNS STRING
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
  t STRING DEFAULT UPPER(:P_TABLE);
  pk STRING DEFAULT UPPER(:P_PK);
  wm STRING DEFAULT UPPER(:P_WM_COL);
  stage_fqn STRING;
  target_fqn STRING;
  staged NUMBER;
  in_batch NUMBER;
  target_exists NUMBER;
  target_max_ingest TIMESTAMP_NTZ;
  batch_ts TIMESTAMP_NTZ DEFAULT TO_TIMESTAMP_NTZ(:P_BATCH);
  bound TIMESTAMP_NTZ;
  set_list STRING;
  col_list STRING;
  src_list STRING;
  merged NUMBER DEFAULT 0;
  cleared NUMBER DEFAULT 0;
  bad_identifier EXCEPTION (-20101, 'MERGE_STAGE: identifier failed validation');
  not_visible EXCEPTION (-20102, 'MERGE_STAGE: staged rows not yet visible, retry');
BEGIN
  IF (NOT (:t RLIKE '[A-Z0-9_]+' AND :pk RLIKE '[A-Z0-9_]+' AND :wm RLIKE '[A-Z0-9_]+')) THEN
    RAISE bad_identifier;
  END IF;
  stage_fqn := CURRENT_DATABASE() || '.STAGE.' || :t;
  target_fqn := CURRENT_DATABASE() || '.TARGET.' || :t;

  SELECT COUNT(*), MAX(INGESTED_AT), COUNT_IF(INGESTED_AT = :batch_ts)
    INTO :staged, :bound, :in_batch FROM IDENTIFIER(:stage_fqn);
  IF (:in_batch < :P_EXPECTED) THEN
    SELECT COUNT(*) INTO :target_exists FROM INFORMATION_SCHEMA.TABLES
     WHERE TABLE_SCHEMA = 'TARGET' AND TABLE_NAME = :t;
    IF (:in_batch = 0 AND :target_exists = 1) THEN
      SELECT MAX(INGESTED_AT) INTO :target_max_ingest FROM IDENTIFIER(:target_fqn);
      IF (:target_max_ingest >= :batch_ts) THEN
        RETURN 'batch already merged';
      END IF;
    END IF;
    RAISE not_visible;
  END IF;
  IF (:staged = 0) THEN
    RETURN 'nothing staged';
  END IF;

  EXECUTE IMMEDIATE 'CREATE TABLE IF NOT EXISTS ' || :target_fqn || ' LIKE ' || :stage_fqn;

  SELECT LISTAGG('"' || COLUMN_NAME || '" = s."' || COLUMN_NAME || '"', ', ') WITHIN GROUP (ORDER BY ORDINAL_POSITION),
         LISTAGG('"' || COLUMN_NAME || '"', ', ') WITHIN GROUP (ORDER BY ORDINAL_POSITION),
         LISTAGG('s."' || COLUMN_NAME || '"', ', ') WITHIN GROUP (ORDER BY ORDINAL_POSITION)
    INTO :set_list, :col_list, :src_list
    FROM INFORMATION_SCHEMA.COLUMNS
   WHERE TABLE_SCHEMA = 'STAGE' AND TABLE_NAME = :t;

  BEGIN TRANSACTION;
  EXECUTE IMMEDIATE
    'MERGE INTO ' || :target_fqn || ' d USING (' ||
    '  SELECT * FROM ' || :stage_fqn || ' WHERE INGESTED_AT <= ''' || :bound::STRING || '''::TIMESTAMP_NTZ' ||
    '  QUALIFY ROW_NUMBER() OVER (PARTITION BY "' || :pk || '" ORDER BY "' || :wm || '" DESC, INGESTED_AT DESC) = 1' ||
    ') s ON d."' || :pk || '" = s."' || :pk || '"' ||
    ' WHEN MATCHED THEN UPDATE SET ' || :set_list ||
    ' WHEN NOT MATCHED THEN INSERT (' || :col_list || ') VALUES (' || :src_list || ')';
  merged := SQLROWCOUNT;
  EXECUTE IMMEDIATE 'DELETE FROM ' || :stage_fqn || ' WHERE INGESTED_AT <= ''' || :bound::STRING || '''::TIMESTAMP_NTZ';
  cleared := SQLROWCOUNT;
  COMMIT;
  RETURN 'merged ' || :merged || ', cleared ' || :cleared;
EXCEPTION
  WHEN OTHER THEN
    ROLLBACK;
    RAISE;
END;
$$;

GRANT USAGE ON PROCEDURE &{ dest_db }.TARGET.MERGE_STAGE(STRING, STRING, STRING, NUMBER, STRING) TO ROLE &{ runtime_role };

/* Freshness, destination side. Source-vs-destination lag needs the source and
   lives in the walkthrough; this reports what landed and when. */
CREATE OR REPLACE PROCEDURE &{ dest_db }.TARGET.FRESHNESS(P_WM_COL STRING)
RETURNS TABLE (TABLE_NAME STRING, ROW_COUNT NUMBER, MAX_WATERMARK TIMESTAMP_NTZ, STAGED_UNMERGED NUMBER)
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
  q STRING DEFAULT '';
  wm STRING DEFAULT UPPER(:P_WM_COL);
  c CURSOR FOR SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TARGET' AND TABLE_TYPE = 'BASE TABLE' ORDER BY 1;
  res RESULTSET;
  bad_identifier EXCEPTION (-20101, 'FRESHNESS: identifier failed validation');
BEGIN
  IF (NOT :wm RLIKE '[A-Z0-9_]+') THEN
    RAISE bad_identifier;
  END IF;
  FOR r IN c DO
    q := q || IFF(q = '', '', ' UNION ALL ') ||
      'SELECT ''' || r.TABLE_NAME || ''', (SELECT COUNT(*) FROM TARGET."' || r.TABLE_NAME || '"), ' ||
      '(SELECT MAX("' || :wm || '") FROM TARGET."' || r.TABLE_NAME || '"), ' ||
      '(SELECT COUNT(*) FROM STAGE."' || r.TABLE_NAME || '")';
  END FOR;
  IF (q = '') THEN
    q := 'SELECT NULL::STRING, NULL::NUMBER, NULL::TIMESTAMP_NTZ, NULL::NUMBER WHERE FALSE';
  END IF;
  res := (EXECUTE IMMEDIATE :q);
  RETURN TABLE(res);
END;
$$;

GRANT USAGE ON PROCEDURE &{ dest_db }.TARGET.FRESHNESS(STRING) TO ROLE &{ runtime_role };
