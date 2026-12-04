-- =====================================================================
-- 06_orchestration.sql  |  Scale: "billions of rows per day"
-- Snowpipe auto-ingest -> Stream -> Task chain. Everything is set-based and incremental.
-- =====================================================================
-- 1. Auto-ingest files as they land (cloud-event driven). Wrap the COPY statements from 02/04 in pipes.
-- CREATE PIPE RAW.P_MEMBER_MAIN AUTO_INGEST=TRUE AS COPY INTO RAW.MEMBER_FILE_RAW ... ;
-- 2. Stream tells us which RAW rows are new (no full re-scans)
CREATE OR REPLACE STREAM RAW.S_MEMBER_RAW ON TABLE RAW.MEMBER_FILE_RAW APPEND_ONLY = TRUE;

-- 3. Task chain: staging -> DQ gate -> country split -> redemptions
CREATE OR REPLACE TASK CORE.T_STAGE   WAREHOUSE = ETL_WH SCHEDULE = '15 MINUTE'
  WHEN SYSTEM$STREAM_HAS_DATA('RAW.S_MEMBER_RAW') AS CALL STG.SP_LOAD_STAGING();      -- 02 wrapped in a procedure
CREATE OR REPLACE TASK CORE.T_DQ      WAREHOUSE = ETL_WH AFTER CORE.T_STAGE  AS CALL DQ.SP_RUN_CHECKS();      -- 05
CREATE OR REPLACE TASK CORE.T_SPLIT   WAREHOUSE = ETL_WH AFTER CORE.T_DQ     AS CALL CORE.SP_LOAD_COUNTRY_TABLES(CURRENT_BATCH());
CREATE OR REPLACE TASK CORE.T_REDEEM  WAREHOUSE = ETL_WH AFTER CORE.T_STAGE  AS CALL CORE.SP_LOAD_REDEMPTIONS(CURRENT_BATCH());   -- 04
-- ALTER TASK ... RESUME;  (resume children first, root last)

/* Scaling notes
 - Clustering keys: RAW/STG by (file_date, member_id); country tables by member_id so MERGE prunes micro-partitions.
 - Process per batch/file-date, never full-table; MERGE touches only the day's delta.
 - Size the warehouse to the batch (XL for the daily bulk, XS for trickle); multi-cluster for concurrency.
 - Use Search Optimization on member_id for point lookups; COPY history gives per-file idempotency.
 - If the engine is Spark/Databricks instead: same logic with window functions (row_number) + Delta MERGE, partitioned by country.
*/
