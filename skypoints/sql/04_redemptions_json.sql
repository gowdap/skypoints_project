-- =====================================================================
-- 04_redemptions_json.sql   (Deliverable 4: flatten JSON + join back to members)
-- =====================================================================
USE DATABASE SKYPOINTS;
CREATE OR REPLACE FILE FORMAT RAW.FF_JSON TYPE=JSON STRIP_OUTER_ARRAY=TRUE;   -- handles NDJSON and [ ... ] files

COPY INTO RAW.REDEMPTION_FEED_RAW (batch_id,file_name,file_row_number,payload)
FROM (SELECT $batch_id, METADATA$FILENAME, METADATA$FILE_ROW_NUMBER, $1 FROM @RAW.MEMBER_STAGE/redemptions/)
FILE_FORMAT=(FORMAT_NAME='RAW.FF_JSON') ON_ERROR='CONTINUE';

-- One feed record (member) fans out to N redemption rows via LATERAL FLATTEN.
-- Validate first; bad transactions go to REJECT, good ones are MERGEd (a txn can change PENDING -> COMPLETED, so UPSERT not insert).
CREATE OR REPLACE TEMPORARY TABLE STG.REDEMPTION_FLAT AS
SELECT
  r.batch_id, r.file_name,
  TRIM(r.payload:member_id::STRING)                         AS member_id,
  TRY_TO_DATE(r.payload:feed_date::STRING, 'YYYYMMDD')      AS feed_date,
  TRIM(t.value:txn_id::STRING)                              AS txn_id,
  TRY_TO_DATE(t.value:txn_date::STRING, 'YYYYMMDD')         AS txn_date,
  TRIM(t.value:partner::STRING)                             AS partner,
  TRY_TO_NUMBER(t.value:miles_redeemed::STRING)             AS miles_redeemed,
  UPPER(TRIM(t.value:status::STRING))                       AS status,
  t.value                                                   AS raw_txn
FROM RAW.REDEMPTION_FEED_RAW r,
     LATERAL FLATTEN(INPUT => r.payload:redemptions, OUTER => TRUE) t     -- OUTER: keep members with an empty list visible
WHERE r.batch_id = $batch_id;

CREATE OR REPLACE TEMPORARY TABLE STG.REDEMPTION_CHECKED AS
SELECT f.*,
  ARRAY_CONSTRUCT_COMPACT(
    IFF(txn_id IS NULL OR txn_id = '',            'TXN_ID_MISSING', NULL),
    IFF(member_id IS NULL OR member_id = '',      'MEMBER_ID_MISSING', NULL),
    IFF(txn_date IS NULL,                         'TXN_DATE_INVALID', NULL),
    IFF(txn_date > feed_date,                     'TXN_DATE_AFTER_FEED_DATE', NULL),
    IFF(miles_redeemed IS NULL OR miles_redeemed <= 0, 'MILES_NOT_POSITIVE', NULL),
    IFF(status NOT IN ('COMPLETED','PENDING','CANCELLED','REVERSED') OR status IS NULL, 'STATUS_UNKNOWN', NULL),
    IFF(partner IS NULL OR partner = '',          'PARTNER_MISSING', NULL)
  ) AS errs
FROM STG.REDEMPTION_FLAT f
WHERE txn_id IS NOT NULL OR raw_txn IS NOT NULL;

INSERT INTO STG.REDEMPTION_REJECT (txn_id,member_id,errors,payload,batch_id)
SELECT txn_id, member_id, errs, raw_txn, batch_id FROM STG.REDEMPTION_CHECKED WHERE ARRAY_SIZE(errs) > 0;

MERGE INTO CORE.REDEMPTION_TXN t
USING (SELECT * FROM STG.REDEMPTION_CHECKED WHERE ARRAY_SIZE(errs) = 0
       QUALIFY ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY feed_date DESC, file_name DESC) = 1) s   -- dedupe inside batch
  ON t.txn_id = s.txn_id
WHEN MATCHED AND s.feed_date >= t.feed_date THEN UPDATE SET
     txn_date=s.txn_date, feed_date=s.feed_date, partner=s.partner, miles_redeemed=s.miles_redeemed,
     status=s.status, source_file=s.file_name, updated_ts=CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (txn_id,member_id,txn_date,feed_date,partner,miles_redeemed,status,source_file)
     VALUES (s.txn_id,s.member_id,s.txn_date,s.feed_date,s.partner,s.miles_redeemed,s.status,s.file_name);

-- ---------------------------------------------------------------------
-- JOIN BACK TO MEMBER PROFILE
--  * Join key: member_id (VARCHAR on both sides, trimmed at load).
--  * Members are split by country, so join against CORE.V_MEMBER_ALL (UNION ALL view) -- or, for speed on big
--    volumes, first look up the table in CORE.MEMBER_LOCATION and join only that table.
--  * LEFT JOIN so orphan redemptions (member not loaded yet / bad id) stay visible instead of silently vanishing.
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW CORE.V_REDEMPTION_WITH_MEMBER AS
SELECT x.txn_id, x.txn_date, x.partner, x.miles_redeemed, x.status,
       m.member_id, m.member_name, m.tier_code, m.iso_country, m.is_active, m.stale_member,
       (m.member_id IS NULL) AS is_orphan
FROM CORE.REDEMPTION_TXN x
LEFT JOIN CORE.V_MEMBER_ALL m ON m.member_id = x.member_id;

-- Example: completed miles per country & tier
SELECT iso_country, tier_code, SUM(miles_redeemed) AS miles
FROM CORE.V_REDEMPTION_WITH_MEMBER WHERE status = 'COMPLETED' GROUP BY 1,2 ORDER BY 3 DESC;
