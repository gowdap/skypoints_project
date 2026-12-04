-- =====================================================================
-- 02_load_raw_and_staging.sql   (Deliverable 2: staging + Age + Stale_Member)
-- =====================================================================
USE DATABASE SKYPOINTS;
SET batch_id  = 'B20240115_01';
SET file_date = '2024-01-15'::DATE;     -- feed business date. Age/stale are computed vs THIS (reproducible re-runs), not CURRENT_DATE

-- ---------- Stage + file formats ----------
CREATE STAGE IF NOT EXISTS RAW.MEMBER_STAGE;
-- \x01 delimiter => each physical line lands in $1 intact; we split on '|' ourselves so we can COUNT fields
CREATE OR REPLACE FILE FORMAT RAW.FF_LINE   TYPE=CSV FIELD_DELIMITER='\x01' RECORD_DELIMITER='\n' SKIP_BLANK_LINES=TRUE FIELD_OPTIONALLY_ENCLOSED_BY=NONE;
CREATE OR REPLACE FILE FORMAT RAW.FF_CSV_HDR TYPE=CSV FIELD_DELIMITER=',' SKIP_HEADER=1 FIELD_OPTIONALLY_ENCLOSED_BY='"' NULL_IF=();

-- ---------- RAW load: main pipe file (|H| header row skipped, only |D| rows kept) ----------
COPY INTO RAW.MEMBER_FILE_RAW
 (batch_id,source_system,file_name,file_date,file_row_number,field_count,
  member_name,member_id,enrollment_date,last_flight_date,tier_code,agent_name,state,country,dob,is_active)
FROM (
  SELECT $batch_id,'MAIN',METADATA$FILENAME,$file_date,METADATA$FILE_ROW_NUMBER,
         ARRAY_SIZE(SPLIT($1,'|'))-2,                       -- leading '|' and the 'D' marker are not data fields
         SPLIT_PART($1,'|',3),SPLIT_PART($1,'|',4),SPLIT_PART($1,'|',5),SPLIT_PART($1,'|',6),
         SPLIT_PART($1,'|',7),SPLIT_PART($1,'|',8),SPLIT_PART($1,'|',9),SPLIT_PART($1,'|',10),
         SPLIT_PART($1,'|',11),SPLIT_PART($1,'|',12)
  FROM @RAW.MEMBER_STAGE/main/ t
  WHERE SPLIT_PART($1,'|',2) = 'D')
FILE_FORMAT=(FORMAT_NAME='RAW.FF_LINE') ON_ERROR='CONTINUE';   -- COPY history makes loads idempotent per file

-- ---------- RAW load: country feeds with their own layouts (same canonical raw table) ----------
COPY INTO RAW.MEMBER_FILE_RAW (batch_id,source_system,file_name,file_date,file_row_number,
   member_id,member_name,tier_code,member_type,dob,enrollment_date,last_flight_date)
FROM (SELECT $batch_id,'AUS',METADATA$FILENAME,$file_date,METADATA$FILE_ROW_NUMBER,$1,$2,$3,$4,$5,$6,$7 FROM @RAW.MEMBER_STAGE/aus/)
FILE_FORMAT=(FORMAT_NAME='RAW.FF_CSV_HDR') ON_ERROR='CONTINUE';

COPY INTO RAW.MEMBER_FILE_RAW (batch_id,source_system,file_name,file_date,file_row_number,
   member_id,member_name,dob,tier_code,enrollment_date,member_type,last_flight_date)
FROM (SELECT $batch_id,'IND',METADATA$FILENAME,$file_date,METADATA$FILE_ROW_NUMBER,$1,$2,$3,$4,$5,$6,$7 FROM @RAW.MEMBER_STAGE/ind/)
FILE_FORMAT=(FORMAT_NAME='RAW.FF_CSV_HDR') ON_ERROR='CONTINUE';

COPY INTO RAW.MEMBER_FILE_RAW (batch_id,source_system,file_name,file_date,file_row_number,
   member_id,member_name,tier_code,enrollment_date,last_flight_date)
FROM (SELECT $batch_id,'USA',METADATA$FILENAME,$file_date,METADATA$FILE_ROW_NUMBER,$1,$2,$3,$4,$5 FROM @RAW.MEMBER_STAGE/usa/)
FILE_FORMAT=(FORMAT_NAME='RAW.FF_CSV_HDR') ON_ERROR='CONTINUE';

-- ---------- Flexible date parser (UDF). NULL on anything unusable; never throws ----------
CREATE OR REPLACE FUNCTION STG.PARSE_DATE_FLEX(S VARCHAR, FMT VARCHAR)
RETURNS DATE
AS $$
  CASE
    WHEN S IS NULL OR TRIM(S) = '' OR UPPER(TRIM(S)) IN ('NULL','N/A','NA') OR TRIM(S) LIKE '%#%' THEN NULL   -- '########' = Excel column-overflow
    WHEN FMT = 'MDY_COMPACT' THEN COALESCE(
         TRY_TO_DATE(LPAD(TRIM(S),8,'0'), 'MMDDYYYY'),                                  -- 03051985 / 3051985 (lost leading zero) / 6152022
         IFF(LENGTH(TRIM(S)) = 7,                                                       -- 1052022 may be MM-D-YYYY (Oct 5) -> second reading
             TRY_TO_DATE(SUBSTR(TRIM(S),1,2)||'0'||SUBSTR(TRIM(S),3), 'MMDDYYYY'), NULL))
    ELSE TRY_TO_DATE(TRIM(S), FMT)
  END
$$;

-- ---------- STG load: typed, derived columns, DQ flags (one set-based statement; scales out with warehouse size) ----------
INSERT INTO STG.MEMBER_STG
WITH src AS (
  SELECT r.*, f.enroll_fmt, f.flight_fmt, f.dob_fmt, COALESCE(NULLIF(TRIM(r.country),''), f.default_country) AS ctry
  FROM RAW.MEMBER_FILE_RAW r JOIN DQ.SOURCE_DATE_FORMAT f USING (source_system)
  WHERE r.batch_id = $batch_id
),
parsed AS (
  SELECT s.*,
    STG.PARSE_DATE_FLEX(enrollment_date , enroll_fmt) AS enroll_d,
    STG.PARSE_DATE_FLEX(last_flight_date, flight_fmt) AS flight_d,
    STG.PARSE_DATE_FLEX(dob             , dob_fmt   ) AS dob_d,
    m.iso_country, m.target_table, t.tier_code AS tier_ok
  FROM src s LEFT JOIN DQ.COUNTRY_MAP m ON UPPER(TRIM(s.ctry)) = m.raw_country
             LEFT JOIN DQ.TIER_REF   t ON UPPER(TRIM(s.tier_code)) = t.tier_code
),
derived AS (
  SELECT p.*,
    IFF(dob_d IS NULL, NULL,                                                     -- age = whole years completed on feed date
        DATEDIFF('year', dob_d, file_date) - IFF(TO_CHAR(file_date,'MMDD') < TO_CHAR(dob_d,'MMDD'), 1, 0)) AS age_v,
    DATEDIFF('day', flight_d, file_date) AS days_since
  FROM parsed p
)
SELECT
  batch_id, source_system, file_name, file_date, file_row_number,
  NULLIF(TRIM(member_id),''), NULLIF(TRIM(member_name),''), enroll_d, flight_d,
  NULLIF(UPPER(TRIM(tier_code)),''), NULLIF(TRIM(agent_name),''), NULLIF(UPPER(TRIM(state)),''),
  UPPER(TRIM(ctry)), iso_country, target_table, NULLIF(TRIM(post_code),''),
  IFF(dob_d > file_date OR age_v > 120, NULL, dob_d),                           -- impossible DOB nulled (warning raised below)
  NULLIF(UPPER(TRIM(is_active)),''), NULLIF(UPPER(TRIM(member_type)),''),
  age_v, days_since,
  COALESCE(days_since > 90, TRUE),                                              -- ASSUMPTION: never flown (NULL) counts as stale
  -- ---- blocking errors (row rejected) ----
  ARRAY_CONSTRUCT_COMPACT(
    IFF(NULLIF(TRIM(member_id),'') IS NULL,                'MEMBER_ID_MISSING', NULL),
    IFF(LENGTH(TRIM(member_id)) > 18,                      'MEMBER_ID_TOO_LONG', NULL),
    IFF(NOT REGEXP_LIKE(TRIM(COALESCE(member_id,'x')), '[A-Za-z0-9]+'), 'MEMBER_ID_BAD_CHARS', NULL),
    IFF(NULLIF(TRIM(member_name),'') IS NULL,              'MEMBER_NAME_MISSING', NULL),
    IFF(LENGTH(TRIM(member_name)) > 255,                   'MEMBER_NAME_TOO_LONG', NULL),
    IFF(enroll_d IS NULL,                                  'ENROLLMENT_DATE_MISSING_OR_INVALID', NULL),
    IFF(enroll_d > file_date,                              'ENROLLMENT_DATE_IN_FUTURE', NULL),
    IFF(target_table IS NULL,                              'COUNTRY_UNMAPPED', NULL),
    IFF(source_system = 'MAIN' AND field_count <> 10,      'FIELD_COUNT_MISMATCH', NULL)   -- shifted/missing column (e.g. Agent_Name dropped)
  ) AS dq_errors,
  -- ---- warnings (row loaded; offending optional field nulled) ----
  ARRAY_CONSTRUCT_COMPACT(
    IFF(NULLIF(TRIM(dob),'') IS NOT NULL AND (dob_d IS NULL OR dob_d > file_date OR age_v > 120), 'DOB_INVALID_OR_IMPOSSIBLE', NULL),
    IFF(NULLIF(TRIM(last_flight_date),'') IS NOT NULL AND flight_d IS NULL,   'FLIGHT_DATE_INVALID', NULL),
    IFF(flight_d < enroll_d,                               'FLIGHT_BEFORE_ENROLLMENT', NULL),
    IFF(flight_d > file_date,                              'FLIGHT_DATE_IN_FUTURE', NULL),
    IFF(NULLIF(TRIM(tier_code),'') IS NOT NULL AND tier_ok IS NULL, 'TIER_UNKNOWN', NULL),
    IFF(is_active IS NOT NULL AND UPPER(TRIM(is_active)) NOT IN ('A','I'),    'ACTIVE_FLAG_UNKNOWN', NULL),
    IFF(LENGTH(TRIM(dob)) = 7 AND dob_fmt='MDY_COMPACT',   'DOB_LEADING_ZERO_LOST', NULL),
    IFF(source_system='USA' AND (LENGTH(TRIM(enrollment_date))=7 OR LENGTH(TRIM(last_flight_date))=7), 'AMBIGUOUS_COMPACT_DATE', NULL),
    IFF(NULLIF(TRIM(post_code),'') IS NOT NULL AND NOT REGEXP_LIKE(TRIM(post_code),'[0-9]{1,5}'), 'POST_CODE_NOT_NUMERIC', NULL)
  ) AS dq_warnings,
  FALSE, CURRENT_TIMESTAMP()
FROM derived;

UPDATE STG.MEMBER_STG SET is_valid = (ARRAY_SIZE(dq_errors) = 0) WHERE batch_id = $batch_id;
