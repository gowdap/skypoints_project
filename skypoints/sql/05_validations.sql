-- =====================================================================
-- 05_validations.sql   (Deliverable 5: data-quality checks)
-- Row-level checks already run inside the STG load (dq_errors = reject row, dq_warnings = load + flag).
-- This file adds BATCH-level checks written to DQ.DQ_RESULT, a gate, and investigation queries.
-- severity ERROR => stop the pipeline;  WARN => alert only.
-- =====================================================================
USE DATABASE SKYPOINTS;

INSERT INTO DQ.DQ_RESULT (batch_id, check_name, severity, failed_rows, total_rows)
WITH s AS (SELECT * FROM STG.MEMBER_STG WHERE batch_id = $batch_id),
m AS (
  SELECT COUNT(*) AS total,
    COUNT_IF(NOT is_valid) AS rejected,
    COUNT_IF(ARRAY_CONTAINS('MEMBER_ID_MISSING'::VARIANT,dq_errors) OR ARRAY_CONTAINS('MEMBER_NAME_MISSING'::VARIANT,dq_errors)
          OR ARRAY_CONTAINS('ENROLLMENT_DATE_MISSING_OR_INVALID'::VARIANT,dq_errors)) AS mandatory_missing,
    COUNT_IF(ARRAY_CONTAINS('FIELD_COUNT_MISMATCH'::VARIANT,dq_errors))     AS shifted_cols,
    COUNT_IF(ARRAY_CONTAINS('COUNTRY_UNMAPPED'::VARIANT,dq_errors))         AS bad_country,
    COUNT_IF(ARRAY_CONTAINS('DOB_INVALID_OR_IMPOSSIBLE'::VARIANT,dq_warnings)
          OR ARRAY_CONTAINS('FLIGHT_DATE_INVALID'::VARIANT,dq_warnings))    AS bad_opt_dates,
    COUNT_IF(ARRAY_CONTAINS('FLIGHT_BEFORE_ENROLLMENT'::VARIANT,dq_warnings)) AS flight_before_enroll,
    COUNT_IF(ARRAY_CONTAINS('AMBIGUOUS_COMPACT_DATE'::VARIANT,dq_warnings)) AS ambiguous_dates,
    COUNT_IF(ARRAY_CONTAINS('DOB_LEADING_ZERO_LOST'::VARIANT,dq_warnings))  AS dob_zero_lost,
    COUNT_IF(ARRAY_CONTAINS('TIER_UNKNOWN'::VARIANT,dq_warnings))           AS bad_tier,
    COUNT_IF(ARRAY_CONTAINS('ACTIVE_FLAG_UNKNOWN'::VARIANT,dq_warnings))    AS bad_active
  FROM s),
x AS (
  SELECT
    (SELECT COUNT(*) FROM RAW.MEMBER_FILE_RAW WHERE batch_id = $batch_id)   AS raw_rows,
    (SELECT COUNT(*) FROM (SELECT member_id FROM s WHERE is_valid GROUP BY member_id HAVING COUNT(DISTINCT LOWER(TRIM(member_name))) > 1)) AS id_collisions,
    (SELECT COALESCE(SUM(c-1),0) FROM (SELECT COUNT(*) c FROM s WHERE is_valid GROUP BY member_id HAVING COUNT(*) > 1)) AS dup_in_batch,
    (SELECT COUNT(*) FROM (SELECT member_id FROM CORE.V_MEMBER_ALL GROUP BY member_id HAVING COUNT(*) > 1)) AS multi_country,
    (SELECT COALESCE(MAX(c),0) FROM (SELECT COUNT(*) c FROM s WHERE dob IS NOT NULL GROUP BY dob)) AS top_dob_count,
    (SELECT COUNT(*) FROM s WHERE dob IS NOT NULL)                           AS dob_rows,
    (SELECT COUNT(*) FROM (SELECT txn_id FROM CORE.REDEMPTION_TXN GROUP BY txn_id HAVING COUNT(*) > 1)) AS dup_txn,
    (SELECT COUNT(*) FROM CORE.V_REDEMPTION_WITH_MEMBER WHERE is_orphan)     AS orphan_txn,
    (SELECT COUNT(*) FROM STG.REDEMPTION_REJECT WHERE batch_id = $batch_id)  AS rejected_txn)
SELECT $batch_id, name, sev, failed, m.total FROM m, x, LATERAL (
  SELECT * FROM VALUES
   ('RECONCILIATION: raw rows <> staged rows',                                   'ERROR', ABS(x.raw_rows - m.total)),
   ('MANDATORY: member_id / name / enrollment_date missing or unparseable',      'ERROR', m.mandatory_missing),
   ('KEY UNIQUENESS: member_id in more than one country table',                  'ERROR', x.multi_country),
   ('KEY COLLISION: same member_id, different member_name (two people, one key)', 'ERROR', x.id_collisions),
   ('SHIFTED COLUMNS: field count <> 10',                                        'ERROR', m.shifted_cols),
   ('COUNTRY: unmapped country code',                                            'ERROR', m.bad_country),
   ('VOLUME: reject rate above 1%',                                              'ERROR', IFF(m.rejected > 0.01 * GREATEST(m.total,1), m.rejected, 0)),
   ('REDEMPTION: txn_id duplicated in target',                                   'ERROR', x.dup_txn),
   ('KEY UNIQUENESS: duplicate member_id inside batch (latest kept)',            'WARN',  x.dup_in_batch),
   ('DATES: optional date unparseable / ####### / NULL string / impossible DOB', 'WARN',  m.bad_opt_dates),
   ('DATES: flight before enrollment',                                           'WARN',  m.flight_before_enroll),
   ('DATES: ambiguous compact date (M-DD-YYYY vs MM-D-YYYY)',                    'WARN',  m.ambiguous_dates),
   ('DOB: leading zero lost (7-digit DOB)',                                      'WARN',  m.dob_zero_lost),
   ('DOB: one value on >50% of rows (placeholder DOB)',                          'WARN',  IFF(x.dob_rows > 20 AND x.top_dob_count > 0.5 * x.dob_rows, x.top_dob_count, 0)),
   ('REFERENCE: unknown tier code',                                              'WARN',  m.bad_tier),
   ('REFERENCE: active flag not A/I',                                            'WARN',  m.bad_active),
   ('REDEMPTION: orphan member_id (no profile)',                                 'WARN',  x.orphan_txn),
   ('REDEMPTION: rejected transactions in batch',                                'WARN',  x.rejected_txn)
  AS t(name, sev, failed)
);

-- Gate: raises (and so fails the task, stopping downstream tasks) if any ERROR check has failures
CREATE OR REPLACE PROCEDURE DQ.SP_DQ_GATE(P_BATCH_ID VARCHAR) RETURNS VARCHAR LANGUAGE SQL AS
$$
DECLARE
  dq_failed EXCEPTION (-20001, 'DQ gate failed: see DQ.DQ_RESULT');
  n NUMBER;
BEGIN
  SELECT COUNT(*) INTO :n FROM DQ.DQ_RESULT WHERE batch_id = :P_BATCH_ID AND severity = 'ERROR' AND failed_rows > 0;
  IF (n > 0) THEN RAISE dq_failed; END IF;
  RETURN 'DQ OK';
END;
$$;
CALL DQ.SP_DQ_GATE($batch_id);

-- Investigation: which rule rejected how many rows
SELECT e.value::STRING AS rule, COUNT(*) AS rows_hit
FROM STG.MEMBER_STG s, LATERAL FLATTEN(s.dq_errors) e WHERE batch_id = $batch_id GROUP BY 1 ORDER BY 2 DESC;
-- ...and the warnings
SELECT w.value::STRING AS warning, COUNT(*) AS rows_hit
FROM STG.MEMBER_STG s, LATERAL FLATTEN(s.dq_warnings) w WHERE batch_id = $batch_id GROUP BY 1 ORDER BY 2 DESC;
