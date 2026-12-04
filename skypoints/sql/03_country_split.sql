-- =====================================================================
-- 03_country_split.sql   (Deliverable 3: per-country split, "latest record wins")
-- Rules
--  1. Within a batch, per member_id keep the newest row: file_date DESC, file_row_number DESC.
--  2. Against history: an incoming row only applies if it is not older than what we already hold
--     (late/re-delivered old files can never overwrite newer data).
--  3. If the winning row's country differs from where the member currently lives, DELETE from the old
--     country table and INSERT into the new one -- a member exists in exactly ONE country table.
--  4. Idempotent: re-running a batch changes nothing (MERGE on member_id + watermark).
-- =====================================================================
USE DATABASE SKYPOINTS;

CREATE OR REPLACE PROCEDURE CORE.SP_LOAD_COUNTRY_TABLES(P_BATCH_ID VARCHAR)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
DECLARE
  c_new  CURSOR FOR SELECT DISTINCT target_table FROM CORE.TMP_LATEST;
  c_old  CURSOR FOR SELECT DISTINCT old_table    FROM CORE.TMP_MOVES;
  v_tbl  VARCHAR;
  v_moved NUMBER DEFAULT 0;
BEGIN
  -- (1) latest row per member in this batch; valid rows only
  CREATE OR REPLACE TEMPORARY TABLE CORE.TMP_LATEST AS
  SELECT * FROM STG.MEMBER_STG
  WHERE batch_id = :P_BATCH_ID AND is_valid
    AND member_id NOT IN (   -- quarantine key collisions: one member_id, different people
      SELECT member_id FROM STG.MEMBER_STG WHERE batch_id = :P_BATCH_ID AND is_valid
      GROUP BY member_id HAVING COUNT(DISTINCT LOWER(TRIM(member_name))) > 1)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY member_id ORDER BY file_date DESC, file_row_number DESC) = 1;

  -- (2) members whose latest row is newer than what we hold AND whose country changed
  CREATE OR REPLACE TEMPORARY TABLE CORE.TMP_MOVES AS
  SELECT l.member_id, loc.target_table AS old_table, l.target_table AS new_table
  FROM CORE.TMP_LATEST l JOIN CORE.MEMBER_LOCATION loc USING (member_id)
  WHERE loc.target_table <> l.target_table
    AND (l.file_date, l.file_row_number) >= (loc.source_file_date, loc.source_file_row);
  SELECT COUNT(*) INTO :v_moved FROM CORE.TMP_MOVES;

  -- (3) remove movers from the country they left
  FOR r IN c_old DO
    v_tbl := r.old_table;
    EXECUTE IMMEDIATE 'DELETE FROM CORE.' || :v_tbl || ' WHERE member_id IN (SELECT member_id FROM CORE.TMP_MOVES WHERE old_table = ''' || :v_tbl || ''')';
  END FOR;

  -- (4) upsert into each target country (dynamic: new countries need only a COUNTRY_MAP row + LIKE table)
  FOR r IN c_new DO
    v_tbl := r.target_table;
    EXECUTE IMMEDIATE 'CREATE TABLE IF NOT EXISTS CORE.' || :v_tbl || ' LIKE CORE.MEMBER_TEMPLATE';
    EXECUTE IMMEDIATE
      'MERGE INTO CORE.' || :v_tbl || ' t USING (SELECT * FROM CORE.TMP_LATEST WHERE target_table = ''' || :v_tbl || ''') s
         ON t.member_id = s.member_id
       WHEN MATCHED AND (s.file_date, s.file_row_number) >= (t.source_file_date, t.source_file_row) THEN UPDATE SET
         member_name=s.member_name, enrollment_date=s.enrollment_date, last_flight_date=s.last_flight_date,
         tier_code=s.tier_code, agent_name=s.agent_name, state=s.state, iso_country=s.iso_country, post_code=s.post_code,
         dob=s.dob, age=s.age, is_active=s.is_active, stale_member=s.stale_member, member_type=s.member_type,
         source_file_date=s.file_date, source_file_row=s.file_row_number, updated_ts=CURRENT_TIMESTAMP()
       WHEN NOT MATCHED THEN INSERT
         (member_id,member_name,enrollment_date,last_flight_date,tier_code,agent_name,state,iso_country,post_code,dob,age,
          is_active,stale_member,member_type,source_file_date,source_file_row)
         VALUES (s.member_id,s.member_name,s.enrollment_date,s.last_flight_date,s.tier_code,s.agent_name,s.state,s.iso_country,
          s.post_code,s.dob,s.age,s.is_active,s.stale_member,s.member_type,s.file_date,s.file_row_number)';
  END FOR;

  -- (5) keep the location index in sync
  MERGE INTO CORE.MEMBER_LOCATION loc USING CORE.TMP_LATEST l ON loc.member_id = l.member_id
  WHEN MATCHED AND (l.file_date, l.file_row_number) >= (loc.source_file_date, loc.source_file_row) THEN
       UPDATE SET target_table = l.target_table, source_file_date = l.file_date, source_file_row = l.file_row_number
  WHEN NOT MATCHED THEN INSERT VALUES (l.member_id, l.target_table, l.file_date, l.file_row_number);

  RETURN 'batch ' || :P_BATCH_ID || ' done; members moved between countries: ' || :v_moved;
END;
$$;

CALL CORE.SP_LOAD_COUNTRY_TABLES($batch_id);
