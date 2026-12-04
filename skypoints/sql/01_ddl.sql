-- =====================================================================
-- 01_ddl.sql  |  SkyPoints loyalty pipeline  |  Snowflake
-- Layers:  RAW (as-received, all strings)  ->  STG (typed, derived, DQ-flagged)
--          ->  CORE (one table per country + redemption facts)  |  DQ (config + audit)
-- =====================================================================
CREATE DATABASE IF NOT EXISTS SKYPOINTS;
USE DATABASE SKYPOINTS;
CREATE SCHEMA IF NOT EXISTS RAW;
CREATE SCHEMA IF NOT EXISTS STG;
CREATE SCHEMA IF NOT EXISTS CORE;
CREATE SCHEMA IF NOT EXISTS DQ;

-- ---------- Config / reference ----------
CREATE OR REPLACE TABLE DQ.COUNTRY_MAP (          -- many raw spellings -> one ISO code -> one target table
  raw_country   VARCHAR(10) NOT NULL,
  iso_country   CHAR(2)     NOT NULL,
  target_table  VARCHAR(60) NOT NULL              -- e.g. TABLE_INDIA
);
INSERT INTO DQ.COUNTRY_MAP VALUES
 ('USA','US','TABLE_USA'),('US','US','TABLE_USA'),
 ('IND','IN','TABLE_INDIA'),('IN','IN','TABLE_INDIA'),
 ('PHIL','PH','TABLE_PHILIPPINES'),('PH','PH','TABLE_PHILIPPINES'),
 ('CAN','CA','TABLE_CANADA'),('CA','CA','TABLE_CANADA'),   -- NB: 'CA' alone is also a US state in the sample!
 ('AU','AU','TABLE_AUSTRALIA'),('AUS','AU','TABLE_AUSTRALIA');

CREATE OR REPLACE TABLE DQ.TIER_REF (tier_code CHAR(5) PRIMARY KEY);
INSERT INTO DQ.TIER_REF VALUES ('PLT'),('GLD'),('SLV');

-- Each source layout sends dates differently; parsing is driven by this table, not by guesswork
CREATE OR REPLACE TABLE DQ.SOURCE_DATE_FORMAT (
  source_system VARCHAR(10), enroll_fmt VARCHAR(20), flight_fmt VARCHAR(20), dob_fmt VARCHAR(20), default_country VARCHAR(10));
INSERT INTO DQ.SOURCE_DATE_FORMAT VALUES
 ('MAIN','YYYYMMDD'   ,'YYYYMMDD'   ,'MDY_COMPACT',NULL),   -- pipe file: DOB is MMDDYYYY (assumption)
 ('AUS' ,'YYYY-MM-DD' ,'YYYY-MM-DD' ,'YYYY-MM-DD' ,'AU'),
 ('IND' ,'DD/MM/YYYY' ,'DD/MM/YYYY' ,'DD/MM/YYYY' ,'IN'),   -- assumption: Indian feed is day-first
 ('USA' ,'MDY_COMPACT','MDY_COMPACT','MDY_COMPACT','US');

-- ---------- RAW / landing: everything VARCHAR so a bad value never fails the load ----------
CREATE OR REPLACE TABLE RAW.MEMBER_FILE_RAW (
  batch_id           VARCHAR(40)   NOT NULL,
  source_system      VARCHAR(10)   NOT NULL,         -- MAIN | AUS | IND | USA
  file_name          VARCHAR(500)  NOT NULL,
  file_date          DATE          NOT NULL,         -- business date of the feed (from file name)
  file_row_number    NUMBER        NOT NULL,
  load_ts            TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
  field_count        NUMBER,                         -- detects shifted / missing columns
  member_name        VARCHAR, member_id VARCHAR, enrollment_date VARCHAR, last_flight_date VARCHAR,
  tier_code          VARCHAR, agent_name VARCHAR, state VARCHAR, country VARCHAR,
  post_code          VARCHAR, dob VARCHAR, is_active VARCHAR, member_type VARCHAR
) CLUSTER BY (file_date);

CREATE OR REPLACE TABLE RAW.REDEMPTION_FEED_RAW (
  batch_id VARCHAR(40), file_name VARCHAR(500), file_row_number NUMBER,
  load_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(), payload VARIANT
) CLUSTER BY (TO_DATE(load_ts));

-- ---------- STG: typed + derived + DQ flags ----------
CREATE OR REPLACE TABLE STG.MEMBER_STG (
  batch_id VARCHAR(40), source_system VARCHAR(10), file_name VARCHAR(500), file_date DATE, file_row_number NUMBER,
  member_id        VARCHAR(18),
  member_name      VARCHAR(255),
  enrollment_date  DATE,
  last_flight_date DATE,
  tier_code        CHAR(5),
  agent_name       VARCHAR(255),
  state            VARCHAR(5),
  raw_country      VARCHAR(10),
  iso_country      CHAR(2),
  target_table     VARCHAR(60),
  post_code        VARCHAR(5),               -- spec says INT; VARCHAR keeps leading zeros
  dob              DATE,
  is_active        CHAR(1),
  member_type      CHAR(1),                  -- I / C (IND feed only)
  age              NUMBER(3,0),              -- derived
  days_since_flight NUMBER,                  -- derived
  stale_member     BOOLEAN,                  -- derived: > 90 days since last flight
  dq_errors        ARRAY,                    -- blocking  -> row rejected
  dq_warnings      ARRAY,                    -- non-blocking -> row loaded, bad field nulled
  is_valid         BOOLEAN,
  stg_load_ts      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
) CLUSTER BY (file_date, member_id);

-- ---------- CORE: country targets (template + LIKE clones) ----------
CREATE OR REPLACE TABLE CORE.MEMBER_TEMPLATE (
  member_id        VARCHAR(18)  NOT NULL PRIMARY KEY,   -- NOTE: spec marks Member Name as key; see README
  member_name      VARCHAR(255) NOT NULL,
  enrollment_date  DATE         NOT NULL,
  last_flight_date DATE,
  tier_code        CHAR(5),
  agent_name       VARCHAR(255),
  state            VARCHAR(5),
  iso_country      CHAR(2),
  post_code        VARCHAR(5),
  dob              DATE,
  age              NUMBER(3,0),
  is_active        CHAR(1),
  stale_member     BOOLEAN,
  member_type      CHAR(1),
  source_file_date DATE         NOT NULL,                -- "latest record wins" watermark
  source_file_row  NUMBER       NOT NULL,
  updated_ts       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
) CLUSTER BY (member_id);

CREATE TABLE IF NOT EXISTS CORE.TABLE_USA         LIKE CORE.MEMBER_TEMPLATE;
CREATE TABLE IF NOT EXISTS CORE.TABLE_INDIA       LIKE CORE.MEMBER_TEMPLATE;
CREATE TABLE IF NOT EXISTS CORE.TABLE_PHILIPPINES LIKE CORE.MEMBER_TEMPLATE;
CREATE TABLE IF NOT EXISTS CORE.TABLE_CANADA      LIKE CORE.MEMBER_TEMPLATE;
CREATE TABLE IF NOT EXISTS CORE.TABLE_AUSTRALIA   LIKE CORE.MEMBER_TEMPLATE;

-- Where each member currently lives: lets us move a member between countries without scanning every table
CREATE OR REPLACE TABLE CORE.MEMBER_LOCATION (
  member_id VARCHAR(18) PRIMARY KEY, target_table VARCHAR(60), source_file_date DATE, source_file_row NUMBER);

-- Country-agnostic view (used for joins). Regenerate if a country table is added.
CREATE OR REPLACE VIEW CORE.V_MEMBER_ALL AS
  SELECT * FROM CORE.TABLE_USA         UNION ALL SELECT * FROM CORE.TABLE_INDIA
  UNION ALL SELECT * FROM CORE.TABLE_PHILIPPINES UNION ALL SELECT * FROM CORE.TABLE_CANADA
  UNION ALL SELECT * FROM CORE.TABLE_AUSTRALIA;

-- ---------- CORE: flattened redemptions ----------
CREATE OR REPLACE TABLE CORE.REDEMPTION_TXN (
  txn_id         VARCHAR(40) NOT NULL PRIMARY KEY,
  member_id      VARCHAR(18) NOT NULL,
  txn_date       DATE,
  feed_date      DATE,
  partner        VARCHAR(100),
  miles_redeemed NUMBER(12,0),
  status         VARCHAR(20),
  source_file    VARCHAR(500),
  updated_ts     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
) CLUSTER BY (txn_date);

CREATE OR REPLACE TABLE STG.REDEMPTION_REJECT (txn_id VARCHAR, member_id VARCHAR, errors ARRAY, payload VARIANT, batch_id VARCHAR, ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP());

-- ---------- DQ audit ----------
CREATE OR REPLACE TABLE DQ.DQ_RESULT (
  batch_id VARCHAR, check_name VARCHAR, severity VARCHAR, failed_rows NUMBER, total_rows NUMBER, run_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP());
