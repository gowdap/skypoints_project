# SkyPoints – Data Engineer Assessment (Snowflake SQL + Python reference)

| Deliverable | File |
|---|---|
| 1. DDL: raw, staging, country tables | `sql/01_ddl.sql` |
| 2. Staging load + Age + Stale_Member (>90 days) | `sql/02_load_raw_and_staging.sql` |
| 3. Country split, "latest record wins", member moves | `sql/03_country_split.sql` |
| 4. JSON flatten + join back to members | `sql/04_redemptions_json.sql` |
| 5. Validations (row-level + batch-level + gate) | `sql/02_...` (row rules), `sql/05_validations.sql` |
| Scale / orchestration | `sql/06_orchestration.sql` |
| Testable reference implementation | `skypoints/pipeline.py`, `tests/`, `run_demo.py` |

Run locally: `pip install pandas pytest && pytest -q && python run_demo.py`  (31 tests).

## Architecture
`files -> RAW (all VARCHAR, + file/row metadata) -> STG (typed, derived, dq_errors/dq_warnings) -> CORE.TABLE_<COUNTRY>`; redemptions `JSON VARIANT -> LATERAL FLATTEN -> CORE.REDEMPTION_TXN`.
Bad mandatory data is **rejected with a reason**; bad optional data **loads as NULL with a warning**; nothing is silently dropped (raw = staged row count is checked).

## Problems found in the sample files (and what the code does)
| Issue | Handling |
|---|---|
| `########` in dates (Excel column overflow) | parsed as NULL, flagged |
| `NULL` as text, `2021-13-13` impossible date | NULL + warning (optional) / reject (mandatory enrollment date) |
| `3051985` – leading zero of DOB lost | left-pad to 8, warning `DOB_LEADING_ZERO_LOST` |
| USA `1052022` – Jan-05 or Oct-05? | ambiguous; first reading used, warning `AMBIGUOUS_COMPACT_DATE` – **ask source for delimiters** |
| Each country file has a different layout/date format | config table `DQ.SOURCE_DATE_FORMAT` / `LAYOUTS` |
| Staging sample: Ravi/Mateo/Nora/Jacob have **no Agent_Name** so columns shift left | raw field count must be 10, else `FIELD_COUNT_MISMATCH` reject |
| Country spellings: `AU`/`AUS`, `PHIL`; `CA` is both a US state and Canada's code | `DQ.COUNTRY_MAP`; unmapped -> reject |
| Same DOB `03051985` on every row | placeholder-value check |
| Staging header says `County`, spec says Country; Post Code in spec but not in feed | normalised; post code kept VARCHAR |
| **AUS, IND, USA sample files all use member IDs 1,2,3** | member_id is not unique across sources -> `MEMBER_ID_COLLISION` quarantine (otherwise latest-wins overwrites one person with another) |
| Spec marks *Member Name* as the key column | I treat **Member_Id** as the key (names aren't unique); flag to confirm with the business |

## Assumptions (please confirm)
1. Main-file DOB is `MMDDYYYY`; IND files are day-first; USA compact dates are month-first.
2. Age and Stale are computed against the **feed date**, not today, so re-runs are reproducible. Stale = more than 90 days (exactly 90 is not stale). A member who never flew is stale.
3. "Latest wins" = newest `file_date`, then highest row number. A late-arriving older file never overwrites newer data.
4. A member exists in exactly one country table; a country change deletes from the old table.
5. Transaction status can change (PENDING -> COMPLETED), so redemptions are upserted on `txn_id`.

## Scale notes
Set-based SQL only (no row loops); Snowpipe + stream + task chain; process only the batch delta; MERGE on a clustered `member_id`; `CORE.MEMBER_LOCATION` index avoids scanning all country tables to find movers; per-file idempotency from COPY history.
