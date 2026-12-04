from datetime import date
import pandas as pd, pytest
from skypoints.pipeline import *

D = date(2024, 1, 15)

# ---------- dates ----------
@pytest.mark.parametrize("raw,fmt,exp,issue", [
    ("20101012", "%Y%m%d", date(2010,10,12), None),
    ("2022-05-11", "%Y-%m-%d", date(2022,5,11), None),
    ("2021-13-13", "%Y-%m-%d", None, "INVALID_DATE"),          # AUS sample
    ("########", "%Y-%m-%d", None, "EXCEL_OVERFLOW"),           # Excel overflow
    ("NULL", "%Y-%m-%d", None, "MISSING"),
    ("03051985", "MDY_COMPACT", date(1985,3,5), None),
    ("3051985", "MDY_COMPACT", date(1985,3,5), None),           # staging lost the leading zero
    ("6152022", "MDY_COMPACT", date(2022,6,15), None),
    ("12282021", "MDY_COMPACT", date(2021,12,28), None),
    ("1052022", "MDY_COMPACT", date(2022,1,5), "AMBIGUOUS_COMPACT_DATE"),
    ("3/5/2022", "%d/%m/%Y", date(2022,5,3), None),
])
def test_parse_date(raw, fmt, exp, issue):
    assert parse_date(raw, fmt) == (exp, issue)

def test_age_birthday_boundaries():
    assert age_on(date(1985,3,5), date(2024,3,4)) == 38
    assert age_on(date(1985,3,5), date(2024,3,5)) == 39
    assert age_on(date(2000,2,29), date(2023,2,28)) == 22

# ---------- derived columns ----------
def _one(**kw):
    base = dict(member_name="A", member_id="1", enrollment_date="20100101", last_flight_date="20231001", tier_code="GLD",
                agent_name="S", state="CA", country="USA", dob="03051985", is_active="A",
                field_count=10, file_row_number=2, source_system="MAIN", file_date=D)
    base.update(kw); return transform(pd.DataFrame([base])).iloc[0]

def test_stale_boundary_is_strictly_greater_than_90():
    assert not _one(last_flight_date="20231017").stale_member   # exactly 90 days
    assert _one(last_flight_date="20231016").stale_member       # 91 days
def test_never_flown_is_stale_assumption():
    assert _one(last_flight_date="").stale_member
def test_age_derived():
    assert _one().age == 38

# ---------- file reading + validations ----------
def test_main_file_sample_splits_to_five_countries():
    stg = transform(read_main_file("sample_data/members_20240115.txt", D))
    assert len(stg) == 5 and stg.is_valid.all()
    assert set(stg.target_table) == {"TABLE_USA","TABLE_INDIA","TABLE_PHILIPPINES","TABLE_CANADA","TABLE_AUSTRALIA"}

def test_shifted_column_row_is_rejected():
    r = _one(field_count=9)                                      # Agent_Name missing, everything shifts
    assert "FIELD_COUNT_MISMATCH" in r.dq_errors and not r.is_valid
def test_mandatory_fields():
    r = _one(member_id="", member_name="", enrollment_date="")
    assert {"MEMBER_ID_MISSING","MEMBER_NAME_MISSING","ENROLLMENT_DATE_MISSING_OR_INVALID"} <= set(r.dq_errors)
def test_bad_optional_dates_load_with_warning():
    r = _one(dob="99999999", last_flight_date="20090101")
    assert r.is_valid and r.dob is None
    assert {"DOB_INVALID_OR_IMPOSSIBLE","FLIGHT_BEFORE_ENROLLMENT"} <= set(r.dq_warnings)
def test_unknown_country_and_tier():
    r = _one(country="ZZZ", tier_code="XXX")
    assert "COUNTRY_UNMAPPED" in r.dq_errors and "TIER_UNKNOWN" in r.dq_warnings
def test_country_files_aus_ind_usa():
    for s, n_valid in (("AUS", 3), ("IND", 2), ("USA", 3)):
        stg = transform(read_country_file(f"sample_data/{s}.csv", s, D))
        assert stg.is_valid.sum() == n_valid, s
    ind = transform(read_country_file("sample_data/IND.csv", "IND", D))
    assert ind.loc[ind.member_id == "3", "dq_errors"].iloc[0] == ["ENROLLMENT_DATE_MISSING_OR_INVALID"]   # '########'
    aus = transform(read_country_file("sample_data/AUS.csv", "AUS", D))
    assert "DOB_INVALID_OR_IMPOSSIBLE" in aus.loc[aus.member_id == "2", "dq_warnings"].iloc[0]            # 2021-13-13

def test_key_uniqueness_report():
    df = pd.concat([_one().to_frame().T, _one(file_row_number=3).to_frame().T], ignore_index=True)
    assert len(uniqueness_report(df)) == 2

# ---------- latest wins ----------
def _batch(rows):
    return transform(pd.DataFrame(rows))
def _row(mid, country, fd, row=2, name="X"):
    return dict(member_name=name, member_id=mid, enrollment_date="20100101", last_flight_date="20231001", tier_code="GLD",
                agent_name="S", state="", country=country, dob="03051985", is_active="A", field_count=10,
                file_row_number=row, source_system="MAIN", file_date=fd)

def test_latest_row_in_batch_wins():
    stg = _batch([_row("1","IND",D,2,"Old"), _row("1","USA",D,5,"New")])
    t = apply_batch({}, stg)
    assert list(t) == ["TABLE_USA"] and t["TABLE_USA"].member_name.iloc[0] == "New"

def test_member_moves_country_across_batches():
    t = apply_batch({}, _batch([_row("1","IND",date(2024,1,1))]))
    t = apply_batch(t, _batch([_row("1","USA",date(2024,1,2))]))
    assert len(t["TABLE_INDIA"]) == 0 and len(t["TABLE_USA"]) == 1

def test_late_old_file_does_not_overwrite_newer():
    t = apply_batch({}, _batch([_row("1","USA",date(2024,1,5))]))
    t = apply_batch(t, _batch([_row("1","IND",date(2024,1,1))]))      # older file arrives late
    assert len(t["TABLE_USA"]) == 1 and len(t.get("TABLE_INDIA", [])) == 0

def test_rerun_is_idempotent():
    b = _batch([_row("1","IND",D), _row("2","USA",D,3)])
    t1 = apply_batch({}, b); t2 = apply_batch(t1, b)
    assert {k: len(v) for k, v in t2.items()} == {"TABLE_INDIA": 1, "TABLE_USA": 1}

# ---------- JSON ----------
FEED = {"member_id":"223457","feed_date":"20240115","redemptions":[
  {"txn_id":"RX10091","txn_date":"20240110","partner":"AeroLink","miles_redeemed":12000,"status":"COMPLETED"},
  {"txn_id":"RX10092","txn_date":"20240113","partner":"SkyPoints","miles_redeemed":5000,"status":"PENDING"}]}

def test_flatten_one_row_per_txn():
    g, b = flatten_redemptions(FEED)
    assert len(g) == 2 and b.empty and set(g.txn_id) == {"RX10091","RX10092"}
def test_flatten_rejects_bad_txn_and_dedupes():
    bad = {"member_id":"1","feed_date":"20240115","redemptions":[
        {"txn_id":"T1","txn_date":"20240110","partner":"P","miles_redeemed":-5,"status":"COMPLETED"},
        {"txn_id":"T2","txn_date":"20240110","partner":"P","miles_redeemed":5,"status":"PENDING"}]}
    later = {"member_id":"1","feed_date":"20240116","redemptions":[
        {"txn_id":"T2","txn_date":"20240110","partner":"P","miles_redeemed":5,"status":"COMPLETED"}]}
    g, b = flatten_redemptions([bad, later])
    assert list(b.txn_id) == ["T1"] and len(g) == 1 and g.status.iloc[0] == "COMPLETED"
def test_join_back_keeps_orphans():
    t = apply_batch({}, _batch([_row("223457","USA",D)]))
    g, _ = flatten_redemptions([FEED, {**FEED, "member_id":"999", "redemptions":[{**FEED["redemptions"][0], "txn_id":"Z1"}]}])
    j = join_redemptions(g, t)
    assert j.loc[j.member_id=="223457","is_orphan"].eq(False).all() and j.loc[j.member_id=="999","is_orphan"].all()

def test_id_collision_across_sources_is_quarantined_not_overwritten():
    frames = [read_country_file(f"sample_data/{x}.csv", x, D) for x in ("AUS", "USA")]    # both use ids 1,2,3
    stg = quarantine_id_collisions(transform(pd.concat(frames, ignore_index=True)))
    assert not stg[stg.member_id.isin(["1", "2", "3"])].is_valid.any()
    assert all("MEMBER_ID_COLLISION" in e for e in stg[stg.member_id.isin(["1","2","3"])].dq_errors)

def test_same_person_moving_country_is_not_a_collision():
    stg = quarantine_id_collisions(_batch([_row("1","IND",D,2,"Ravi"), _row("1","USA",D,5,"Ravi")]))
    assert stg.is_valid.all()
