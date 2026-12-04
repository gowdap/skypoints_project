"""SkyPoints reference pipeline (pure Python/pandas) - mirrors the Snowflake SQL so the logic is testable locally."""
from __future__ import annotations
import csv, json
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Optional
import pandas as pd

TIERS = {"PLT", "GLD", "SLV"}
COUNTRY_MAP = {  # raw spelling -> (ISO, target table)
    "USA": ("US", "TABLE_USA"), "US": ("US", "TABLE_USA"),
    "IND": ("IN", "TABLE_INDIA"), "IN": ("IN", "TABLE_INDIA"),
    "PHIL": ("PH", "TABLE_PHILIPPINES"), "PH": ("PH", "TABLE_PHILIPPINES"),
    "CAN": ("CA", "TABLE_CANADA"), "CA": ("CA", "TABLE_CANADA"),
    "AU": ("AU", "TABLE_AUSTRALIA"), "AUS": ("AU", "TABLE_AUSTRALIA"),
}
MAIN_FIELDS = ["member_name", "member_id", "enrollment_date", "last_flight_date", "tier_code",
               "agent_name", "state", "country", "dob", "is_active"]
STALE_DAYS = 90


# ---------------------------------------------------------------- dates
def _compact_mdy(s: str) -> tuple[Optional[date], bool]:
    """MDY without separators: 03051985, 3051985 (lost zero), 6152022, 1052022. Returns (date, ambiguous)."""
    if not (s.isdigit() and 6 <= len(s) <= 8):
        return None, False
    year, md = s[-4:], s[:-4]
    cands = []
    if len(md) == 4: splits = [(md[:2], md[2:])]
    elif len(md) == 3: splits = [(md[:1], md[1:]), (md[:2], md[2:])]   # M+DD or MM+D
    else: splits = [(md[:1], md[1:])]
    for m, d in splits:
        try: cands.append(date(int(year), int(m), int(d)))
        except ValueError: pass
    return (cands[0] if cands else None), len(cands) > 1


def parse_date(raw, fmt: str) -> tuple[Optional[date], Optional[str]]:
    """Returns (date | None, issue | None). Never raises."""
    if raw is None: return None, "MISSING"
    s = str(raw).strip()
    if s == "" or s.upper() in {"NULL", "NA", "N/A", "NONE", "NAN"}: return None, "MISSING"
    if "#" in s: return None, "EXCEL_OVERFLOW"
    if fmt == "MDY_COMPACT":
        d, amb = _compact_mdy(s)
        return (d, "AMBIGUOUS_COMPACT_DATE" if amb else None) if d else (None, "INVALID_DATE")
    try: return datetime.strptime(s, fmt).date(), None
    except ValueError: return None, "INVALID_DATE"


def age_on(dob: date, as_of: date) -> int:
    return as_of.year - dob.year - ((as_of.month, as_of.day) < (dob.month, dob.day))


# ---------------------------------------------------------------- layouts
@dataclass(frozen=True)
class Layout:
    name: str
    country: Optional[str]
    columns: dict                      # source header -> canonical name
    fmts: dict = field(default_factory=dict)   # canonical date field -> format

LAYOUTS = {
    "AUS": Layout("AUS", "AU", {"Unique ID": "member_id", "Member Name": "member_name", "Tier": "tier_code", "Type": "member_type",
           "Date of Birth": "dob", "Date of Enrollment": "enrollment_date", "Date of Flight": "last_flight_date"},
           {"dob": "%Y-%m-%d", "enrollment_date": "%Y-%m-%d", "last_flight_date": "%Y-%m-%d"}),
    "IND": Layout("IND", "IN", {"ID": "member_id", "Name": "member_name", "DOB": "dob", "TierCode": "tier_code",
           "EnrollmentDate": "enrollment_date", "Individual or Corporate": "member_type", "Flight Date": "last_flight_date"},
           {"dob": "%d/%m/%Y", "enrollment_date": "%d/%m/%Y", "last_flight_date": "%d/%m/%Y"}),   # assumption: day-first
    "USA": Layout("USA", "US", {"ID": "member_id", "Name": "member_name", "TierCode": "tier_code",
           "EnrollmentDate": "enrollment_date", "FlightDate": "last_flight_date"},
           {"dob": "MDY_COMPACT", "enrollment_date": "MDY_COMPACT", "last_flight_date": "MDY_COMPACT"}),
    "MAIN": Layout("MAIN", None, {}, {"dob": "MDY_COMPACT", "enrollment_date": "%Y%m%d", "last_flight_date": "%Y%m%d"}),
}


# ---------------------------------------------------------------- readers
def read_main_file(path: str, file_date: date) -> pd.DataFrame:
    rows = []
    with open(path, encoding="utf-8") as fh:
        for n, line in enumerate(fh, 1):
            line = line.rstrip("\r\n")
            if not line.startswith("|D|"):          # skips |H| header and blank lines
                continue
            parts = line[1:].split("|")             # ['D', f1..fn]
            vals = parts[1:]
            rec = dict(zip(MAIN_FIELDS, vals)); rec.update(field_count=len(vals), file_row_number=n)
            rows.append(rec)
    df = pd.DataFrame(rows)
    df["source_system"], df["file_date"] = "MAIN", file_date
    return df


def read_country_file(path: str, source: str, file_date: date) -> pd.DataFrame:
    lay = LAYOUTS[source]
    with open(path, newline="", encoding="utf-8") as fh:
        recs = list(csv.DictReader(fh))
    df = pd.DataFrame([{lay.columns[k]: v for k, v in r.items() if k in lay.columns} for r in recs])
    df["country"], df["source_system"], df["file_date"] = lay.country, source, file_date
    df["file_row_number"] = range(2, len(df) + 2)
    df["field_count"] = len(lay.columns)
    return df


# ---------------------------------------------------------------- transform + validate
def transform(df: pd.DataFrame) -> pd.DataFrame:
    """Parse/clean, derive age + stale flag, attach dq_errors (blocking) and dq_warnings (non-blocking)."""
    out = []
    for r in df.to_dict("records"):
        lay = LAYOUTS[r["source_system"]]; as_of: date = r["file_date"]
        g = lambda k: (str(r.get(k)).strip() if r.get(k) not in (None, "") and not pd.isna(r.get(k)) else None)
        errs, warns = [], []
        enroll, ei = parse_date(g("enrollment_date"), lay.fmts.get("enrollment_date", "%Y%m%d"))
        flight, fi = parse_date(g("last_flight_date"), lay.fmts.get("last_flight_date", "%Y%m%d"))
        dob, di = parse_date(g("dob"), lay.fmts.get("dob", "MDY_COMPACT"))
        mid, name, tier = g("member_id"), g("member_name"), (g("tier_code") or "").upper() or None
        ctry = (g("country") or "").upper()
        iso, table = COUNTRY_MAP.get(ctry, (None, None))

        # mandatory / key / structure  -> reject
        if not mid: errs.append("MEMBER_ID_MISSING")
        elif len(mid) > 18: errs.append("MEMBER_ID_TOO_LONG")
        elif not mid.isalnum(): errs.append("MEMBER_ID_BAD_CHARS")
        if not name: errs.append("MEMBER_NAME_MISSING")
        elif len(name) > 255: errs.append("MEMBER_NAME_TOO_LONG")
        if enroll is None: errs.append("ENROLLMENT_DATE_MISSING_OR_INVALID")
        elif enroll > as_of: errs.append("ENROLLMENT_DATE_IN_FUTURE")
        if table is None: errs.append("COUNTRY_UNMAPPED")
        if r["source_system"] == "MAIN" and r.get("field_count") != len(MAIN_FIELDS): errs.append("FIELD_COUNT_MISMATCH")

        # optional fields -> warn + null out
        age = None
        if g("dob") and (dob is None or dob > as_of or age_on(dob, as_of) > 120):
            warns.append("DOB_INVALID_OR_IMPOSSIBLE"); dob = None
        if dob: age = age_on(dob, as_of)
        if g("last_flight_date") and flight is None: warns.append("FLIGHT_DATE_INVALID")
        if flight and enroll and flight < enroll: warns.append("FLIGHT_BEFORE_ENROLLMENT")
        if flight and flight > as_of: warns.append("FLIGHT_DATE_IN_FUTURE")
        if tier and tier not in TIERS: warns.append("TIER_UNKNOWN")
        if g("is_active") and g("is_active").upper() not in {"A", "I"}: warns.append("ACTIVE_FLAG_UNKNOWN")
        if "AMBIGUOUS_COMPACT_DATE" in (ei, fi, di): warns.append("AMBIGUOUS_COMPACT_DATE")
        if g("dob") and g("dob").isdigit() and len(g("dob")) == 7: warns.append("DOB_LEADING_ZERO_LOST")

        days = (as_of - flight).days if flight else None
        out.append(dict(
            member_id=mid, member_name=name, enrollment_date=enroll, last_flight_date=flight, tier_code=tier,
            agent_name=g("agent_name"), state=g("state"), iso_country=iso, target_table=table, dob=dob,
            is_active=(g("is_active") or None), age=age, days_since_flight=days,
            stale_member=True if days is None else days > STALE_DAYS,    # assumption: never flown => stale
            source_file_date=as_of, source_file_row=r["file_row_number"],
            dq_errors=errs, dq_warnings=warns, is_valid=not errs))
    return pd.DataFrame(out)


def uniqueness_report(stg: pd.DataFrame) -> pd.DataFrame:
    """Key-column uniqueness: member_ids appearing more than once among valid rows."""
    v = stg[stg.is_valid]
    d = v[v.duplicated("member_id", keep=False)]
    return d.sort_values(["member_id", "source_file_date", "source_file_row"])


def quarantine_id_collisions(stg: pd.DataFrame) -> pd.DataFrame:
    """Same member_id, different member_name inside one batch => two different people share a key
    (e.g. the AUS/IND/USA sample files all use ids 1,2,3). Quarantine ALL of them instead of letting
    'latest wins' silently overwrite one person with another."""
    stg = stg.copy()
    v = stg[stg.is_valid]
    names = v.assign(_n=v.member_name.str.lower().str.strip()).groupby("member_id")["_n"].nunique()
    bad = set(names[names > 1].index)
    for i in stg.index[stg.is_valid & stg.member_id.isin(bad)]:
        stg.at[i, "dq_errors"] = list(stg.at[i, "dq_errors"]) + ["MEMBER_ID_COLLISION"]
        stg.at[i, "is_valid"] = False
    return stg


# ---------------------------------------------------------------- latest wins + country split
def latest_per_member(stg: pd.DataFrame) -> pd.DataFrame:
    v = stg[stg.is_valid].sort_values(["source_file_date", "source_file_row"])
    return v.drop_duplicates("member_id", keep="last")


def apply_batch(tables: dict, stg: pd.DataFrame) -> dict:
    """Upsert a batch into {target_table: DataFrame}. A member lives in exactly one table; newest record wins,
    older/late files never overwrite newer data; a country change moves the row."""
    loc = {}   # member_id -> (table, watermark)
    for t, df in tables.items():
        for r in df.itertuples():
            loc[r.member_id] = (t, (r.source_file_date, r.source_file_row))
    for r in latest_per_member(stg).to_dict("records"):
        wm = (r["source_file_date"], r["source_file_row"])
        cur = loc.get(r["member_id"])
        if cur and wm < cur[1]:
            continue                                            # stale re-delivery: ignore
        if cur and cur[0] != r["target_table"]:                 # country moved: delete from old table
            old = tables[cur[0]]; tables[cur[0]] = old[old.member_id != r["member_id"]]
        t = r["target_table"]
        base = tables.get(t, pd.DataFrame(columns=stg.columns))
        base = base[base.member_id != r["member_id"]]
        tables[t] = pd.concat([base, pd.DataFrame([r])], ignore_index=True) if len(base) else pd.DataFrame([r])
        loc[r["member_id"]] = (t, wm)
    return tables


# ---------------------------------------------------------------- redemptions (JSON)
def flatten_redemptions(payload) -> tuple[pd.DataFrame, pd.DataFrame]:
    """payload: dict or list of dicts like the partner feed. Returns (good_txns, rejected_txns)."""
    if isinstance(payload, dict): payload = [payload]
    good, bad = [], []
    for rec in payload:
        feed_date, _ = parse_date(rec.get("feed_date"), "%Y%m%d")
        mid = str(rec.get("member_id") or "").strip()
        for t in rec.get("redemptions") or []:
            txn_date, _ = parse_date(t.get("txn_date"), "%Y%m%d")
            miles = t.get("miles_redeemed")
            status = str(t.get("status") or "").upper()
            errs = []
            if not t.get("txn_id"): errs.append("TXN_ID_MISSING")
            if not mid: errs.append("MEMBER_ID_MISSING")
            if txn_date is None: errs.append("TXN_DATE_INVALID")
            elif feed_date and txn_date > feed_date: errs.append("TXN_DATE_AFTER_FEED_DATE")
            if not isinstance(miles, (int, float)) or isinstance(miles, bool) or miles <= 0: errs.append("MILES_NOT_POSITIVE")
            if status not in {"COMPLETED", "PENDING", "CANCELLED", "REVERSED"}: errs.append("STATUS_UNKNOWN")
            if not t.get("partner"): errs.append("PARTNER_MISSING")
            row = dict(txn_id=t.get("txn_id"), member_id=mid, txn_date=txn_date, feed_date=feed_date,
                       partner=t.get("partner"), miles_redeemed=miles, status=status)
            (bad if errs else good).append({**row, "errors": errs} if errs else row)
    g = pd.DataFrame(good, columns=["txn_id", "member_id", "txn_date", "feed_date", "partner", "miles_redeemed", "status"])
    if len(g):  # txn_id uniqueness: newest feed wins (PENDING -> COMPLETED updates)
        g = g.sort_values("feed_date").drop_duplicates("txn_id", keep="last").reset_index(drop=True)
    return g, pd.DataFrame(bad)


def join_redemptions(txns: pd.DataFrame, tables: dict) -> pd.DataFrame:
    """LEFT join to the union of all country tables on member_id; orphans stay visible."""
    members = pd.concat(tables.values(), ignore_index=True)[["member_id", "member_name", "tier_code", "iso_country"]] if tables else \
        pd.DataFrame(columns=["member_id", "member_name", "tier_code", "iso_country"])
    j = txns.merge(members, on="member_id", how="left")
    j["is_orphan"] = j["member_name"].isna()
    return j
