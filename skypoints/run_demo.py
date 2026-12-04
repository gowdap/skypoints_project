"""python run_demo.py  -> runs every sample file through the pipeline and prints the results."""
import json
from datetime import date
import pandas as pd
from skypoints.pipeline import *

pd.set_option("display.width", 220); pd.set_option("display.max_columns", 30)
d = date(2024, 1, 15)
frames = [read_main_file("sample_data/members_20240115.txt", d)] + [read_country_file(f"sample_data/{s}.csv", s, d) for s in ("AUS", "IND", "USA")]
stg = quarantine_id_collisions(transform(pd.concat(frames, ignore_index=True)))
print("== STAGING (derived + DQ) ==");  print(stg[["member_id","member_name","iso_country","age","stale_member","is_valid","dq_errors","dq_warnings"]])
tables = apply_batch({}, stg)
for t, df in tables.items(): print(f"\n== {t} =="); print(df[["member_id","member_name","tier_code","enrollment_date","last_flight_date","age","stale_member"]])
good, bad = flatten_redemptions(json.load(open("sample_data/redemptions_20240115.json")))
print("\n== REDEMPTIONS (joined) =="); print(join_redemptions(good, tables))
print("\n== REJECTED TXNS =="); print(bad)
