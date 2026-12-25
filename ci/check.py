"""Compares what dbt built from ci/fixture.py with answers worked out by hand.

The dbt tests say the data is consistent. This says it is right.
"""
from __future__ import annotations

import sys
from decimal import Decimal as D

from pyspark.sql import SparkSession

spark = SparkSession.builder.enableHiveSupport().getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
failures = 0


def expect(name: str, sql: str, want: list[tuple]) -> None:
    global failures
    got = [tuple(r) for r in spark.sql(sql).collect()]
    ok = got == want
    failures += not ok
    print(f"{'ok  ' if ok else 'FAIL'} {name}" + ("" if ok else f": got {got}, expected {want}"))


expect("the latest publication wins",
       "select value_mwh, source_file from silver.production_hourly "
       "where area = 'SE1' and category = 'hydro' and ts = timestamp'2024-02-01 00:00:00'",
       [(D("2000"), "SE1_hydro.csv")])
expect("decimal comma is a decimal point, and kWh becomes MWh",
       "select distinct value_mwh from silver.production_hourly where category = 'wind'", [(D("500.0005"),)])
expect("the DST day has 24 hours",
       "select count(*) from silver.production_hourly "
       "where area = 'SE1' and category = 'hydro' and date = date'2024-03-31'", [(24,)])
expect("the Summa row is not an observation",
       "select max(value_mwh) from silver.production_hourly", [(D("2000"),)])
expect("only the incomplete month is excluded",
       "select distinct cast(month as string), hours_present, hours_expected from gold.excluded_months",
       [("2024-04-01", 240, 720)])
expect("monthly sums: leap February and March",
       "select cast(month as string), value_mwh from gold.production_monthly "
       "where source = 'mimer' and area = 'SE1' and category = 'hydro' order by month",
       [("2024-02-01", D("1392000")), ("2024-03-01", D("1488000"))])
expect("a category that does not apply is not a zero",
       "select count(*) from gold.production_monthly where category = 'nuclear'", [(0,)])
expect("the reconciliation: agree, rounding, and a real difference",
       "select category, cast(month as string), cast(diff_mwh as double), cast(diff_pct as double), within_rounding "
       "from gold.source_reconciliation order by category, month",
       [("hydro", "2024-02-01", 0.0, 0.0, True), ("hydro", "2024-03-01", -1000.0, -0.07, False),
        ("solar", "2024-02-01", -34800.0, -50.0, False), ("wind", "2024-02-01", 0.348, 0.0, True)])
expect("the daily profile keeps solar to daylight",
       "select count(*) from gold.hourly_profile where category = 'solar' and max_mwh > 0 "
       "and hour_of_day not between 6 and 17", [(0,)])

spark.stop()
print(f"\n{failures} failed" if failures else "\nEverything matches the answers")
sys.exit(1 if failures else 0)
