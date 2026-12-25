"""Builds small synthetic bronze tables for running the dbt models in local Spark.

    python ci/fixture.py                # correct data
    python ci/fixture.py --broken       # wind delivered under the name solar

Same columns and same quirks as the real tables: everything as text, decimal
comma, a Summa row per file, republished hours, an incomplete month and a
category that only one source has. All values are made up, and simple enough
to add up by hand. ci/check.py holds the answers.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta

from pyspark.sql import SparkSession

# kWh per hour. Solar only produces between 06 and 17.
KWH = {"hydro": "2000000", "wind": "500000,5", "solar": "100000", "unspecified": "1000"}
AREAS = ["SE1", "SE3"]
# March contains the DST day, which has 24 hours in the source. February
# 2024 has 29 days. April stops after ten days and must be excluded.
START, END = datetime(2024, 2, 1), datetime(2024, 4, 11)


def kwh(kind: str, hour: int, broken: bool) -> str:
    if kind == "solar" and not broken:
        return KWH["solar"] if 6 <= hour <= 17 else "0"
    return KWH["wind" if kind == "solar" else kind]


def mimer_rows(broken: bool) -> list[tuple]:
    rows = []
    for area in AREAS:
        for kind in KWH:
            file = f"{area}_{kind}.csv"
            ts = START
            while ts < END:
                rows.append((ts.strftime("%Y-%m-%d %H:%M"), kwh(kind, ts.hour, broken),
                             "2024-04-12 08:00", area, kind, file))
                ts += timedelta(hours=1)
            rows.append(("Summa", "999999999", "2024-04-12 08:00", area, kind, file))
    # An older version of one hour. The later publication must win.
    rows.append(("2024-02-01 00:00", "1", "2024-02-02 08:00", "SE1", "hydro", "SE1_hydro_old.csv"))
    return rows


# GWh in the source, MWh in silver. February has 696 hours, March 744.
SCB = [
    ("SE1", "hydro", "2024-02-01", 1392000.0, "reported"),
    ("SE1", "hydro", "2024-03-01", 1489000.0, "reported"),      # 1 000 above Mimer
    ("SE1", "wind", "2024-02-01", 348000.0, "reported"),        # 0.348 below: rounding
    ("SE1", "solar", "2024-02-01", 69600.0, "reported"),        # twice Mimer
    ("SE1", "nuclear", "2024-02-01", 0.0, "not_applicable"),    # no plant, not a zero
]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--broken", action="store_true")
    broken = ap.parse_args().broken

    spark = SparkSession.builder.enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    for schema in ("bronze", "silver", "gold"):
        spark.sql(f"create database if not exists {schema}")

    columns = ["period_raw", "settled_kwh_raw", "published_at_raw", "area", "production_type", "_source_file"]
    spark.createDataFrame(mimer_rows(broken), columns) \
        .write.mode("overwrite").saveAsTable("bronze.mimer_production")
    spark.createDataFrame(SCB, ["area", "category", "month", "value_mwh", "availability"]) \
        .selectExpr("area", "category", "cast(month as date) as month", "'production' as measure",
                    "cast(value_mwh as decimal(20, 3)) as value_mwh", "availability") \
        .write.mode("overwrite").saveAsTable("silver.production_monthly")
    spark.stop()


if __name__ == "__main__":
    main()
