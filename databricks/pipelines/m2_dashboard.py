"""
Dashboard chart data from the local Delta Gold tables (see dashboard_queries.py).

Usage (from the project root):  venv/bin/python pipelines/m2_dashboard.py --json
Prints one JSON line per chart.
"""

import json
import sys

from dashboard_queries import CHARTS, chart_meta
from lakehouse import GOLD_DIR, build_spark, json_rows, stop_spark


def main() -> None:
    spark = build_spark("RideSharingLakehouse-Dashboard")
    try:
        for table_dir in sorted(p for p in GOLD_DIR.iterdir() if p.is_dir() and (p / "_delta_log").exists()):
            spark.read.format("delta").load(str(table_dir)).createOrReplaceTempView(table_dir.name)
        for c in CHARTS:
            df = spark.sql(c["sql"].format(t=""))
            rows = [json.loads(r) for r in json_rows(df)]
            print(json.dumps(chart_meta(c, rows, "local")))
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    if "--json" not in sys.argv[1:]:
        print("Run with --json (the UI uses it).")
        sys.exit(1)
    main()
