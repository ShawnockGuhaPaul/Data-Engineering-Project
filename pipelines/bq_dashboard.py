"""
Dashboard chart data from BigQuery (see dashboard_queries.py): the same charts as m2_dashboard.py, read from
the gold dataset with the `bq` tool.

Usage (from the project root):  venv/bin/python pipelines/bq_dashboard.py --json
Environment: BQ_BIN, BQ_PROJECT, BQ_LOCATION, BQ_DATASET (see bq_answer_questions.py).
"""

import json
import sys

from bq_answer_questions import BQ_DATASET, bq
from dashboard_queries import CHARTS, chart_meta


def main() -> None:
    for c in CHARTS:
        sql = c["sql"].format(t=f"{BQ_DATASET}.")  # e.g. gold.agg_zone_hour
        out = bq(["query", "--nouse_legacy_sql", "--quiet", "--format=json", "--max_rows=1000"], sql)
        raw = json.loads(out) if out.strip() else []
        nums = set(c.get("num", []))
        # bq prints every value as text; restore the numbers
        rows = [{k: (float(v) if v is not None and k in nums else v) for k, v in r.items()} for r in raw]
        print(json.dumps(chart_meta(c, rows, "bigquery")))


if __name__ == "__main__":
    if "--json" not in sys.argv[1:]:
        print("Run with --json (the UI uses it).")
        sys.exit(1)
    main()
