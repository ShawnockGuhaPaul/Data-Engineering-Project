"""
Dashboard chart data from Databricks (see dashboard_queries.py): the same charts as m2_dashboard.py and
bq_dashboard.py, read from the Gold tables on the Databricks SQL warehouse.

Usage (from the project root):  venv/bin/python pipelines/dbx_dashboard.py --json
Environment: DATABRICKS_HOST, DATABRICKS_TOKEN (see dbx_sql.py).
"""

import json
import sys
from concurrent.futures import ThreadPoolExecutor

from dashboard_queries import CHARTS, chart_meta
from dbx_sql import query, warehouse_id


def one(chart: dict) -> dict:
    _, rows = query(chart["sql"].format(t=""))  # tables resolve in workspace.lakehouse
    return chart_meta(chart, rows, "databricks")


def main() -> None:
    warehouse_id()  # resolve once, before the threads
    with ThreadPoolExecutor(max_workers=4) as pool:
        for meta in pool.map(one, CHARTS):  # keeps the chart order
            print(json.dumps(meta, default=str))


if __name__ == "__main__":
    if "--json" not in sys.argv[1:]:
        print("Run with --json (the UI uses it).")
        sys.exit(1)
    main()
