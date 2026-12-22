"""
Answer Q1-Q6 from BigQuery instead of the local Delta Gold layer.

Reads the views gold.q1_revenue ... gold.q6_payment_mix (created by bigquery/04_questions.sql) with the
`bq` command-line tool, so it uses the same sign-in as `gcloud init` (no extra Python packages). It prints
the same one-JSON-line-per-question format as m2_answer_questions.py, so the UI shows both sources alike.

Usage (from the project root):
    venv/bin/python pipelines/bq_answer_questions.py --json

Environment:
    BQ_BIN        path of the bq tool                 (default: bq)
    BQ_PROJECT    project id                          (default: the gcloud default project)
    BQ_LOCATION   dataset location                    (default: US)
    BQ_DATASET    dataset holding the q1..q6 views    (default: gold)
    LAKEHOUSE_ANSWER_ROWS   rows returned per table   (default: 500)
"""

import json
import os
import subprocess
import sys

# QUESTIONS (titles, notes, grouping and the per-column "how it is calculated" notes) is shared with the
# local version, so both sources describe every column identically.
from m2_answer_questions import QUESTIONS, ROW_LIMIT

BQ_BIN = os.environ.get("BQ_BIN", "bq")
BQ_PROJECT = os.environ.get("BQ_PROJECT", "")
BQ_LOCATION = os.environ.get("BQ_LOCATION", "US")
BQ_DATASET = os.environ.get("BQ_DATASET", "gold")

VIEWS = {
    "Q1": "q1_revenue",
    "Q2": "q2_demand_supply",
    "Q3": "q3_vehicle_utilisation",
    "Q4": "q4_waiting_times",
    "Q5": "q5_unmet_requests",
    "Q6": "q6_payment_mix",
}
# Order of the rows for questions that are not split into groups (the views themselves are unordered).
UNGROUPED_ORDER = {
    "Q2": "demand_requests DESC",
    "Q4": "service_key",
    "Q5": "service_key",
    "Q6": "service_key, trips DESC",
}


def bq(args: list[str], sql: str | None = None) -> str:
    cmd = [BQ_BIN, f"--location={BQ_LOCATION}"]
    if BQ_PROJECT:
        cmd.append(f"--project_id={BQ_PROJECT}")
    cmd += args
    try:
        proc = subprocess.run(cmd, input=sql, capture_output=True, text=True)
    except FileNotFoundError:
        raise RuntimeError(
            f"The BigQuery command-line tool '{BQ_BIN}' was not found. Install the Google Cloud CLI, run "
            "'gcloud init', or set BQ_BIN to the full path of bq."
        )
    if proc.returncode != 0:
        # the bq tool prints a harmless Python warning on stderr; show only the real error lines
        err = "\n".join(
            l for l in (proc.stdout + "\n" + proc.stderr).splitlines()
            if l.strip() and "RequestsDependencyWarning" not in l and "warnings.warn" not in l
        )
        raise RuntimeError(f"BigQuery request failed:\n{err[-1500:]}")
    return proc.stdout


def table_ref(view: str) -> str:
    return f"`{BQ_PROJECT}.{BQ_DATASET}.{view}`" if BQ_PROJECT else f"`{BQ_DATASET}.{view}`"


def column_types(view: str) -> dict[str, str]:
    ref = f"{BQ_PROJECT}:{BQ_DATASET}.{view}" if BQ_PROJECT else f"{BQ_DATASET}.{view}"
    schema = json.loads(bq(["show", "--schema", "--format=json", ref]))
    return {f["name"]: f["type"].upper() for f in schema}


def convert(value, bq_type: str):
    """bq --format=json returns every value as text; restore numbers and booleans."""
    if value is None:
        return None
    try:
        if bq_type in ("INTEGER", "INT64"):
            return int(value)
        if bq_type in ("FLOAT", "FLOAT64", "NUMERIC", "BIGNUMERIC"):
            return float(value)
        if bq_type in ("BOOLEAN", "BOOL"):
            return str(value).lower() == "true"
    except ValueError:
        return value
    return value


def run_question(q: dict) -> tuple[list[dict], list[str], dict[str, int]]:
    view = VIEWS[q["id"]]
    ref = table_ref(view)
    group = q.get("group_by")
    if group:
        sql = f"""
        SELECT * FROM (
          SELECT *, COUNT(*) OVER (PARTITION BY {group}) AS _total,
                 ROW_NUMBER() OVER (PARTITION BY {group} ORDER BY {q['group_order']}) AS _rn
          FROM {ref}
        ) WHERE _rn <= {ROW_LIMIT} ORDER BY _rn"""
    else:
        order = UNGROUPED_ORDER.get(q["id"])
        sql = f"""
        SELECT *, COUNT(*) OVER () AS _total FROM {ref}
        {f'ORDER BY {order}' if order else ''} LIMIT {ROW_LIMIT}"""

    out = bq(["query", "--nouse_legacy_sql", "--quiet", "--format=json", f"--max_rows={ROW_LIMIT * 20}"], sql)
    raw = json.loads(out) if out.strip() else []
    types = column_types(view)
    columns = list(types)
    rows, totals = [], {}
    for r in raw:
        total = int(r.pop("_total"))
        r.pop("_rn", None)
        key = str(r[group]) if group else "all"
        totals[key] = total
        rows.append({c: convert(r.get(c), types[c]) for c in columns})
    if not group and not rows:
        totals["all"] = 0
    return rows, columns, totals


def main() -> None:
    if "--json" not in sys.argv[1:]:
        print("Run with --json (the UI uses it).")
        sys.exit(1)
    for q in QUESTIONS:
        rows, columns, totals = run_question(q)
        docs = [{"column": c, "kind": k, "how": h} for c, k, h in q["docs"]]
        if [d["column"] for d in docs] != columns:
            raise RuntimeError(
                f"{q['id']}: the column notes do not match the BigQuery view columns: {columns}"
            )
        print(json.dumps({
            "id": q["id"], "tab": q["tab"], "title": q["title"], "note": q["note"],
            "group_by": q.get("group_by"), "group_labels": q.get("group_labels", {}),
            "row_limit": ROW_LIMIT, "totals": totals,
            "columns": columns, "docs": docs, "rows": rows,
            "source": "bigquery",
        }))


if __name__ == "__main__":
    main()
