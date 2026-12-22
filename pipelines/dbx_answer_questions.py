"""
Answer Q1-Q6 from Databricks instead of the local Delta Gold layer.

Runs the same question SQL as m2_answer_questions.py on the SQL warehouse, against the Gold tables the Databricks
job registers (workspace.lakehouse.agg_*, dim_*), and prints the same one-JSON-line-per-question format, so the UI
shows all three sources alike.

Usage (from the project root):
    venv/bin/python pipelines/dbx_answer_questions.py --json
Environment: DATABRICKS_HOST, DATABRICKS_TOKEN (see dbx_sql.py); LAKEHOUSE_ANSWER_ROWS rows returned per table.
"""

import json
import sys

from dbx_sql import query

# QUESTIONS (titles, notes, grouping and the "how it is calculated" notes) is shared with the local version.
from m2_answer_questions import QUESTIONS, ROW_LIMIT


def run_question(q: dict) -> tuple[list[str], list[dict], dict[str, int]]:
    base = q["sql"].strip().rstrip(";")
    group = q.get("group_by")
    if group:
        # one table per group value: rank the rows inside each group, keep the first ROW_LIMIT of each
        sql = f"""
        SELECT * FROM (
            SELECT *, count(*) OVER (PARTITION BY {group}) AS _total,
                   row_number() OVER (PARTITION BY {group} ORDER BY {q['group_order']}) AS _rn
            FROM ({base}) _answer_base
        ) WHERE _rn <= {ROW_LIMIT} ORDER BY _rn"""
        names, rows = query(sql)
        totals = {str(r[group]): int(r["_total"]) for r in rows}
        columns = [c for c in names if c not in ("_total", "_rn")]
    else:
        names, rows = query(f"SELECT * FROM ({base}) _answer_base LIMIT {ROW_LIMIT}")
        _, count = query(f"SELECT count(*) AS n FROM ({base}) _answer_base")
        totals = {"all": int(count[0]["n"])}
        columns = names
    return columns, [{c: r.get(c) for c in columns} for r in rows], totals


def main() -> None:
    if "--json" not in sys.argv[1:]:
        print("Run with --json (the UI uses it).")
        sys.exit(1)
    for q in QUESTIONS:
        columns, rows, totals = run_question(q)
        docs = [{"column": c, "kind": k, "how": h} for c, k, h in q["docs"]]
        if [d["column"] for d in docs] != columns:
            raise RuntimeError(f"{q['id']}: the column notes do not match the query columns: {columns}")
        print(json.dumps({
            "id": q["id"], "tab": q["tab"], "title": q["title"], "note": q["note"],
            "group_by": q.get("group_by"), "group_labels": q.get("group_labels", {}),
            "row_limit": ROW_LIMIT, "totals": totals,
            "columns": columns, "docs": docs, "rows": rows,
            "source": "databricks",
        }, default=str))


if __name__ == "__main__":
    main()
