"""
Create (or update) and publish the AI/BI dashboard "Ride-sharing lakehouse" in Databricks: the same charts as the
UI / Looker report, built from databricks/pipelines/dashboard_queries.py, on the Gold tables that the job's
publish_gold step registers (workspace.lakehouse.agg_*, dim_*).

    python databricks/build_dashboard.py

Needs only the Python standard library. Reads DATABRICKS_HOST and DATABRICKS_TOKEN from .env.
Re-running updates the same dashboard.
"""

import hashlib
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE / "pipelines"))
from dashboard_queries import CHARTS, PAGES  # noqa: E402

CATALOG = os.environ.get("LAKEHOUSE_CATALOG", "workspace")
SCHEMA = os.environ.get("LAKEHOUSE_SCHEMA", "lakehouse")
NAME = "Ride-sharing lakehouse"


def load_env() -> None:
    try:
        for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip("\"'"))
    except OSError:
        pass


load_env()
HOST = os.environ.get("DATABRICKS_HOST", "").rstrip("/")
TOKEN = os.environ.get("DATABRICKS_TOKEN", "")
if not HOST or not TOKEN:
    sys.exit("Set DATABRICKS_HOST and DATABRICKS_TOKEN in .env")


def api(method: str, path: str, body: dict | None = None, allow_404: bool = False):
    req = urllib.request.Request(
        HOST + path, method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=300) as r:
            text = r.read().decode()
    except urllib.error.HTTPError as e:
        if allow_404 and e.code == 404:
            return None
        raise SystemExit(f"{method} {path} -> {e.code}: {e.read().decode()[:600]}")
    return json.loads(text) if text else {}


# ---------------------------------------------------------------- dashboard JSON
def short(s: str) -> str:
    return hashlib.md5(s.encode()).hexdigest()[:8]


def field(name: str) -> dict:
    return {"name": name, "expression": f"`{name}`"}


def cat(name: str) -> dict:
    return {"fieldName": name, "scale": {"type": "categorical"}, "displayName": name}


def num(name: str) -> dict:
    return {"fieldName": name, "scale": {"type": "quantitative"}, "displayName": name}


def columns_of(c: dict) -> list[str]:
    cols = [c.get("x"), c.get("series")] + list(c.get("y", [])) + list(c.get("columns") or [])
    return [x for i, x in enumerate(cols) if x and x not in cols[:i]]


def widget(name: str, ds: str, cols: list[str], widget_type: str, version: int, encodings: dict, title: str) -> dict:
    return {
        "name": name,
        "queries": [{"name": "main_query", "query": {"datasetName": ds, "fields": [field(c) for c in cols], "disaggregated": True}}],
        "spec": {"version": version, "widgetType": widget_type, "encodings": encodings,
                 "frame": {"showTitle": True, "title": title}},
    }


def chart_widgets(c: dict, ds: str) -> list[tuple[dict, int, int]]:
    """(widget, width, height) on a 6-column grid."""
    cols = columns_of(c)
    kind, title, y = c["kind"], c["title"], c.get("y", [])
    base = short(c["id"])
    if kind == "scorecard":  # one counter per number
        return [(widget(f"{base}{i}", ds, [col], "counter", 2, {"value": {"fieldName": col, "displayName": col}}, f"{title}: {col}"), 2, 3)
                for i, col in enumerate(y)]
    if kind == "bar":
        yenc = num(y[0]) if len(y) == 1 else {"scale": {"type": "quantitative"}, "fields": [{"fieldName": v, "displayName": v} for v in y]}
        return [(widget(base, ds, cols, "bar", 3, {"x": cat(c["x"]), "y": yenc}, title), 3, 7)]
    if kind == "line":
        return [(widget(base, ds, cols, "line", 3, {"x": cat(c["x"]), "y": num(y[0]), "color": cat(c["series"])}, title), 3, 7)]
    if kind == "heatmap":
        return [(widget(base, ds, cols, "heatmap", 3, {"x": cat(c["x"]), "y": cat(c["series"]), "color": num(y[0])}, title), 6, 8)]
    if kind == "pie":
        return [(widget(base, ds, cols, "pie", 3, {"angle": num(y[0]), "color": cat(c["x"])}, title), 3, 7)]
    if kind == "table":
        enc = {"columns": [{"fieldName": col, "displayName": col} for col in c["columns"]]}
        return [(widget(base, ds, cols, "table", 2, enc, title), 6, 8)]
    raise ValueError(f"unknown chart kind {kind}")


def build() -> dict:
    datasets, pages = [], []
    for page_id, page_title in PAGES.items():
        layout, x, y, row_h = [], 0, 0, 0
        for c in (c for c in CHARTS if c["page"] == page_id):
            ds = short("ds_" + c["id"])
            sql = c["sql"].format(t=f"{CATALOG}.{SCHEMA}.")
            datasets.append({"name": ds, "displayName": c["title"], "queryLines": [ln + "\n" for ln in sql.splitlines()]})
            for w, width, height in chart_widgets(c, ds):
                if x + width > 6:
                    x, y, row_h = 0, y + row_h, 0
                layout.append({"widget": w, "position": {"x": x, "y": y, "width": width, "height": height}})
                x += width
                row_h = max(row_h, height)
        pages.append({"name": short("page_" + page_id), "displayName": page_title, "layout": layout})
    return {"datasets": datasets, "pages": pages}


# ---------------------------------------------------------------- create / update / publish
def main() -> None:
    me = api("GET", "/api/2.0/preview/scim/v2/Me")["userName"]
    parent = f"/Workspace/Users/{me}/lakehouse"
    warehouses = api("GET", "/api/2.0/sql/warehouses").get("warehouses", [])
    if not warehouses:
        sys.exit("No SQL warehouse found in the workspace.")
    warehouse_id = warehouses[0]["id"]

    body = {
        "display_name": NAME,
        "warehouse_id": warehouse_id,
        "parent_path": parent,
        "serialized_dashboard": json.dumps(build()),
    }
    existing = api("GET", "/api/2.0/workspace/get-status?" + urllib.parse.urlencode({"path": f"{parent}/{NAME}.lvdash.json"}), allow_404=True)
    if existing and existing.get("resource_id"):
        dash_id = existing["resource_id"]
        api("PATCH", f"/api/2.0/lakeview/dashboards/{dash_id}", {k: v for k, v in body.items() if k != "parent_path"})
        print(f"updated dashboard {dash_id}")
    else:
        dash_id = api("POST", "/api/2.0/lakeview/dashboards", body)["dashboard_id"]
        print(f"created dashboard {dash_id}")
    api("POST", f"/api/2.0/lakeview/dashboards/{dash_id}/published", {"embed_credentials": True, "warehouse_id": warehouse_id})
    print("published")
    print(f"open: {HOST}/dashboardsv3/{dash_id}/published")
    print(f"edit: {HOST}/dashboardsv3/{dash_id}")


if __name__ == "__main__":
    main()
