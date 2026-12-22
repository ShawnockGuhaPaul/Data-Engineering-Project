"""
Run SQL on the Databricks SQL warehouse (Statement Execution API) with only the Python standard library.

Used by dbx_answer_questions.py and dbx_dashboard.py to read the Gold tables that the Databricks job registers
(workspace.lakehouse.agg_*, dim_*), the same way bq_answer_questions.py reads BigQuery.

Environment:
    DATABRICKS_HOST, DATABRICKS_TOKEN   workspace URL and personal access token (.env)
    DATABRICKS_WAREHOUSE_ID             SQL warehouse (default: the first one in the workspace)
    LAKEHOUSE_CATALOG / LAKEHOUSE_SCHEMA  default workspace / lakehouse
"""

import json
import os
import time
import urllib.error
import urllib.request

HOST = os.environ.get("DATABRICKS_HOST", "").strip().rstrip("/")
TOKEN = os.environ.get("DATABRICKS_TOKEN", "").strip()
CATALOG = os.environ.get("LAKEHOUSE_CATALOG", "workspace")
SCHEMA = os.environ.get("LAKEHOUSE_SCHEMA", "lakehouse")

_warehouse: str | None = None


def _api(method: str, path: str, body: dict | None = None) -> dict:
    if not HOST or not TOKEN:
        raise RuntimeError("Set DATABRICKS_HOST and DATABRICKS_TOKEN in .env to read from Databricks.")
    req = urllib.request.Request(
        HOST + path,
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            text = r.read().decode()
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"Databricks API {e.code} on {path}: {e.read().decode()[:500]}") from None
    except urllib.error.URLError as e:
        raise RuntimeError(f"Cannot reach Databricks at {HOST}: {e.reason}") from None
    return json.loads(text) if text else {}


def warehouse_id() -> str:
    global _warehouse
    if _warehouse is None:
        _warehouse = os.environ.get("DATABRICKS_WAREHOUSE_ID") or ""
        if not _warehouse:
            found = _api("GET", "/api/2.0/sql/warehouses").get("warehouses", [])
            if not found:
                raise RuntimeError("No SQL warehouse found in the Databricks workspace.")
            _warehouse = found[0]["id"]
    return _warehouse


def convert(value, type_name: str):
    """The API returns every value as text: restore numbers and booleans."""
    if value is None:
        return None
    t = (type_name or "").upper()
    try:
        if t in ("BYTE", "SHORT", "INT", "INTEGER", "LONG", "BIGINT", "SMALLINT", "TINYINT"):
            return int(value)
        if t in ("FLOAT", "DOUBLE", "DECIMAL", "REAL"):
            return float(value)
        if t == "BOOLEAN":
            return str(value).lower() == "true"
    except ValueError:
        return value
    return value


def query(sql: str) -> tuple[list[str], list[dict]]:
    """Run one statement; returns (column names, rows as dicts with typed values)."""
    st = _api("POST", "/api/2.0/sql/statements", {
        "warehouse_id": warehouse_id(),
        "statement": sql,
        "catalog": CATALOG,
        "schema": SCHEMA,
        "wait_timeout": "50s",       # the maximum the API accepts; a cold warehouse is polled below
        "on_wait_timeout": "CONTINUE",
        "disposition": "INLINE",
        "format": "JSON_ARRAY",
    })
    deadline = time.time() + 600
    while st.get("status", {}).get("state") in ("PENDING", "RUNNING"):
        if time.time() > deadline:
            raise RuntimeError("The Databricks SQL warehouse did not answer within 10 minutes.")
        time.sleep(2)
        st = _api("GET", f"/api/2.0/sql/statements/{st['statement_id']}")
    status = st.get("status", {})
    if status.get("state") != "SUCCEEDED":
        err = status.get("error", {})
        raise RuntimeError(f"Databricks SQL failed ({status.get('state')}): {err.get('message', '')[:600]}")

    cols = st["manifest"]["schema"]["columns"]
    names = [c["name"] for c in cols]
    types = [c.get("type_name", "") for c in cols]
    data = list(st.get("result", {}).get("data_array", []))
    # large results come in chunks
    nxt = st.get("result", {}).get("next_chunk_internal_link")
    while nxt:
        chunk = _api("GET", nxt)
        data += chunk.get("data_array", [])
        nxt = chunk.get("next_chunk_internal_link")
    return names, [{n: convert(v, t) for n, t, v in zip(names, types, row)} for row in data]
