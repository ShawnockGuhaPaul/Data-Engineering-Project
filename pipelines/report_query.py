"""
Runs the Custom Report queries on the local Gold layer (Delta tables in data/gold_delta) with PySpark.

Reads one JSON request on stdin and prints one JSON line:

    {"mode": "meta"}
        -> {"tables": [{"name": "agg_zone_hour", "columns": [{"name": "trips", "type": "BIGINT"}, ...]}, ...]}

    {"mode": "run", "tables": ["agg_zone_hour", "dim_zone"],
     "queries": [{"sql": "SELECT ... WHERE x > :p0", "params": [{"name": "p0", "value": "5", "type": "INT"}], "limit": 200}]}
        -> {"results": [{"columns": [{"name", "type"}], "rows": [{...}], "truncated": false}]}

The SQL is built and checked by server/customReport.ts (table and column names are validated there; values are passed
as named markers (:p0, :p1, ...), never inside the SQL text; this script turns each marker into a strictly validated
SQL literal, because named parameters do not bind in this Spark build). Each table in "tables" becomes a temporary view
with the table's name.
"""

import datetime
import decimal
import json
import math
import re
import sys

from lakehouse import GOLD_DIR, build_spark

GOLD_TABLE = re.compile(r"^(agg|dim)_[A-Za-z0-9_]+$")


def gold_tables() -> list[str]:
    if not GOLD_DIR.exists():
        return []
    return sorted(p.name for p in GOLD_DIR.iterdir() if p.is_dir() and GOLD_TABLE.match(p.name) and (p / "_delta_log").exists())


def py(value):
    """A JSON-safe value (Decimal and dates are not)."""
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, (datetime.datetime, datetime.date)):
        return value.isoformat(sep=" ") if isinstance(value, datetime.datetime) else value.isoformat()
    return value


def literal(p: dict) -> str:
    """The value as a SQL literal. Numbers, booleans and dates are parsed first, so only a valid value gets through;
    text is escaped (backslash and single quote)."""
    value, kind = p["value"], p["type"].upper()
    if kind in ("INT", "BIGINT"):
        return str(int(float(value)))
    if kind == "DOUBLE":
        number = float(value)
        if math.isnan(number) or math.isinf(number):
            raise ValueError(f"{value} is not a number")
        return repr(number)
    if kind == "BOOLEAN":
        return "TRUE" if str(value).lower() == "true" else "FALSE"
    if kind == "DATE":
        return f"DATE'{datetime.date.fromisoformat(value).isoformat()}'"
    if kind == "TIMESTAMP":
        return f"TIMESTAMP'{datetime.datetime.fromisoformat(value.replace('T', ' ')).isoformat(sep=' ')}'"
    text = str(value).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{text}'"


MARKER = re.compile(r":(p\d+)")


def fill(sql: str, params: list[dict]) -> str:
    values = {p["name"]: literal(p) for p in params}
    return MARKER.sub(lambda m: values[m.group(1)], sql)


def main() -> None:
    req = json.load(sys.stdin)
    spark = build_spark("RideSharingLakehouse-Report")
    try:
        if req.get("mode") == "meta":
            tables = []
            for name in gold_tables():
                df = spark.read.format("delta").load(str(GOLD_DIR / name))
                tables.append({"name": name, "columns": [{"name": f.name, "type": f.dataType.simpleString().upper()} for f in df.schema.fields]})
            print(json.dumps({"tables": tables}))
            return

        allowed = set(gold_tables())
        for name in req.get("tables", []):
            if name not in allowed:
                raise ValueError(f"{name} is not a Gold table")
            spark.read.format("delta").load(str(GOLD_DIR / name)).createOrReplaceTempView(name)

        results = []
        for q in req["queries"]:
            df = spark.sql(fill(q["sql"], q.get("params", [])))
            columns = [{"name": f.name, "type": f.dataType.simpleString().upper()} for f in df.schema.fields]
            names = [c["name"] for c in columns]
            rows = [{n: py(v) for n, v in zip(names, row)} for row in df.limit(int(q["limit"])).collect()]
            results.append({"columns": columns, "rows": rows, "truncated": False})
        print(json.dumps({"results": results}))
    except Exception as exc:  # reported to the UI as the error text
        print(json.dumps({"error": f"{type(exc).__name__}: {str(exc)[:600]}"}))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
