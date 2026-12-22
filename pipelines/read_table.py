"""
Read rows from a Silver or Gold Delta table and print them as one JSON line (used by the UI).

Usage:
    python pipelines/read_table.py silver slv_taxi_trip 50
    python pipelines/read_table.py gold fct_trip 50
"""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from lakehouse import GOLD_DIR, SILVER_DIR, build_spark

LAYER_DIRS = {"silver": SILVER_DIR, "gold": GOLD_DIR}


def read_table(layer: str, table_name: str, limit: int) -> None:
    if layer not in LAYER_DIRS:
        raise ValueError(f"layer must be one of {sorted(LAYER_DIRS)}")
    clean_table = Path(table_name).name
    target = (LAYER_DIRS[layer] / clean_table).resolve()
    if not (target / "_delta_log").exists():
        raise FileNotFoundError(f"Delta table not found at data/{layer}_delta/{clean_table}")

    spark = build_spark("RideSharingLakehouse-ReadTable")
    try:
        df = spark.read.format("delta").load(str(target))
        total_rows = df.count()
        # toJSON renders timestamps/decimals as JSON-safe values; it omits NULL fields,
        # so the column list is sent separately.
        rows = [json.loads(r) for r in df.limit(limit).toJSON().collect()]
        print(json.dumps({
            "layer": layer,
            "table_name": clean_table,
            "table_path": f"data/{layer}_delta/{clean_table}",
            "total_table_rows": total_rows,
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "columns": df.columns,
            "rows": rows,
        }))
    finally:
        spark.stop()


if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: python pipelines/read_table.py <silver|gold> <table_name> [limit]")
        sys.exit(1)
    read_table(sys.argv[1], sys.argv[2], int(sys.argv[3]) if len(sys.argv) >= 4 else 50)
