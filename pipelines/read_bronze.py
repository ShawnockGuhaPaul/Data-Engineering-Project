"""
Read rows directly from any Bronze Delta Lake table (.parquet + _delta_log).

Usage:
    python pipelines/read_bronze.py nyc_taxi_zone_lookup 50
"""

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from lakehouse import BRONZE_DIR, build_spark

UI_PREVIEW_FILE = BRONZE_DIR / "_ui_preview.json"


def read_bronze_table(table_name: str, limit: int = 50) -> None:
    clean_table = Path(table_name).name
    target_table = (BRONZE_DIR / clean_table).resolve()

    if not (target_table / "_delta_log").exists():
        raise FileNotFoundError(
            f"Delta table not found at data/bronze_delta/{clean_table} (missing _delta_log)."
        )

    spark = build_spark("RideSharingLakehouse-ReadBronze")
    try:
        df = spark.read.format("delta").load(str(target_table))
        total_rows = df.count()

        # Show the most recent load: Bronze tables hold typed columns (timestamps, decimals) and can
        # be large, so filter to the latest ingest batch instead of sorting the whole table.
        if "_ingested_at" in df.columns:
            latest = df.agg(F.max("_ingested_at")).first()[0]
            if latest is not None:
                df = df.where(F.col("_ingested_at") == latest)

        # toJSON renders timestamps and decimals as JSON-safe values (it omits NULL fields,
        # so the column list is sent separately).
        rows = [json.loads(r) for r in df.limit(limit).toJSON().collect()]
        now_iso = datetime.now(timezone.utc).isoformat()

        payload = {
            "table_name": clean_table,
            "table_path": f"data/bronze_delta/{clean_table}",
            "total_table_rows": total_rows,
            "updated_at": now_iso,
            "columns": df.columns,
            "rows": rows,
        }

        UI_PREVIEW_FILE.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        print(json.dumps(payload))
    finally:
        spark.stop()


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python pipelines/read_bronze.py <table_name> [limit]")
        sys.exit(1)
    tbl = sys.argv[1]
    lim = int(sys.argv[2]) if len(sys.argv) >= 3 else 50
    read_bronze_table(tbl, lim)
