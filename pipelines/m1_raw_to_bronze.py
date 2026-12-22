"""
Bronze ingestion: copy a raw file from data/raw/ into a Delta table in data/bronze_delta/.

One Bronze table per *source* (several monthly files append to the same table). Only the
columns on each source's allowlist are ingested (the ones Q1-Q6, the validation rules or
lineage need). Parquet columns keep their native types (timestamp_ntz is stored as timestamp);
CSV columns are stored as strings. Lineage columns _batch_id, _source_file and _ingested_at
are added.

Usage (from the project root):
    venv/bin/python pipelines/m1_raw_to_bronze.py "New folder/NYC/yellow_tripdata_2026-01.parquet"
    venv/bin/python pipelines/m1_raw_to_bronze.py nyc_taxi_zone_lookup.csv
    venv/bin/python pipelines/m1_raw_to_bronze.py <file> --limit 50000    # dev: first N rows, not recorded

The file argument is a path relative to data/raw (a bare file name is searched for recursively).
"""

import hashlib
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from lakehouse import BRONZE_DIR, RAW_DIR, build_spark

CHECKPOINT_MANIFEST = BRONZE_DIR / "_ingested_files.json"
UI_PREVIEW_FILE = BRONZE_DIR / "_ui_preview.json"

YELLOW_COLS = [
    "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID",
    "trip_distance", "payment_type", "fare_amount", "tip_amount", "total_amount",
]
GREEN_COLS = [c.replace("tpep_", "lpep_") for c in YELLOW_COLS]
HVFHV_COLS = [
    "hvfhs_license_num", "dispatching_base_num", "request_datetime", "on_scene_datetime",
    "pickup_datetime", "dropoff_datetime", "PULocationID", "DOLocationID", "trip_miles",
    "trip_time", "base_passenger_fare", "tolls", "bcf", "sales_tax", "congestion_surcharge",
    "airport_fee", "cbd_congestion_fee", "tips", "driver_pay", "shared_request_flag",
    "shared_match_flag", "wav_request_flag", "wav_match_flag",
]

# file-name pattern (matched on the lower-cased base name) -> Bronze table and allowlist
SOURCES = [
    (r"yellow_tripdata|nyc_yellow", "brz_yellow_trips", YELLOW_COLS),
    (r"green_tripdata", "brz_green_trips", GREEN_COLS),
    (r"high_volume|fhvhv", "brz_hvfhv_trips", HVFHV_COLS),
    (r"taxi_zone_lookup", "brz_zone_lookup", ["LocationID", "Borough", "Zone", "service_zone"]),
    (r"^train\.csv$", "brz_porto_trip", ["TRIP_ID", "TAXI_ID", "TIMESTAMP", "MISSING_DATA", "POLYLINE"]),
]


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def load_manifest() -> dict[str, dict]:
    if not CHECKPOINT_MANIFEST.exists():
        return {}
    try:
        data = json.loads(CHECKPOINT_MANIFEST.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_manifest(manifest: dict[str, dict]) -> None:
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    CHECKPOINT_MANIFEST.write_text(json.dumps(manifest, indent=2), encoding="utf-8")


def resolve_raw_file(file_name: str) -> Path:
    rel = Path(file_name.replace("\\", "/"))
    if rel.is_absolute() or ".." in rel.parts:
        raise ValueError("Give a path inside data/raw (no absolute paths or '..').")
    direct = RAW_DIR / rel
    if direct.is_file():
        return direct
    matches = sorted(p for p in RAW_DIR.rglob(rel.name) if p.is_file())
    if not matches:
        raise FileNotFoundError(f"Raw file not found under {RAW_DIR}: {file_name}")
    return matches[0]


def match_source(path: Path) -> tuple[str, list[str]]:
    name = path.name.lower()
    for pattern, table, cols in SOURCES:
        if re.search(pattern, name):
            return table, cols
    raise ValueError(
        f"No Bronze source rule matches '{path.name}'. Known sources: "
        "yellow_tripdata*, green_tripdata*, High_Volume*/fhvhv*, taxi_zone_lookup*, train.csv."
    )


def ingest_file_to_bronze(file_name: str, limit: int | None = None) -> None:
    source_path = resolve_raw_file(file_name)
    rel_name = source_path.relative_to(RAW_DIR).as_posix()
    table_name, allow_cols = match_source(source_path)
    target_table = BRONZE_DIR / table_name

    file_hash = sha256_file(source_path)
    manifest = load_manifest()
    existing = manifest.get(rel_name)
    if limit is None and existing and existing.get("file_hash") == file_hash:
        print(json.dumps({
            "status": "Skipped (Idempotent)",
            "batch_id": existing.get("batch_id"),
            "file_name": rel_name,
            "table_dir": existing.get("table_dir"),
            "rows_written": 0,
            "message": (
                f"data/raw/{rel_name} (sha256 {file_hash[:12]}) was already committed in batch "
                f"{existing.get('batch_id')}. Zero duplicate rows written."
            ),
        }))
        return

    spark = build_spark("RideSharingLakehouse-Bronze")
    try:
        batch_id = f"BRZ-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}"
        ingested_at = datetime.now(timezone.utc).isoformat()

        if source_path.suffix.lower() == ".parquet":
            df = spark.read.parquet(str(source_path))
        else:
            df = spark.read.option("header", "true").option("inferSchema", "false").csv(str(source_path))
        if limit is not None:
            df = df.limit(limit)

        # Keep only the allowlisted columns; a column the file lacks becomes a NULL string column.
        lower = {c.lower(): c for c in df.columns}
        dtypes = dict(df.dtypes)
        select, missing = [], []
        for col in allow_cols:
            actual = lower.get(col.lower())
            if actual is None:
                missing.append(col)
                select.append(F.lit(None).cast("string").alias(col))
                continue
            expr = F.col(f"`{actual}`")
            if dtypes[actual] == "timestamp_ntz":
                expr = expr.cast("timestamp")
            select.append(expr.alias(col))
        bronze_df = df.select(*select).select(
            "*",
            F.lit(batch_id).alias("_batch_id"),
            F.lit(f"data/raw/{rel_name}").alias("_source_file"),
            F.lit(ingested_at).alias("_ingested_at"),
        )

        bronze_df.write.format("delta").mode("append").option("mergeSchema", "true").save(str(target_table))

        verified = spark.read.format("delta").load(str(target_table))
        rows_written = verified.where(F.col("_batch_id") == batch_id).count()
        total_table_rows = verified.count()
        preview_rows = [
            json.loads(r)
            for r in verified.where(F.col("_batch_id") == batch_id).limit(40).toJSON().collect()
        ]
        UI_PREVIEW_FILE.write_text(json.dumps({
            "table_name": table_name,
            "table_path": f"data/bronze_delta/{table_name}",
            "total_table_rows": total_table_rows,
            "updated_at": ingested_at,
            "rows": preview_rows,
        }, indent=2), encoding="utf-8")

        if limit is None:
            manifest[rel_name] = {
                "file_hash": file_hash,
                "batch_id": batch_id,
                "ingested_at": ingested_at,
                "rows_written": rows_written,
                "table_dir": f"data/bronze_delta/{table_name}",
            }
            save_manifest(manifest)

        print(json.dumps({
            "status": "Ingested" if limit is None else "Ingested (limited sample, not recorded)",
            "batch_id": batch_id,
            "file_name": rel_name,
            "table_dir": f"data/bronze_delta/{table_name}",
            "rows_written": rows_written,
            "total_table_rows": total_table_rows,
            "missing_columns": missing,
            "message": (
                f"Ingested {rows_written} rows from data/raw/{rel_name} into "
                f"data/bronze_delta/{table_name}/ ({len(allow_cols)} allowlisted columns"
                + (f"; missing in file: {', '.join(missing)}" if missing else "")
                + ")."
            ),
        }))
    finally:
        spark.stop()


if __name__ == "__main__":
    args = sys.argv[1:]
    lim = None
    if "--limit" in args:
        i = args.index("--limit")
        lim = int(args[i + 1])
        del args[i : i + 2]
    if not args:
        print("Usage: python pipelines/m1_raw_to_bronze.py <file in data/raw> [--limit N]")
        sys.exit(1)
    ingest_file_to_bronze(args[0], lim)
