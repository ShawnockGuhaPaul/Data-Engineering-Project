"""
Load ONE raw file from data/raw into its BigQuery Bronze table (incremental version of run.sh bronze).

    venv/bin/python bigquery/ingest_file.py yellow_tripdata_2026-02.parquet
    venv/bin/python bigquery/ingest_file.py yellow_tripdata_2026-02.parquet --replace   # redo a file

* Monthly files (yellow, green, High Volume FHV) are APPENDED to their Bronze table, tagged with _source_file
  = '<kind>_tripdata_<YYYY-MM>' (the same labels run.sh gave the January files).
* A file whose label is already in the table is skipped (so a re-run never duplicates). --replace deletes that
  file's rows first and loads it again.
* The zone lookup and Porto train.csv are single files: the table is rebuilt (also skipped if it exists, unless
  --replace).
* Sandbox: files go in from local with `bq load` (no Cloud Storage bucket without billing); the temporary raw_*
  staging table is dropped at the end.

Needs the `bq` tool signed in. Environment: BQ_BIN (default bq), BQ_PROJECT, BQ_LOCATION (US), MAX_BYTES.
Standard library only.
"""

import os
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"
BQ = os.environ.get("BQ_BIN", "bq")
PROJECT = os.environ.get("BQ_PROJECT", "")
LOC = os.environ.get("BQ_LOCATION", "US")
MAX_BYTES = os.environ.get("MAX_BYTES", "200000000000")

_PAX = "PULocationID, DOLocationID, trip_distance, payment_type, fare_amount, tip_amount, total_amount"

# kind -> (name pattern, Bronze table, staging table, label prefix, SELECT body; {label} and {batch} are filled in)
TRIP_SOURCES = {
    "yellow": (r"yellow_tripdata|nyc_yellow", "brz_yellow_trips", "raw_yellow", "yellow_tripdata", f"""
SELECT SAFE_CAST(tpep_pickup_datetime AS DATETIME) AS tpep_pickup_datetime,
       SAFE_CAST(tpep_dropoff_datetime AS DATETIME) AS tpep_dropoff_datetime,
       {_PAX},
       '{{batch}}' AS _batch_id, '{{label}}' AS _source_file, CURRENT_TIMESTAMP() AS _ingested_at
FROM bronze.raw_yellow"""),
    "green": (r"green_tripdata", "brz_green_trips", "raw_green", "green_tripdata", f"""
SELECT SAFE_CAST(lpep_pickup_datetime AS DATETIME) AS lpep_pickup_datetime,
       SAFE_CAST(lpep_dropoff_datetime AS DATETIME) AS lpep_dropoff_datetime,
       {_PAX},
       '{{batch}}' AS _batch_id, '{{label}}' AS _source_file, CURRENT_TIMESTAMP() AS _ingested_at
FROM bronze.raw_green"""),
    "hvfhv": (r"high_volume|fhvhv", "brz_hvfhv_trips", "raw_hvfhv", "hvfhv_tripdata", """
SELECT hvfhs_license_num, dispatching_base_num,
       SAFE_CAST(request_datetime AS DATETIME) AS request_datetime,
       SAFE_CAST(on_scene_datetime AS DATETIME) AS on_scene_datetime,
       SAFE_CAST(pickup_datetime AS DATETIME) AS pickup_datetime,
       SAFE_CAST(dropoff_datetime AS DATETIME) AS dropoff_datetime,
       PULocationID, DOLocationID, trip_miles, trip_time, base_passenger_fare,
       tolls, bcf, sales_tax, congestion_surcharge, airport_fee, cbd_congestion_fee,
       tips, driver_pay, shared_request_flag, shared_match_flag, wav_request_flag, wav_match_flag,
       '{batch}' AS _batch_id, '{label}' AS _source_file, CURRENT_TIMESTAMP() AS _ingested_at
FROM bronze.raw_hvfhv"""),
}


def bq(args: list[str], sql: str | None = None, check: bool = True) -> subprocess.CompletedProcess:
    cmd = [BQ, f"--location={LOC}"] + ([f"--project_id={PROJECT}"] if PROJECT else []) + args
    print(">>", " ".join(cmd[:6]), "...", flush=True)
    proc = subprocess.run(cmd, input=sql, text=True, capture_output=True)
    if proc.stdout.strip():
        print(proc.stdout.strip(), flush=True)
    if check and proc.returncode != 0:
        # bq prints its real error on stdout (already shown above); stderr only has a harmless Python warning
        err = "\n".join(l for l in (proc.stdout + "\n" + proc.stderr).splitlines()
                        if l.strip() and "Warning" not in l and "warnings.warn" not in l)
        raise SystemExit(f"bq failed ({proc.returncode}):\n{err[-1500:]}")
    return proc


def query(sql: str) -> str:
    return bq(["query", "--nouse_legacy_sql", "--quiet", f"--maximum_bytes_billed={MAX_BYTES}"], sql).stdout


def table_exists(table: str) -> bool:
    proc = bq(["show", "--format=none", table], check=False)
    if proc.returncode == 0:
        return True
    # only "not found" means the table is missing; any other failure (expired login, no network) must stop the run
    if "not found" in proc.stderr.lower():
        return False
    err = "\n".join(l for l in proc.stderr.splitlines() if l.strip() and "Warning" not in l)
    raise SystemExit(f"Could not check table {table}:\n{err[-1500:]}")


def label_exists(table: str, label: str) -> bool:
    if not table_exists(f"bronze.{table}"):
        return False
    out = bq(["query", "--nouse_legacy_sql", "--quiet", "--format=csv"],
             f"SELECT COUNT(*) FROM bronze.{table} WHERE _source_file = '{label}'").stdout.split()
    return int(out[-1]) > 0


def ingest(rel: str, replace: bool) -> None:
    path = (RAW_DIR / rel.replace("\\", "/")).resolve()
    if RAW_DIR.resolve() not in path.parents or not path.is_file():
        raise SystemExit(f"Not a file inside data/raw: {rel}")
    name = path.name.lower()
    batch = datetime.now(timezone.utc).strftime("BRZ-%Y%m%d%H%M%S")

    for kind, (pattern, table, staging, prefix, body) in TRIP_SOURCES.items():
        if not re.search(pattern, name):
            continue
        month = re.search(r"(\d{4}-\d{2})", name)
        label = f"{prefix}_{month.group(1) if month else path.stem}"
        if label_exists(table, label):
            if not replace:
                print(f"Skipped: {label} is already in bronze.{table} (use --replace to load it again).")
                return
            # the sandbox has no DML (DELETE), so rebuild the table without this file's rows
            query(f"CREATE OR REPLACE TABLE bronze.{table} AS\nSELECT * FROM bronze.{table} WHERE _source_file != '{label}'")
        bq(["load", "--source_format=PARQUET", "--replace", f"bronze.{staging}", str(path)])
        select = body.format(batch=batch, label=label)
        try:
            if table_exists(f"bronze.{table}"):
                # sandbox: no INSERT (DML). Writing a query result to the table in append mode is allowed.
                bq(["query", "--nouse_legacy_sql", "--quiet", "--append_table", f"--destination_table=bronze.{table}",
                    f"--maximum_bytes_billed={MAX_BYTES}"], select)
            else:
                query(f"CREATE TABLE bronze.{table} AS\n{select}")
        finally:
            bq(["rm", "-f", "-t", f"bronze.{staging}"], check=False)
        print(f"Loaded {label} into bronze.{table}.")
        return

    if re.search(r"taxi_zone_lookup", name):
        table, label = "brz_zone_lookup", "taxi_zone_lookup.csv"
        if label_exists(table, label) and not replace:
            print(f"Skipped: bronze.{table} already exists (use --replace to rebuild it).")
            return
        bq(["load", "--source_format=CSV", "--skip_leading_rows=1", "--replace", "bronze.raw_zone", str(path),
            "LocationID:STRING,Borough:STRING,Zone:STRING,service_zone:STRING"])
        try:
            query(f"""CREATE OR REPLACE TABLE bronze.{table} AS
SELECT LocationID, Borough, Zone, service_zone, '{batch}' AS _batch_id, '{label}' AS _source_file,
       CURRENT_TIMESTAMP() AS _ingested_at FROM bronze.raw_zone""")
        finally:
            bq(["rm", "-f", "-t", "bronze.raw_zone"], check=False)
        print(f"Rebuilt bronze.{table}.")
        return

    if re.search(r"^train\.csv$", name):
        table, label = "brz_porto_trip", "train.csv"
        if label_exists(table, label) and not replace:
            print(f"Skipped: bronze.{table} already exists (use --replace to rebuild it).")
            return
        bq(["load", "--source_format=CSV", "--skip_leading_rows=1", "--allow_quoted_newlines", "--replace",
            "bronze.raw_porto", str(path),
            "TRIP_ID:STRING,CALL_TYPE:STRING,ORIGIN_CALL:STRING,ORIGIN_STAND:STRING,TAXI_ID:STRING,"
            "TIMESTAMP:STRING,DAY_TYPE:STRING,MISSING_DATA:STRING,POLYLINE:STRING"])
        try:
            query(f"""CREATE OR REPLACE TABLE bronze.{table} AS
SELECT TRIP_ID, TAXI_ID, `TIMESTAMP`, MISSING_DATA, POLYLINE, '{batch}' AS _batch_id, '{label}' AS _source_file,
       CURRENT_TIMESTAMP() AS _ingested_at FROM bronze.raw_porto""")
        finally:
            bq(["rm", "-f", "-t", "bronze.raw_porto"], check=False)
        print(f"Rebuilt bronze.{table}.")
        return

    raise SystemExit(f"No Bronze source rule matches '{path.name}'.")


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    if len(args) != 1:
        raise SystemExit("Usage: python bigquery/ingest_file.py <file in data/raw> [--replace]")
    ingest(args[0], "--replace" in sys.argv[1:])
