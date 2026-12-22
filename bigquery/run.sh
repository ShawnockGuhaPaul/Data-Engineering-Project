#!/usr/bin/env bash
# Build the lakehouse on BigQuery. Run from anywhere inside WSL:
#
#   bash bigquery/run.sh bronze     # load the raw files + build the Bronze tables
#   bash bigquery/run.sh silver
#   bash bigquery/run.sh gold
#   bash bigquery/run.sh questions  # creates the views q1..q6 in the gold dataset
#   bash bigquery/run.sh all
#
# Needs: gcloud/bq signed in, the datasets bronze / silver / gold already created.
set -euo pipefail
cd "$(dirname "$0")/.."

RAW="${RAW:-data/raw}"
LOC="${BQ_LOCATION:-US}"
MAX_BYTES="${MAX_BYTES:-200000000000}"   # safety cap per query (200 GB); the free tier is 1 TB a month

Q() {   # run one SQL script file
  echo ">>> $1"
  bq query --location="$LOC" --use_legacy_sql=false --maximum_bytes_billed="$MAX_BYTES" < "$1"
}
LOAD_PARQUET() { bq load --location="$LOC" --source_format=PARQUET --replace "$1" "$2"; }

bronze() {
  # Order matters in the sandbox (10 GB cap): the biggest file first, and each raw_* staging
  # table is dropped by its SQL script before the next file is loaded.
  LOAD_PARQUET bronze.raw_hvfhv "$RAW/High_Volume_For-Hire_Vehicle_Trip_Records_tripdata_2026-01.parquet"
  Q bigquery/01_bronze_hvfhv.sql

  LOAD_PARQUET bronze.raw_yellow "$RAW/yellow_tripdata_2026-01.parquet"
  LOAD_PARQUET bronze.raw_green  "$RAW/green_tripdata_2026-01.parquet"
  bq load --location="$LOC" --source_format=CSV --skip_leading_rows=1 --replace \
    bronze.raw_zone "$RAW/taxi_zone_lookup.csv" \
    LocationID:STRING,Borough:STRING,Zone:STRING,service_zone:STRING
  Q bigquery/01_bronze_small.sql

  # Porto: every column is read as text (like the Spark job); POLYLINE holds embedded quotes/commas.
  bq load --location="$LOC" --source_format=CSV --skip_leading_rows=1 --allow_quoted_newlines --replace \
    bronze.raw_porto "$RAW/train.csv" \
    TRIP_ID:STRING,CALL_TYPE:STRING,ORIGIN_CALL:STRING,ORIGIN_STAND:STRING,TAXI_ID:STRING,TIMESTAMP:STRING,DAY_TYPE:STRING,MISSING_DATA:STRING,POLYLINE:STRING
  Q bigquery/01_bronze_porto.sql
}

case "${1:-}" in
  bronze)    bronze ;;
  silver)    Q bigquery/02_silver.sql ;;
  gold)      Q bigquery/03_gold.sql; Q bigquery/03_gold_checks.sql ;;
  questions) Q bigquery/04_questions.sql ;;
  all)       bronze; Q bigquery/02_silver.sql; Q bigquery/03_gold.sql; Q bigquery/03_gold_checks.sql; Q bigquery/04_questions.sql ;;
  *) echo "usage: bash bigquery/run.sh bronze|silver|gold|questions|all"; exit 1 ;;
esac
