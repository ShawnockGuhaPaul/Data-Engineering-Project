# Ride-Sharing Analytics Lakehouse

A skill-development data engineering project: an end-to-end lakehouse for
ride-sharing analytics on real public data (NYC TLC trips, Porto taxi GPS).
It is built first with open-source tools (PySpark, Delta Lake) and later on
Databricks, with an AI agent and an ML forecasting add-on planned on top.

Architecture: Bronze -> Silver -> Gold (medallion) on Delta Lake.
The data model is described in [docs/new_data_model_q1_q6.md](docs/new_data_model_q1_q6.md);
[docs/column_flow_by_layer.html](docs/column_flow_by_layer.html) shows how each column moves through the layers.

## Status

- **M1 - Foundation and data:** raw files -> Bronze Delta ingestion working,
  with a small web UI/API to trigger ingestion and browse Bronze tables.
- **M2 - Batch lakehouse (in progress):** Bronze -> Silver -> Gold pipelines build the star
  schema for Q1-Q6. Reruns are idempotent. Q2 (demand vs supply) uses an estimated supply.
- M3 onward (streaming, orchestration, Databricks, AI, ML): planned.

## Layout

| Path | Purpose |
| --- | --- |
| `pipelines/m1_raw_to_bronze.py` | PySpark job: file in `data/raw/` -> Bronze Delta table (`brz_*`), allowlisted columns only |
| `pipelines/read_bronze.py` | Read rows back from a Bronze Delta table |
| `pipelines/m2_bronze_to_silver.py` | Type, validate, flag and de-duplicate Bronze into Silver (`slv_*`); unusable rows go to `slv_quarantine` with the rules they broke |
| `pipelines/m2_silver_to_gold.py` | Build the Gold star schema: `fct_trip`, `fct_vehicle_activity_hour`, 5 dimensions and 4 summary tables |
| `pipelines/m2_answer_questions.py` | Run one query per business question (Q1-Q6) against Gold |
| `pipelines/lakehouse.py` | Shared helpers (paths, Spark session, Delta writes, rule helpers) |
| `server.ts`, `server/` | Express API (`/api/bronze/state`, `/ingest`, `/read`) that calls the pipelines |
| `src/`, `public/`, `index.html` | React + Vite front end |
| `docs/` | Design doc, class diagrams and the column-flow page |
| `data/raw/` | Input files (not committed) |
| `data/bronze_delta/`, `silver_delta/`, `gold_delta/` | Generated Delta tables (not committed) |

## Run locally (WSL / Linux)

Prerequisites: Node.js, Python 3, and Java (required by PySpark).

1. Python environment:
   ```
   python3 -m venv venv
   source venv/bin/activate
   pip install -r pipelines/requirements.txt
   ```
2. Node dependencies:
   ```
   npm install
   ```
3. Copy `.env.example` to `.env.local` and fill in any values you need.
4. Put the source files in `data/raw/` (see below), then start the app:
   ```
   npm run dev
   ```
   The app runs at http://localhost:3000.

## Run the pipelines

Ingest each raw file to Bronze (the argument is a path under `data/raw/`), then build Silver and Gold
(from the project root):

```
venv/bin/python pipelines/m1_raw_to_bronze.py "New folder/NYC/yellow_tripdata_2026-01.parquet"
venv/bin/python pipelines/m1_raw_to_bronze.py "New folder/NYC/green_tripdata_2026-01.parquet"
venv/bin/python pipelines/m1_raw_to_bronze.py "New folder/NYC/High_Volume_For-Hire_Vehicle_Trip_Records_tripdata_2026-01.parquet"
venv/bin/python pipelines/m1_raw_to_bronze.py "New folder/NYC/taxi_zone_lookup.csv"
venv/bin/python pipelines/m1_raw_to_bronze.py "New folder/taxi+service+trajectory+prediction+challenge+ecml+pkdd+2015/train.csv/train.csv"
venv/bin/python pipelines/m2_bronze_to_silver.py
venv/bin/python pipelines/m2_silver_to_gold.py
venv/bin/python pipelines/m2_answer_questions.py
```

Which Bronze table a file goes to is decided by its file name (`yellow_tripdata*`, `green_tripdata*`,
`High_Volume*` or `fhvhv*`, `taxi_zone_lookup*`, `train.csv`). Add `--limit N` to the ingest command to
load only the first N rows for a quick test (a limited load is not recorded in the ingest manifest).

Silver and Gold are rebuilt in full from Bronze on every run. You can also run these from the web UI
("Build Silver & Gold" section): buttons for Bronze -> Silver, Silver -> Gold, both together, and the
Q1-Q6 queries, plus a Silver/Gold table browser. Restart `npm run dev` after pulling changes so the
new API routes load. Set `PORT` to run on a port other than 3000.

Useful environment variables: `LAKEHOUSE_SPARK_MEM` (driver memory, default `4g`; raise it for the
full 21M-row HVFHV file), `LAKEHOUSE_DATA_DIR` and `LAKEHOUSE_RAW_DIR` (run against a scratch folder).

Notes on the model:
- Q5 "unmatched request rate" is a proxy (HVFHV wheelchair/shared requests that were not
  matched), because no public source publishes cancellations. In the January 2026 file every
  wheelchair request was matched, so only the shared rate is non-zero.
- NYC has no driver IDs, so Q3 for NYC is per fleet (yellow, green) or per dispatching base
  (HVFHV, only two in the data); per-vehicle utilisation exists only for Porto taxis.
- Q2 supply is an estimate: distinct active taxis (Porto) or busy-vehicle equivalents (NYC).
- Porto (2013-14) and NYC (2026) do not overlap in time, so do not compare them by date.
- Silver keeps rows with suspect values (zero distance, non-positive amounts, contradictory
  timestamps) and records the rule in `dq_flags`; only unusable rows go to `slv_quarantine`.

## Data

Files in `data/raw/` are not committed. The project uses:

- NYC TLC yellow taxi, green taxi and High-Volume For-Hire (HVFHV) trips (parquet) and the taxi zone lookup (CSV)
- Porto taxi trajectories (ECML/PKDD 2015) `train.csv`: one row per trip, GPS points packed in `POLYLINE`

Download them from the public sources listed in the project plan.
