# Airflow: new raw file → Bronze → Silver → Gold

The DAG `lakehouse_raw_to_gold` checks `data/raw` every 5 minutes. When a supported file is new or has changed,
it runs the three pipeline steps in order.

```
detect_new_files → bronze_ingest → silver → gold → mark_processed
```

| Task | What it does |
|---|---|
| `detect_new_files` | Lists supported files (yellow, green, High Volume FHV, zone lookup, `train.csv`) whose size or modified time differs from the last successful run. None found → the run is skipped (shown pink). A file modified in the last 60 s is left for the next tick, so a file still being copied is never read. |
| `bronze_ingest` | `m1_raw_to_bronze.py` once per new file, one after the other. Bronze also skips a file whose content it already holds. |
| `silver` | `m2_bronze_to_silver.py` |
| `gold` | `m2_silver_to_gold.py` |
| `mark_processed` | Records the files in `data/_airflow/processed_files.json` only after Gold succeeded. If any step fails, the files are picked up again on the next tick. |

Only one run happens at a time (`max_active_runs=1`), because the Delta tables are written in place.

## Setup (once, in the Ubuntu terminal)

```bash
bash airflow/setup_airflow.sh     # installs Airflow 2.10.5 into airflow/venv
bash airflow/run_airflow.sh       # web UI + scheduler on http://localhost:8080
```

`run_airflow.sh` runs `airflow standalone`, which prints the `admin` password on first start (also saved in
`airflow/home/standalone_admin_password.txt`). In the UI, switch on the `lakehouse_raw_to_gold` DAG.

Airflow runs in its own venv. The pipeline steps use the project's `venv/bin/python` (PySpark and Delta), so the
two never share packages. Set `LAKEHOUSE_PYTHON` to use another interpreter.

## Trying it

1. Unpause the DAG. The first run treats every file already in `data/raw` as new (Bronze skips the ones it has
   already loaded, then Silver and Gold rebuild).
2. Copy a new file into `data/raw`, e.g. `yellow_tripdata_2026-02.parquet`. Within about 6 minutes a run starts.
3. Watch the task logs in the UI. To run immediately, click Trigger DAG.

## Settings (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `LAKEHOUSE_CHECK_SCHEDULE` | `*/5 * * * *` | How often `data/raw` is checked (cron). |
| `LAKEHOUSE_STABLE_SECONDS` | `60` | A file must be unmodified this long before it is read. |
| `LAKEHOUSE_PYTHON` | `venv/bin/python` | Python used for the pipeline steps. |

## Notes

- New file names must match a Bronze source rule (see `SOURCES` in `pipelines/m1_raw_to_bronze.py`); the same
  patterns are repeated in `airflow/dags/raw_watch.py`, so change both together.
- Silver and Gold are rebuilt from all of Bronze on each run, so a run takes as long as a manual Silver + Gold.
- Spark needs several GB of memory: do not run the UI's Spark jobs while a DAG run is active (the UI's own
  lock does not know about Airflow).
- The BigQuery build (`bigquery/run.sh`) is not part of this DAG.


username: admin
password: BD2TnqwaU24G5Upe
