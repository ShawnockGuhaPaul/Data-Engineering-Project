#!/usr/bin/env bash
# Start Airflow (web UI + scheduler) for this project, with everything kept inside airflow/home.
# One-time setup:  bash airflow/setup_airflow.sh
# Then:            bash airflow/run_airflow.sh      (UI on http://localhost:8080)
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

export AIRFLOW_HOME="$ROOT/airflow/home"
export AIRFLOW__CORE__DAGS_FOLDER="$ROOT/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAG_DISCOVERY_SAFE_MODE=False
# the pipeline scripts use the project venv (PySpark + Delta); Airflow itself lives in airflow/venv
export LAKEHOUSE_PYTHON="${LAKEHOUSE_PYTHON:-$ROOT/venv/bin/python}"

# Spark in the pipeline steps: fewer parallel tasks and smaller shuffle partitions keep the memory peaks low
# (the Silver rebuild was killed by the out-of-memory killer). Override by setting these before starting.
# WSL has ~7.6 GB: a 4g heap peaked at ~4.8 GB resident and was killed, so use 3g (Spark spills to disk) and 1 core.
export LAKEHOUSE_SPARK_MEM="${LAKEHOUSE_SPARK_MEM:-3g}"
export LAKEHOUSE_SPARK_CORES="${LAKEHOUSE_SPARK_CORES:-1}"
export LAKEHOUSE_SHUFFLE_PARTITIONS="${LAKEHOUSE_SHUFFLE_PARTITIONS:-200}"

# the BigQuery DAG calls the `bq` tool: make sure the tasks can find it
export BQ_BIN="${BQ_BIN:-$(command -v bq || true)}"
[ -n "$BQ_BIN" ] || echo "WARNING: 'bq' not found on PATH; the BigQuery DAG will fail. Set BQ_BIN=/path/to/bq"

# `standalone` starts its parts (webserver, scheduler, triggerer) by name from PATH. Put this venv first, so a
# different Airflow installed elsewhere (e.g. ~/.local) is never picked up, and ignore user-level site packages.
export PATH="$ROOT/airflow/venv/bin:$PATH"
export PYTHONNOUSERSITE=1

# the web app starts the DAG and reads its status through Airflow's REST API (basic login), and shows the
# Airflow pages inside an iframe
export AIRFLOW__API__AUTH_BACKENDS="airflow.api.auth.backend.basic_auth,airflow.api.auth.backend.session"
export AIRFLOW__WEBSERVER__X_FRAME_ENABLED=True

# One-slot pool shared by both DAGs: only one task runs at a time, so one pipeline finishes before the other
# starts. (Creates the metadata database first if this is the first start; both commands are safe to repeat.)
"$ROOT/airflow/venv/bin/airflow" db migrate >"$AIRFLOW_HOME/db_migrate.log" 2>&1 || true
"$ROOT/airflow/venv/bin/airflow" pools set lakehouse_serial 1 "One lakehouse pipeline task at a time" >/dev/null 2>&1 \
  || echo "WARNING: could not create the lakehouse_serial pool; create it in the UI (Admin > Pools) with 1 slot."

exec "$ROOT/airflow/venv/bin/airflow" standalone
