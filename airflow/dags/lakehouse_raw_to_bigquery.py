"""
Airflow DAG: when a new file lands in data/raw, run Bronze -> Silver -> Gold on BigQuery.

    detect_new_files -> check_bigquery_login -> bronze_ingest -> silver -> gold -> analytics_insights -> pipeline_complete

Only one task of either DAG (this one or lakehouse_raw_to_gold) runs at a time: they share the one-slot pool
"lakehouse_serial", so one pipeline finishes before the other starts.

The BigQuery twin of lakehouse_raw_to_gold (the local PySpark DAG); they keep separate "already processed"
records, so each one sees a new file on its own.

* bronze_ingest  runs bigquery/ingest_file.py per new file: the file goes in with `bq load` (sandbox: no bucket)
                 and is appended to its Bronze table. A file already loaded is skipped.
* silver, gold   run `bash bigquery/run.sh silver` / `gold` (SQL scripts 02_silver.sql, 03_gold.sql + checks).
                 (03_gold_checks.sql prints the row counts.)
* analytics_insights  runs `bash bigquery/run.sh questions` (04_questions.sql): the views gold.q1..q6 are recreated.
* pipeline_complete   records the files as processed (the last step).

Needs the `bq` tool on PATH and signed in (gcloud init), and the bronze / silver / gold datasets.
Sandbox: tables expire after 60 days and storage is capped at 10 GB. Settings: BQ_BIN, BQ_PROJECT, BQ_LOCATION.
"""

import os
import subprocess
import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException
from airflow.operators.bash import BashOperator

sys.path.insert(0, str(Path(__file__).parent))
import raw_watch  # noqa: E402

PROJECT_ROOT = raw_watch.PROJECT_ROOT
PYTHON = os.environ.get("LAKEHOUSE_PYTHON", str(PROJECT_ROOT / "venv" / "bin" / "python"))
CHECK_EVERY = os.environ.get("LAKEHOUSE_BQ_CHECK_SCHEDULE", "* * * * *")  # every minute
STATE = "processed_files_bigquery.json"
BQ_BIN = os.environ.get("BQ_BIN", "bq")
# A pool with ONE slot, shared with the local DAG (created by airflow/run_airflow.sh): only one task of either
# pipeline runs at a time. weight_rule="upstream" gives the later tasks of a run that has started priority over
# the first task of a new run, so a pipeline finishes before the other one begins.
POOL = "lakehouse_serial"


@dag(
    dag_id="lakehouse_raw_to_bigquery",
    description="New file in data/raw -> BigQuery Bronze -> Silver -> Gold",
    schedule=CHECK_EVERY,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    is_paused_upon_creation=False,  # switched on from the start: no toggle to click
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2), "pool": POOL, "weight_rule": "upstream"},
    tags=["lakehouse", "bigquery"],
)
def lakehouse_raw_to_bigquery():
    @task
    def detect_new_files() -> dict:
        pending = raw_watch.find_pending(state_name=STATE)
        if not pending:
            raise AirflowSkipException("No new or changed files in data/raw.")
        print("New or changed raw files:", ", ".join(pending))
        return pending

    # Runs first when there is work: fails at once, with a clear message, if the Google login has expired.
    @task(retries=0)
    def check_bigquery_login(files: dict) -> None:
        try:
            proc = subprocess.run([BQ_BIN, "ls", "--max_results=1"], capture_output=True, text=True, timeout=120)
        except FileNotFoundError:
            raise RuntimeError(f"The bq tool '{BQ_BIN}' was not found. Start Airflow with BQ_BIN=/path/to/bq.")
        if proc.returncode != 0:
            detail = "\n".join(l for l in (proc.stdout + proc.stderr).splitlines()
                               if l.strip() and "warnings.warn" not in l and "Warning" not in l)
            raise RuntimeError(
                "BigQuery login is not valid. In the Ubuntu terminal run:  gcloud auth login\n"
                "The next check retries by itself.\n\n" + detail[-1000:]
            )
        print("BigQuery login OK.")

    @task(execution_timeout=timedelta(hours=2))
    def bronze_ingest(files: dict) -> None:
        for rel in files:
            print(f"--- BigQuery Bronze: {rel}", flush=True)
            # capture the output: Airflow's log only records Python's own prints, not a child process's
            proc = subprocess.run(
                [PYTHON, str(PROJECT_ROOT / "bigquery" / "ingest_file.py"), rel],
                cwd=PROJECT_ROOT, capture_output=True, text=True,
            )
            print(proc.stdout)
            if proc.returncode != 0:
                print(proc.stderr)
                raise RuntimeError(f"Loading {rel} into BigQuery failed (exit {proc.returncode}); see the output above.")

    silver = BashOperator(
        task_id="silver",
        bash_command=f'cd "{PROJECT_ROOT}" && bash bigquery/run.sh silver',
        execution_timeout=timedelta(hours=2),
    )
    gold = BashOperator(
        task_id="gold",
        bash_command=f'cd "{PROJECT_ROOT}" && bash bigquery/run.sh gold',
        execution_timeout=timedelta(hours=2),
    )

    # (re)creates the views gold.q1_revenue ... q6_payment_mix (04_questions.sql)
    analytics_insights = BashOperator(
        task_id="analytics_insights",
        bash_command=f'cd "{PROJECT_ROOT}" && bash bigquery/run.sh questions',
        execution_timeout=timedelta(minutes=30),
    )

    @task
    def pipeline_complete(files: dict) -> None:
        raw_watch.mark_processed(files, state_name=STATE)
        print("Recorded as processed:", ", ".join(files))

    found = detect_new_files()
    login = check_bigquery_login(found)
    ingested = bronze_ingest(found)
    login >> ingested >> silver >> gold >> analytics_insights >> pipeline_complete(found)


lakehouse_raw_to_bigquery()
