"""
Airflow DAG: when a new file lands in data/raw, run Bronze -> Silver -> Gold.

    detect_new_files -> bronze_ingest -> silver -> gold -> questions -> mark_processed

* detect_new_files  looks for new or changed raw files (see raw_watch.py). With none, the run is skipped.
* bronze_ingest     runs pipelines/m1_raw_to_bronze.py once per new file, one after the other
                    (Spark needs the memory, and Bronze skips a file whose content it already holds).
* silver, gold      run pipelines/m2_bronze_to_silver.py and m2_silver_to_gold.py.
* questions         runs pipelines/m2_answer_questions.py: Q1-Q6 on the new Gold (first rows go to the log).
* mark_processed    records the files only after the questions succeeded, so a failed run is retried on the next tick.

The pipeline scripts run with the project's own Python (venv/bin/python, with PySpark and Delta), not with
Airflow's, so the two environments never clash. Override with LAKEHOUSE_PYTHON.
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
CHECK_EVERY = os.environ.get("LAKEHOUSE_CHECK_SCHEDULE", "*/5 * * * *")  # how often data/raw is checked
POOL = "lakehouse_serial"  # one-slot pool, created by airflow/run_airflow.sh


@dag(
    dag_id="lakehouse_raw_to_gold",
    description="New file in data/raw -> Bronze -> Silver -> Gold",
    schedule=CHECK_EVERY,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,  # one pipeline at a time: the Delta tables are written in place
    # POOL: one slot shared with lakehouse_raw_to_bigquery, so only one task of either DAG runs at a time.
    # weight_rule="upstream": a run that has started finishes before the other pipeline's first task begins.
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2), "pool": POOL, "weight_rule": "upstream"},
    tags=["lakehouse"],
)
def lakehouse_raw_to_gold():
    @task
    def detect_new_files() -> dict:
        pending = raw_watch.find_pending()
        if not pending:
            raise AirflowSkipException("No new or changed files in data/raw.")
        print("New or changed raw files:", ", ".join(pending))
        return pending

    @task(execution_timeout=timedelta(hours=4))
    def bronze_ingest(files: dict) -> None:
        for rel in files:
            print(f"--- Bronze: {rel}", flush=True)
            # capture the output: Airflow's log only records Python's own prints, not a child process's
            proc = subprocess.run(
                [PYTHON, str(PROJECT_ROOT / "pipelines" / "m1_raw_to_bronze.py"), rel],
                cwd=PROJECT_ROOT, capture_output=True, text=True,
            )
            print(proc.stdout)
            if proc.returncode != 0:
                # the real error is above the Java stack frames: drop the "\tat ..." lines before cutting the tail
                err = "\n".join(l for l in proc.stderr.splitlines() if l.strip() and not l.lstrip().startswith("at "))
                print(err[-3000:])
                raise RuntimeError(f"Bronze ingestion of {rel} failed (exit {proc.returncode}); see the output above.")

    silver = BashOperator(
        task_id="silver",
        bash_command=f'cd "{PROJECT_ROOT}" && "{PYTHON}" pipelines/m2_bronze_to_silver.py',
        execution_timeout=timedelta(hours=4),
    )
    gold = BashOperator(
        task_id="gold",
        bash_command=f'cd "{PROJECT_ROOT}" && "{PYTHON}" pipelines/m2_silver_to_gold.py',
        execution_timeout=timedelta(hours=4),
    )

    # Runs the six business-question queries (Q1-Q6) on the rebuilt Gold tables and prints the first rows of each
    # to the task log (20 per table here; the UI shows up to 500).
    questions = BashOperator(
        task_id="questions",
        bash_command=f'cd "{PROJECT_ROOT}" && LAKEHOUSE_ANSWER_ROWS=20 "{PYTHON}" pipelines/m2_answer_questions.py',
        execution_timeout=timedelta(hours=1),
    )

    @task
    def mark_processed(files: dict) -> None:
        raw_watch.mark_processed(files)
        print("Recorded as processed:", ", ".join(files))

    found = detect_new_files()
    ingested = bronze_ingest(found)
    ingested >> silver >> gold >> questions >> mark_processed(found)


lakehouse_raw_to_gold()
