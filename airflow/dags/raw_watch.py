"""
Finds new or changed files in data/raw for the Airflow DAG (no Spark or Airflow imports, so it is easy to test).

A file counts as "new" when its name matches a Bronze source and its size or modified time differs from what
was recorded after the last successful run (data/_airflow/processed_files.json). Files modified in the last
STABLE_SECONDS are left for the next run, so a file that is still being copied is never read half-written.
"""

import json
import os
import re
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
STATE_FILE = PROJECT_ROOT / "data" / "_airflow" / "processed_files.json"
STABLE_SECONDS = int(os.environ.get("LAKEHOUSE_STABLE_SECONDS", "60"))

# Same file-name rules as SOURCES in pipelines/m1_raw_to_bronze.py (keep the two in step).
SUPPORTED = re.compile(
    r"yellow_tripdata|nyc_yellow|green_tripdata|high_volume|fhvhv|taxi_zone_lookup|^train\.csv$"
)
SUFFIXES = {".parquet", ".csv"}


def _state_path(state_name: str | None) -> Path:
    """Each pipeline keeps its own record, so the local and the BigQuery DAG see new files independently."""
    return STATE_FILE.with_name(state_name) if state_name else STATE_FILE


def _load(state_name: str | None = None) -> dict:
    try:
        data = json.loads(_state_path(state_name).read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def find_pending(now: float | None = None, state_name: str | None = None) -> dict[str, dict]:
    """{path relative to data/raw: {size, mtime}} for every supported file that is new or changed and stable."""
    now = time.time() if now is None else now
    done = _load(state_name)
    pending: dict[str, dict] = {}
    if not RAW_DIR.exists():
        return pending
    for p in sorted(RAW_DIR.rglob("*")):
        if not p.is_file() or p.suffix.lower() not in SUFFIXES or not SUPPORTED.search(p.name.lower()):
            continue
        st = p.stat()
        if now - st.st_mtime < STABLE_SECONDS:
            continue  # still being written
        rel = p.relative_to(RAW_DIR).as_posix()
        snap = {"size": st.st_size, "mtime": int(st.st_mtime)}
        if done.get(rel) != snap:
            pending[rel] = snap
    return pending


def mark_processed(files: dict[str, dict], state_name: str | None = None) -> None:
    """Record the files as done (called only after Bronze, Silver and Gold all succeeded)."""
    path = _state_path(state_name)
    state = _load(state_name)
    state.update(files)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2), encoding="utf-8")
    tmp.replace(path)
