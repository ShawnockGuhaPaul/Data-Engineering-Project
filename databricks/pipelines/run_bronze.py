"""
Bronze step of the Databricks job.

    run_bronze.py <file>   ingest that one file from the raw Volume (skipped if the same content is already in Bronze)
    run_bronze.py          ingest every supported raw file that is not in Bronze yet (by name; nothing is hashed)

Runs on Databricks (serverless) against the Volumes workspace.lakehouse.raw and workspace.lakehouse.lake.
"""

import re
import sys

from lakehouse import RAW_DIR
from m1_raw_to_bronze import SOURCES, ingest_file_to_bronze, load_manifest

SUFFIXES = {".parquet", ".csv"}


def pending_files() -> list[str]:
    done = load_manifest()
    out = []
    for path in sorted(RAW_DIR.rglob("*")):
        if not path.is_file() or path.suffix.lower() not in SUFFIXES or path.name.startswith("."):
            continue
        if not any(re.search(pattern, path.name.lower()) for pattern, _, _ in SOURCES):
            continue
        rel = path.relative_to(RAW_DIR).as_posix()
        if rel not in done:
            out.append(rel)
    return out


if __name__ == "__main__":
    arg = (sys.argv[1] if len(sys.argv) > 1 else "").strip()
    files = [arg] if arg else pending_files()
    if not files:
        print("No new raw files: nothing to ingest.")
    for rel in files:
        print(f"--- Bronze: {rel}", flush=True)
        ingest_file_to_bronze(rel)
