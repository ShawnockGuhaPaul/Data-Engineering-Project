#!/usr/bin/env bash
# One-time install of Airflow into its own virtual environment (airflow/venv), using the official
# constraint file so the dependency versions are the tested set.
# Airflow 2.10.5 supports Python 3.8-3.12 only. If the system python3 is newer (e.g. 3.14), this script uses an
# installed python3.12/3.11/3.10, or downloads Python 3.12 with `uv` (no sudo needed).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
AIRFLOW_VERSION=2.10.5
VENV="$ROOT/airflow/venv"

supported() { "$1" -c 'import sys; sys.exit(0 if (3, 9) <= sys.version_info[:2] <= (3, 12) else 1)' 2>/dev/null; }

PY=""
for c in "${AIRFLOW_PYTHON:-}" python3.12 python3.11 python3.10 python3; do
  [ -n "$c" ] && command -v "$c" >/dev/null 2>&1 && supported "$c" && { PY="$(command -v "$c")"; break; }
done

rm -rf "$VENV"
if [ -n "$PY" ]; then
  "$PY" -m venv "$VENV"
else
  echo "No Python 3.9-3.12 found; getting Python 3.12 with uv..."
  if ! command -v uv >/dev/null 2>&1; then
    curl -LsSf https://astral.sh/uv/install.sh | sh
    export PATH="$HOME/.local/bin:$PATH"
  fi
  uv venv --python 3.12 "$VENV"
fi

PY_VERSION="$("$VENV/bin/python" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
if "$VENV/bin/python" -m pip --version >/dev/null 2>&1; then
  PIP=("$VENV/bin/python" -m pip)
else
  PIP=(uv pip install --python "$VENV/bin/python")   # uv venvs have no pip
fi

if [ "${PIP[0]}" = uv ]; then
  "${PIP[@]}" "apache-airflow==${AIRFLOW_VERSION}" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PY_VERSION}.txt"
else
  "${PIP[@]}" install --upgrade pip
  "${PIP[@]}" install "apache-airflow==${AIRFLOW_VERSION}" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PY_VERSION}.txt"
fi
echo "Airflow ${AIRFLOW_VERSION} installed (Python ${PY_VERSION}). Start it with: bash airflow/run_airflow.sh"
