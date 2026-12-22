"""
Create (or find) the Databricks Genie space the "Ask" tab talks to.

Genie answers plain-language questions over Unity Catalog tables: here the Gold tables the Databricks job publishes
(workspace.lakehouse.agg_* and dim_*). Run once, from the project root:

    python databricks/create_genie_space.py

Settings (.env): DATABRICKS_HOST, DATABRICKS_TOKEN; optional DATABRICKS_WAREHOUSE_ID, LAKEHOUSE_CATALOG,
LAKEHOUSE_SCHEMA. It prints the space id; put DATABRICKS_GENIE_SPACE_ID=<id> in .env (the server also finds the
space by its title if you do not).
"""

import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path

TITLE = "Ride-sharing lakehouse"
DESCRIPTION = (
    "Ask questions about NYC taxi / Uber / Lyft trips and Porto taxi GPS trips: revenue, demand and supply, "
    "vehicle utilisation, waiting times, unmatched requests and payment mix."
)

INSTRUCTIONS = """\
The data is a ride-sharing lakehouse. All tables are Gold-layer summaries.
- agg_zone_hour: trips, revenue, distance, duration and wait sums by city, service, pickup zone and pickup hour. Sums and counts only:
  compute averages as sum / count (average fare = sum_fare_amount / revenue_trips; average wait in minutes = sum_wait_s / wait_trips / 60).
  Wait times and the WAV / shared-ride columns exist for Uber and Lyft only; Porto has no fare or wait data.
- agg_demand_supply_zone_hour: demand requests and estimated supply by zone and hour (demand_per_supply).
- agg_vehicle_day: trips, busy time, driver pay, utilisation and earnings per vehicle per day.
- agg_payment_day: trips, revenue and share of trips by payment type per day.
- dim_zone (zone_key -> zone_name, area/borough), dim_payment_type, dim_vehicle, dim_date, dim_hour: join the *_key columns to get readable names.
  Join agg_zone_hour.pickup_zone_key to dim_zone.zone_key, *_date_key to dim_date.date_key, payment_type_key to dim_payment_type.payment_type_key.
- city_key is NYC or POR (Porto). service_key is yellow, green, uber, lyft or porto_taxi. NYC data is 2026; Porto data is 2013-14.
Always answer with the exact numbers from the query and say which city or service they cover.
"""

SAMPLE_QUESTIONS = [
    "What are the top 10 pickup zones by revenue?",
    "How many trips were there per service?",
    "Which payment types are the most common and what is the share of failed payments?",
    "What is the average pickup wait time by service?",
    "Which zones have the highest demand per supply?",
]


def load_env() -> None:
    env_file = Path(__file__).resolve().parent.parent / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


load_env()
HOST = os.environ["DATABRICKS_HOST"].strip().rstrip("/")
TOKEN = os.environ["DATABRICKS_TOKEN"].strip()
CATALOG = os.environ.get("LAKEHOUSE_CATALOG", "workspace")
SCHEMA = os.environ.get("LAKEHOUSE_SCHEMA", "lakehouse")


def call(method: str, path: str, body: dict | None = None) -> dict:
    req = urllib.request.Request(
        HOST + path,
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"},
    )
    for attempt in range(4):
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                return json.loads(r.read().decode() or "{}")
        except urllib.error.HTTPError as e:
            raise SystemExit(f"{method} {path} -> {e.code}: {e.read().decode()[:700]}")
        except urllib.error.URLError:  # a dropped connection: try again
            if attempt == 3:
                raise
            time.sleep(2 * (attempt + 1))
    return {}


def add_instructions(space_id: str) -> None:
    """Store the table notes as the space's general instructions (once)."""
    if call("GET", f"/api/2.0/data-rooms/{space_id}/instructions").get("instructions"):
        print("Instructions are already stored.")
        return
    call("POST", f"/api/2.0/data-rooms/{space_id}/instructions", {
        "title": "General instructions",
        "content": INSTRUCTIONS,
        "instruction_type": "TEXT_INSTRUCTION",
    })
    print("Stored the general instructions.")


def main() -> None:
    warehouse = os.environ.get("DATABRICKS_WAREHOUSE_ID") or call("GET", "/api/2.0/sql/warehouses")["warehouses"][0]["id"]

    for space in call("GET", "/api/2.0/genie/spaces").get("spaces", []):
        if space.get("title") == TITLE:
            print(f"The space already exists: {space['space_id']}")
            add_instructions(space["space_id"])
            print(f"DATABRICKS_GENIE_SPACE_ID={space['space_id']}")
            return

    tables = call("GET", f"/api/2.1/unity-catalog/tables?catalog_name={CATALOG}&schema_name={SCHEMA}&max_results=200").get("tables", [])
    names = sorted(t["name"] for t in tables if t["name"].startswith(("agg_", "dim_")))
    if not names:
        raise SystemExit("No agg_/dim_ tables in Unity Catalog yet: run the Databricks job first.")
    identifiers = [f"{CATALOG}.{SCHEMA}.{n}" for n in names]
    print("Tables:", ", ".join(names))

    created = call("POST", "/api/2.0/data-rooms", {
        "display_name": TITLE,
        "description": DESCRIPTION,
        "warehouse_id": warehouse,
        "table_identifiers": identifiers,
        "run_as_type": "VIEWER",
    })
    space_id = created.get("space_id") or created.get("id")
    print("Created:", json.dumps(created)[:400])
    add_instructions(space_id)
    print(f"DATABRICKS_GENIE_SPACE_ID={space_id}")


if __name__ == "__main__":
    main()
