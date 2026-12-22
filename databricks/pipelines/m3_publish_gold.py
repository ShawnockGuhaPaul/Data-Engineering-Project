"""
Publish step of the Databricks job: register the Gold aggregate and dimension tables as Unity Catalog tables
(workspace.lakehouse.agg_*, workspace.lakehouse.dim_*), so the SQL warehouse, the AI/BI dashboard and plain
SQL can use them by name. The big fact tables stay as Delta folders in the lake Volume.

Full refresh each run (CREATE OR REPLACE): the Gold folders are themselves a full rebuild.
"""

import os

from lakehouse import GOLD_DIR, build_spark, stop_spark

CATALOG = os.environ.get("LAKEHOUSE_CATALOG", "workspace")
SCHEMA = os.environ.get("LAKEHOUSE_SCHEMA", "lakehouse")
PUBLISH_PREFIXES = ("agg_", "dim_")


def main() -> None:
    spark = build_spark("RideSharingLakehouse-Publish")
    try:
        tables = sorted(
            p for p in GOLD_DIR.iterdir()
            if p.is_dir() and p.name.startswith(PUBLISH_PREFIXES) and (p / "_delta_log").exists()
        )
        if not tables:
            raise RuntimeError(f"No Gold agg_/dim_ tables found in {GOLD_DIR}: run the gold step first.")
        for p in tables:
            target = f"`{CATALOG}`.`{SCHEMA}`.`{p.name}`"
            spark.sql(f"CREATE OR REPLACE TABLE {target} AS SELECT * FROM delta.`{p}`")
            print(f"{target}: {spark.table(target).count()} rows")
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
