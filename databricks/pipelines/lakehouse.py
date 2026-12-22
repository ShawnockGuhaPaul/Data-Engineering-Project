"""
Shared helpers for the Databricks pipeline (paths, Spark session, Delta writes, validation-rule splitting).

This is the Databricks version of pipelines/lakehouse.py. It runs as a serverless job: the Spark session and
Delta are provided by the platform, and the data lives in Unity Catalog Volumes:
    /Volumes/<catalog>/<schema>/raw    uploaded raw files
    /Volumes/<catalog>/<schema>/lake   bronze_delta/, silver_delta/, gold_delta/
"""

import os
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

_VOLUMES = f"/Volumes/{os.environ.get('LAKEHOUSE_CATALOG', 'workspace')}/{os.environ.get('LAKEHOUSE_SCHEMA', 'lakehouse')}"
DATA_DIR = Path(os.environ.get("LAKEHOUSE_DATA_DIR", f"{_VOLUMES}/lake"))
RAW_DIR = Path(os.environ.get("LAKEHOUSE_RAW_DIR", f"{_VOLUMES}/raw"))
BRONZE_DIR = DATA_DIR / "bronze_delta"
SILVER_DIR = DATA_DIR / "silver_delta"
GOLD_DIR = DATA_DIR / "gold_delta"


def build_spark(app_name: str) -> SparkSession:
    """The session Databricks provides (serverless); app_name is kept so the scripts match the local ones."""
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")  # timestamps are stored as UTC instants
    return spark


def stop_spark(spark: SparkSession) -> None:
    """The Databricks session belongs to the platform: nothing to stop."""


def json_rows(df: DataFrame, limit: int | None = None) -> list[str]:
    """Rows as JSON strings (makes timestamps and decimals JSON-safe)."""
    if limit is not None:
        df = df.limit(limit)
    # serverless (Spark Connect) has no RDD-based toJSON
    return [r[0] for r in df.select(F.to_json(F.struct(*df.columns))).collect()]


def read_bronze(spark: SparkSession, table: str) -> DataFrame | None:
    """Read one Bronze Delta table (None if it has not been ingested yet)."""
    path = BRONZE_DIR / table
    if not (path / "_delta_log").exists():
        return None
    return spark.read.format("delta").load(str(path))


def ensure_cols(df: DataFrame, names: list[str]) -> DataFrame:
    """Add optional source columns that older files may lack, as null strings."""
    for name in names:
        if name not in df.columns:
            df = df.withColumn(name, F.lit(None).cast("string"))
    return df


def try_cast(col_name: str, sql_type: str) -> Column:
    """Cast that yields NULL instead of failing (Spark 4 runs in ANSI mode by default)."""
    return F.expr(f"try_cast(`{col_name}` as {sql_type})")


def merge_into(
    spark: SparkSession,
    df: DataFrame,
    path: Path,
    keys: list[str],
    partition_by: list[str] | None = None,
) -> None:
    """Idempotent upsert: re-running with the same input leaves the table unchanged."""
    if DeltaTable.isDeltaTable(spark, str(path)):
        cond = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys)
        (
            DeltaTable.forPath(spark, str(path))
            .alias("t")
            .merge(df.alias("s"), cond)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        writer = df.write.format("delta")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(str(path))


def overwrite(df: DataFrame, path: Path) -> None:
    """Full rebuild of a derived table (idempotent because the input is the full source)."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(path))
    )


def apply_rules(df: DataFrame, rules: dict[str, Column], out_col: str = "_violations") -> DataFrame:
    """Add `out_col`, an array of the names of every rule the row breaks."""
    flags = [F.when(F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in rules.items()]
    return df.withColumn(out_col, F.array_compact(F.array(*flags)))


def replace_where(spark: SparkSession, df: DataFrame, path: Path, predicate: str) -> None:
    """Replace only the rows matching `predicate` (used for per-source quarantine rebuilds)."""
    if DeltaTable.isDeltaTable(spark, str(path)):
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", predicate)
            .save(str(path))
        )
    else:
        df.write.format("delta").save(str(path))


def to_quarantine(bad: DataFrame, source: str) -> DataFrame:
    """Shape rejected rows for silver.quarantine (needs _raw_payload, _violations, lineage cols)."""
    return bad.select(
        F.sha2(F.concat_ws("|", F.lit(source), F.col("_raw_payload")), 256).alias("record_id"),
        F.lit(source).alias("source"),
        F.concat_ws(",", F.col("_violations")).alias("rule_names"),
        F.col("_raw_payload").alias("raw_payload"),
        F.col("_batch_id"),
        F.col("_source_file"),
        F.current_timestamp().alias("quarantined_at"),
    ).dropDuplicates(["record_id"])
