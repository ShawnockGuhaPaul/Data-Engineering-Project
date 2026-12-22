"""
Shared helpers for the Silver and Gold pipelines (paths, Spark session, Delta writes,
validation-rule splitting).
"""

import os
import sys
from pathlib import Path

# Ensure Spark workers use the exact same Python interpreter as the driver
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parent.parent
# LAKEHOUSE_DATA_DIR / LAKEHOUSE_RAW_DIR let tests run against a scratch copy instead of ./data.
DATA_DIR = Path(os.environ.get("LAKEHOUSE_DATA_DIR", ROOT / "data"))
RAW_DIR = Path(os.environ.get("LAKEHOUSE_RAW_DIR", DATA_DIR / "raw"))
BRONZE_DIR = DATA_DIR / "bronze_delta"
SILVER_DIR = DATA_DIR / "silver_delta"
GOLD_DIR = DATA_DIR / "gold_delta"


def build_spark(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        # Fewer parallel tasks = less memory held at once (each holds writer buffers and
        # dedupe state); the OS kills the JVM when it outgrows the machine.
        .master(f"local[{os.environ.get('LAKEHOUSE_SPARK_CORES', '3')}]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", str((DATA_DIR / "_warehouse").resolve()))
        # Timestamps are stored as UTC instants; local wall-clock columns are explicit.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        # Shuffle/spill files go on the data disk: /tmp is RAM-backed (small) on WSL.
        .config("spark.local.dir", str((DATA_DIR / "_spark_tmp").resolve()))
        .config("spark.driver.memory", os.environ.get("LAKEHOUSE_SPARK_MEM", "4g"))
        .config("spark.sql.shuffle.partitions", os.environ.get("LAKEHOUSE_SHUFFLE_PARTITIONS", "64"))
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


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
