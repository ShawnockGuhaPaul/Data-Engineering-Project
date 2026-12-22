"""
Bronze -> Silver.

Types, validates and de-duplicates every Bronze source. Each row either lands in a Silver
table or in slv_quarantine with the names of the rules it broke - nothing is silently dropped.

Two kinds of problem (see docs/new_data_model_q1_q6.md, section 5):
  * hard rules  - the row is unusable      -> slv_quarantine
  * soft rules  - the row is usable, a value is suspect -> kept, rule name added to `dq_flags`

Silver tables are rebuilt in full from Bronze on every run (idempotent: same Bronze in, same
Silver out). The quarantine table is replaced per source, so a source that is skipped keeps
its earlier rejects.

Usage (from the project root):
    venv/bin/python pipelines/m2_bronze_to_silver.py
"""

import json

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lakehouse import (
    SILVER_DIR,
    apply_rules,
    build_spark,
    ensure_cols,
    overwrite,
    read_bronze,
    stop_spark,
    replace_where,
    to_quarantine,
    try_cast,
)

NYC_TZ = "America/New_York"
PORTO_TZ = "Europe/Lisbon"
PORTO_POINT_SECONDS = 15  # Porto GPS fixes are 15 s apart; POLYLINE has no per-point time

# Rough bounding box around Porto, used to reject stray GPS fixes.
PORTO_LON = (-8.8, -8.4)
PORTO_LAT = (40.9, 41.4)

# license number -> service name (only HV0003 and HV0005 appear in the 2026 data)
HVFHV_SERVICES = {"HV0002": "juno", "HV0003": "uber", "HV0004": "via", "HV0005": "lyft"}

# TLC payment_type codes; -1 is used for sources that have no payment type.
PAYMENT_TYPES = [
    (-1, "Not recorded", False),
    (0, "Flex fare trip", False),
    (1, "Credit card", False),
    (2, "Cash", False),
    (3, "No charge", True),
    (4, "Dispute", True),
    (5, "Unknown", False),
    (6, "Voided trip", True),
]

HVFHV_FEE_COLS = ["tolls", "bcf", "sales_tax", "congestion_surcharge", "airport_fee", "cbd_congestion_fee"]


def with_raw_payload(df: DataFrame) -> DataFrame:
    """Keep the untouched source row as JSON so quarantined rows can be inspected/replayed."""
    raw_cols = [c for c in df.columns if not c.startswith("_")]
    return df.withColumn("_raw_payload", F.to_json(F.struct(*raw_cols)))


def file_month(df: DataFrame) -> DataFrame:
    """'2026-01' parsed from the file name (2026-01 or 2026_01), or '' when the name has none."""
    base = F.regexp_extract("_source_file", r"([^/]+)$", 1)
    month = F.regexp_replace(F.regexp_extract(base, r"(\d{4})[-_](\d{2})", 0), "_", "-")
    return df.withColumn("_file_month", month)


def haversine_km(lat1, lon1, lat2, lon2):
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = F.sin(dlat / 2) ** 2 + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2
    return 2 * 6371.0088 * F.asin(F.sqrt(a))


def counts(checked: DataFrame) -> dict:
    """One pass over a checked frame: total rows and rows without a hard violation."""
    r = checked.agg(
        F.count("*").alias("n"),
        F.sum(F.when(F.size("_violations") == 0, 1).otherwise(0)).alias("valid"),
    ).first()
    n, valid = int(r.n or 0), int(r.valid or 0)
    return {"bronze_rows": n, "valid_rows": valid, "rejected_rows": n - valid}


# --------------------------------------------------------------------------- references
def build_refs(spark: SparkSession) -> None:
    pay = spark.createDataFrame(
        PAYMENT_TYPES, "payment_type int, payment_type_name string, is_failed boolean"
    )
    overwrite(pay, SILVER_DIR / "ref_payment_type")
    svc = spark.createDataFrame(
        list(HVFHV_SERVICES.items()), "license_num string, service string"
    )
    overwrite(svc, SILVER_DIR / "ref_hvfhv_service")
    print(json.dumps({"table": "silver.ref_payment_type", "rows": len(PAYMENT_TYPES)}))
    print(json.dumps({"table": "silver.ref_hvfhv_service", "rows": len(HVFHV_SERVICES)}))


# --------------------------------------------------------------------------- zones
def build_zones(spark: SparkSession) -> list[int]:
    bronze = read_bronze(spark, "brz_zone_lookup")
    if bronze is None:
        print(json.dumps({"table": "silver.slv_zone_nyc", "status": "skipped (no bronze)"}))
        return []
    zones = (
        bronze.select(
            try_cast("LocationID", "int").alias("location_id"),
            F.trim("Borough").alias("borough"),
            F.trim("Zone").alias("zone_name"),
            F.trim("service_zone").alias("service_zone"),
        )
        .where(F.col("location_id").isNotNull())
        .dropDuplicates(["location_id"])
    )
    # TLC reserves 264/265 for unknown locations. The real lookup has them; add them only if missing.
    have = {r.location_id for r in zones.collect()}
    extra = [r for r in [(264, "Unknown", "Unknown", "N/A"), (265, "N/A", "Outside of NYC", "N/A")] if r[0] not in have]
    if extra:
        zones = zones.unionByName(spark.createDataFrame(extra, zones.schema))
    overwrite(zones, SILVER_DIR / "slv_zone_nyc")
    ids = sorted(have | {r[0] for r in extra})
    print(json.dumps({"table": "silver.slv_zone_nyc", "rows": len(ids)}))
    return ids


# --------------------------------------------------------------------------- yellow + green
def taxi_source(spark: SparkSession, table: str, service: str, pickup_col: str, dropoff_col: str,
                zone_ids: list[int]):
    bronze = read_bronze(spark, table)
    if bronze is None:
        print(json.dumps({"table": f"silver.slv_taxi_trip ({service})", "status": "skipped (no bronze)"}))
        return None

    cols = [pickup_col, dropoff_col, "PULocationID", "DOLocationID", "trip_distance",
            "payment_type", "fare_amount", "tip_amount", "total_amount"]
    df = file_month(with_raw_payload(ensure_cols(bronze, cols)))
    str_cols = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols if c != "tip_amount"]

    typed = (
        df.withColumn("trip_id", F.sha2(F.concat_ws("|", F.lit(service), *str_cols), 256))
        .withColumn("service", F.lit(service))
        .withColumn("pickup_ts_local", try_cast(pickup_col, "timestamp"))
        .withColumn("dropoff_ts_local", try_cast(dropoff_col, "timestamp"))
        .withColumn("pu_location_id", try_cast("PULocationID", "int"))
        .withColumn("do_location_id", try_cast("DOLocationID", "int"))
        .withColumn("payment_type_i", try_cast("payment_type", "int"))
        .withColumn("trip_distance_mi", try_cast("trip_distance", "double"))
        .withColumn("fare_amount_d", try_cast("fare_amount", "decimal(12,2)"))
        .withColumn("tip_amount_d", try_cast("tip_amount", "decimal(12,2)"))
        .withColumn("total_amount_d", try_cast("total_amount", "decimal(12,2)"))
    )
    hard = {
        "missing_pickup_ts": F.col("pickup_ts_local").isNull(),
        "missing_dropoff_ts": F.col("dropoff_ts_local").isNull(),
        "missing_zone": F.col("pu_location_id").isNull() | F.col("do_location_id").isNull(),
        "bad_time_order": F.col("dropoff_ts_local") <= F.col("pickup_ts_local"),
        "distance_over_200": F.col("trip_distance_mi") > 200,
        "out_of_period": (F.col("_file_month") != "")
        & (F.date_format("pickup_ts_local", "yyyy-MM") != F.col("_file_month")),
    }
    if zone_ids:
        hard["unknown_zone"] = (
            F.col("pu_location_id").isNotNull() & ~F.col("pu_location_id").isin(zone_ids)
        ) | (F.col("do_location_id").isNotNull() & ~F.col("do_location_id").isin(zone_ids))
    soft = {
        "missing_distance": F.col("trip_distance_mi").isNull(),
        "zero_distance": F.col("trip_distance_mi") <= 0,
        "missing_amount": F.col("fare_amount_d").isNull() | F.col("total_amount_d").isNull(),
        "non_positive_amount": (F.col("fare_amount_d") <= 0) | (F.col("total_amount_d") <= 0),
    }
    checked = apply_rules(apply_rules(typed, hard), soft, "dq_flags")
    good = checked.where(F.size("_violations") == 0).select(
        "trip_id",
        "service",
        "pickup_ts_local",
        "dropoff_ts_local",
        F.to_date("pickup_ts_local").alias("pickup_date"),
        "pu_location_id",
        "do_location_id",
        F.col("payment_type_i").alias("payment_type"),
        "trip_distance_mi",
        F.col("fare_amount_d").alias("fare_amount"),
        F.col("tip_amount_d").alias("tip_amount"),
        F.col("total_amount_d").alias("total_amount"),
        (F.unix_timestamp("dropoff_ts_local") - F.unix_timestamp("pickup_ts_local")).alias("duration_s"),
        "dq_flags",
    )
    bad = to_quarantine(checked.where(F.size("_violations") > 0), f"taxi_{service}")
    return good, bad, checked, service


def build_taxi(spark: SparkSession, zone_ids: list[int]) -> list[DataFrame]:
    parts = [
        taxi_source(spark, "brz_yellow_trips", "yellow", "tpep_pickup_datetime", "tpep_dropoff_datetime", zone_ids),
        taxi_source(spark, "brz_green_trips", "green", "lpep_pickup_datetime", "lpep_dropoff_datetime", zone_ids),
    ]
    parts = [p for p in parts if p is not None]
    if not parts:
        return [], []
    good = parts[0][0]
    for p in parts[1:]:
        good = good.unionByName(p[0])
    good = good.dropDuplicates(["trip_id"])
    overwrite_partitioned(good, "slv_taxi_trip", "pickup_date")
    for _, _, checked, service in parts:
        print(json.dumps({"table": f"silver.slv_taxi_trip ({service})", **counts(checked)}))
    return [p[1] for p in parts], [f"taxi_{p[3]}" for p in parts]


# --------------------------------------------------------------------------- HVFHV
def build_hvfhv(spark: SparkSession, zone_ids: list[int]):
    bronze = read_bronze(spark, "brz_hvfhv_trips")
    if bronze is None:
        print(json.dumps({"table": "silver.slv_hvfhv_trip", "status": "skipped (no bronze)"}))
        return [], []

    cols = [
        "hvfhs_license_num", "dispatching_base_num", "request_datetime", "on_scene_datetime",
        "pickup_datetime", "dropoff_datetime", "PULocationID", "DOLocationID", "trip_miles",
        "trip_time", "base_passenger_fare", *HVFHV_FEE_COLS, "tips", "driver_pay",
        "shared_request_flag", "shared_match_flag", "wav_request_flag", "wav_match_flag",
    ]
    df = file_month(with_raw_payload(ensure_cols(bronze, cols)))
    hash_cols = ["hvfhs_license_num", "request_datetime", "pickup_datetime", "dropoff_datetime",
                 "PULocationID", "DOLocationID", "trip_miles", "base_passenger_fare", "driver_pay"]
    service_map = F.create_map(*[F.lit(x) for kv in HVFHV_SERVICES.items() for x in kv])
    dec = lambda c: try_cast(c, "decimal(12,2)")  # noqa: E731
    fees = F.lit(0).cast("decimal(12,2)")
    for c in HVFHV_FEE_COLS:
        fees = fees + F.coalesce(dec(c), F.lit(0).cast("decimal(12,2)"))

    typed = (
        df.withColumn("trip_id", F.sha2(F.concat_ws("|", *[
            F.coalesce(F.col(c).cast("string"), F.lit("")) for c in hash_cols]), 256))
        .withColumn("service", F.coalesce(service_map[F.col("hvfhs_license_num")], F.lit("hvfhv_other")))
        .withColumn("base_num", F.col("dispatching_base_num"))
        .withColumn("request_ts_local", try_cast("request_datetime", "timestamp"))
        .withColumn("on_scene_ts_local", try_cast("on_scene_datetime", "timestamp"))
        .withColumn("pickup_ts_local", try_cast("pickup_datetime", "timestamp"))
        .withColumn("dropoff_ts_local", try_cast("dropoff_datetime", "timestamp"))
        .withColumn("pu_location_id", try_cast("PULocationID", "int"))
        .withColumn("do_location_id", try_cast("DOLocationID", "int"))
        .withColumn("trip_distance_mi", try_cast("trip_miles", "double"))
        .withColumn("trip_time_s", try_cast("trip_time", "long"))
        .withColumn("base_fare_d", dec("base_passenger_fare"))
        .withColumn("tips_d", dec("tips"))
        .withColumn("driver_pay_d", dec("driver_pay"))
        .withColumn("rider_fees_amount", fees)
    )
    hard = {
        "missing_pickup_ts": F.col("pickup_ts_local").isNull(),
        "missing_dropoff_ts": F.col("dropoff_ts_local").isNull(),
        "missing_zone": F.col("pu_location_id").isNull() | F.col("do_location_id").isNull(),
        "bad_time_order": F.col("dropoff_ts_local") <= F.col("pickup_ts_local"),
        "distance_over_200": F.col("trip_distance_mi") > 200,
        "out_of_period": (F.col("_file_month") != "")
        & (F.date_format("pickup_ts_local", "yyyy-MM") != F.col("_file_month")),
    }
    if zone_ids:
        hard["unknown_zone"] = (
            F.col("pu_location_id").isNotNull() & ~F.col("pu_location_id").isin(zone_ids)
        ) | (F.col("do_location_id").isNotNull() & ~F.col("do_location_id").isin(zone_ids))
    soft = {
        "missing_distance": F.col("trip_distance_mi").isNull(),
        "zero_distance": F.col("trip_distance_mi") <= 0,
        "missing_amount": F.col("base_fare_d").isNull(),
        "non_positive_amount": (F.col("base_fare_d") <= 0) | (F.col("driver_pay_d") < 0),
        "request_after_pickup": F.col("request_ts_local") > F.col("pickup_ts_local"),
        "on_scene_before_request": F.col("on_scene_ts_local") < F.col("request_ts_local"),
        "on_scene_after_pickup": F.col("on_scene_ts_local") > F.col("pickup_ts_local"),
    }
    checked = apply_rules(apply_rules(typed, hard), soft, "dq_flags")
    ok = lambda flag: ~F.array_contains("dq_flags", flag)  # noqa: E731
    secs = lambda a, b: F.unix_timestamp(a) - F.unix_timestamp(b)  # noqa: E731
    flag = lambda c: F.when(F.col(c) == "Y", True).when(F.col(c) == "N", False)  # noqa: E731
    good = (
        checked.where(F.size("_violations") == 0)
        .select(
            "trip_id",
            "service",
            "base_num",
            "request_ts_local",
            "on_scene_ts_local",
            "pickup_ts_local",
            "dropoff_ts_local",
            F.to_date("pickup_ts_local").alias("pickup_date"),
            "pu_location_id",
            "do_location_id",
            "trip_distance_mi",
            F.coalesce(F.col("trip_time_s"), secs("dropoff_ts_local", "pickup_ts_local")).alias("duration_s"),
            # waits are NULL when the timestamps contradict each other (see the soft rules)
            F.when(ok("request_after_pickup"), secs("pickup_ts_local", "request_ts_local")).alias("wait_s"),
            F.when(ok("on_scene_before_request"), secs("on_scene_ts_local", "request_ts_local")).alias("driver_arrival_s"),
            F.when(ok("on_scene_after_pickup"), secs("pickup_ts_local", "on_scene_ts_local")).alias("boarding_wait_s"),
            F.col("base_fare_d").alias("base_passenger_fare"),
            "rider_fees_amount",
            F.col("tips_d").alias("tips"),
            F.col("driver_pay_d").alias("driver_pay"),
            flag("wav_request_flag").alias("wav_requested"),
            flag("wav_match_flag").alias("wav_matched"),
            flag("shared_request_flag").alias("shared_requested"),
            flag("shared_match_flag").alias("shared_matched"),
            "dq_flags",
        )
        .dropDuplicates(["trip_id"])
    )
    overwrite_partitioned(good, "slv_hvfhv_trip", "pickup_date")
    print(json.dumps({"table": "silver.slv_hvfhv_trip", **counts(checked)}))
    return [to_quarantine(checked.where(F.size("_violations") > 0), "hvfhv")], ["hvfhv"]


# --------------------------------------------------------------------------- Porto
def build_porto(spark: SparkSession):
    bronze = read_bronze(spark, "brz_porto_trip")
    if bronze is None:
        print(json.dumps({"table": "silver.slv_porto_gps_point", "status": "skipped (no bronze)"}))
        return [], []

    df = with_raw_payload(ensure_cols(bronze, ["TRIP_ID", "TAXI_ID", "TIMESTAMP", "MISSING_DATA", "POLYLINE"]))
    typed = (
        df.withColumn("trip_id", F.col("TRIP_ID"))
        .withColumn("taxi_id", F.col("TAXI_ID"))
        .withColumn("start_ts", try_cast("TIMESTAMP", "bigint"))
        .withColumn("pts", F.from_json("POLYLINE", "array<array<double>>"))
    )
    trip_rules = {
        "missing_trip_or_taxi_id": F.col("trip_id").isNull() | F.col("taxi_id").isNull(),
        "missing_ts": F.col("start_ts").isNull(),
        "missing_data_flag": F.lower(F.col("MISSING_DATA")) == "true",
        "empty_polyline": F.col("pts").isNull() | (F.size("pts") == 0),
    }
    checked_trips = apply_rules(typed, trip_rules)
    bad_trips = to_quarantine(checked_trips.where(F.size("_violations") > 0), "porto_trip")

    # One row per GPS point: the trip's start time plus 15 s per position in POLYLINE.
    pts = (
        checked_trips.where(F.size("_violations") == 0)
        .select("trip_id", "taxi_id", "start_ts", "_batch_id", "_source_file",
                F.posexplode("pts").alias("point_seq", "pt"))
        .select(
            "trip_id", "taxi_id", "point_seq", "_batch_id", "_source_file",
            F.timestamp_seconds(F.col("start_ts") + F.col("point_seq") * PORTO_POINT_SECONDS).alias("ts_utc"),
            F.col("pt")[0].alias("lon"),
            F.col("pt")[1].alias("lat"),
        )
        .withColumn("_raw_payload", F.to_json(F.struct("trip_id", "taxi_id", "point_seq", "lon", "lat")))
    )
    point_rules = {
        "null_island_coordinates": (F.col("lon") == 0) & (F.col("lat") == 0),
        "outside_porto": F.col("lon").isNull()
        | F.col("lat").isNull()
        | ~F.col("lon").between(*PORTO_LON)
        | ~F.col("lat").between(*PORTO_LAT),
    }
    checked_pts = apply_rules(pts, point_rules)
    good_pts = (
        checked_pts.where(F.size("_violations") == 0)
        .select(
            "trip_id", "taxi_id", "point_seq", "ts_utc",
            F.to_date(F.from_utc_timestamp("ts_utc", PORTO_TZ)).alias("point_date"),
            "lon", "lat",
        )
        .dropDuplicates(["trip_id", "taxi_id", "point_seq"])
    )
    overwrite_partitioned(good_pts, "slv_porto_gps_point", "point_date")
    bad_pts = to_quarantine(checked_pts.where(F.size("_violations") > 0), "porto_point")

    trip_stats = checked_trips.agg(
        F.count("*").alias("n"), F.sum(F.when(F.size("_violations") == 0, 1).otherwise(0)).alias("valid")
    ).first()
    points = spark.read.format("delta").load(str(SILVER_DIR / "slv_porto_gps_point"))
    print(json.dumps({
        "table": "silver.slv_porto_gps_point",
        "bronze_trips": int(trip_stats.n or 0),
        "rejected_trips": int(trip_stats.n or 0) - int(trip_stats.valid or 0),
        "points": points.count(),
    }))

    # Trip summary rebuilt from the full points table each run.
    w = Window.partitionBy("trip_id", "taxi_id").orderBy("point_seq")
    steps = points.withColumn(
        "step_km", haversine_km(F.lag("lat").over(w), F.lag("lon").over(w), F.col("lat"), F.col("lon"))
    )
    trips = steps.groupBy("trip_id", "taxi_id").agg(
        F.min("ts_utc").alias("start_ts_utc"),
        F.max("ts_utc").alias("end_ts_utc"),
        F.count("*").alias("n_points"),
        F.min_by("lon", "point_seq").alias("start_lon"),
        F.min_by("lat", "point_seq").alias("start_lat"),
        F.max_by("lon", "point_seq").alias("end_lon"),
        F.max_by("lat", "point_seq").alias("end_lat"),
        F.coalesce(F.sum("step_km"), F.lit(0.0)).alias("distance_km"),
    )
    trips = trips.select(
        "trip_id", "taxi_id",
        F.from_utc_timestamp("start_ts_utc", PORTO_TZ).alias("start_ts_local"),
        F.from_utc_timestamp("end_ts_utc", PORTO_TZ).alias("end_ts_local"),
        "start_lon", "start_lat", "end_lon", "end_lat", "distance_km",
        (F.unix_timestamp("end_ts_utc") - F.unix_timestamp("start_ts_utc")).alias("duration_s"),
        # A trip needs two points to have a duration and distance; single-point trips stay visible but flagged.
        (F.col("n_points") >= 2).alias("is_complete"),
    )
    overwrite(trips, SILVER_DIR / "slv_porto_trip")
    t = spark.read.format("delta").load(str(SILVER_DIR / "slv_porto_trip"))
    print(json.dumps({
        "table": "silver.slv_porto_trip",
        "rows": t.count(),
        "incomplete_trips": t.where(~F.col("is_complete")).count(),
    }))
    return [bad_trips, bad_pts], ["porto_trip", "porto_point"]


def overwrite_partitioned(df: DataFrame, table: str, partition_col: str) -> None:
    # Repartition by the partition column first: otherwise every task holds one open Parquet writer (with its
    # buffers) for EVERY date in the data, and the Java process runs out of memory. Now each task writes few dates.
    (
        df.repartition(F.col(partition_col))
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy(partition_col)
        .save(str(SILVER_DIR / table))
    )


# --------------------------------------------------------------------------- main
def main() -> None:
    spark = build_spark("RideSharingLakehouse-Silver")
    try:
        build_refs(spark)
        zone_ids = build_zones(spark)
        rejected: list[DataFrame] = []
        sources: list[str] = []
        for bad, srcs in (build_taxi(spark, zone_ids), build_hvfhv(spark, zone_ids), build_porto(spark)):
            rejected += bad
            sources += srcs
        if rejected:
            all_bad = rejected[0]
            for r in rejected[1:]:
                all_bad = all_bad.unionByName(r)
            predicate = "source IN (" + ", ".join(f"'{s}'" for s in sources) + ")"
            replace_where(spark, all_bad, SILVER_DIR / "slv_quarantine", predicate)
        if (SILVER_DIR / "slv_quarantine").exists():
            q = spark.read.format("delta").load(str(SILVER_DIR / "slv_quarantine"))
            print(json.dumps({"table": "silver.slv_quarantine", "total_rows": q.count()}))
            q.groupBy("source", "rule_names").count().orderBy("source", "rule_names").show(50, truncate=False)
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
