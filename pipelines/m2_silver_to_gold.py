"""
Silver -> Gold (star schema).

Facts:       fct_trip (one row per trip, all services)
             fct_vehicle_activity_hour (one row per vehicle x zone x hour)
Dimensions:  dim_zone, dim_vehicle, dim_payment_type, dim_date, dim_hour
             (city_key and service_key are plain codes in the facts: 'NYC'/'POR', 'yellow', 'uber', ...)
Summaries:   agg_zone_hour (Q1, Q4, Q5), agg_demand_supply_zone_hour (Q2),
             agg_vehicle_day (Q3), agg_payment_day (Q6)

Everything is rebuilt in full from Silver on every run, so re-running is idempotent. Keys are
deterministic strings (e.g. 'NYC-161'), so rebuilt tables carry the same keys. Summary tables
store sums and counts only (never averages) so they can be rolled up correctly.

Design: docs/new_data_model_q1_q6.md

Usage (from the project root):
    venv/bin/python pipelines/m2_silver_to_gold.py
"""

import json

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lakehouse import GOLD_DIR, SILVER_DIR, build_spark

MILES_TO_KM = 1.609344
GRID_DEG = 0.01  # Porto has no zone map, so zones are ~1 km grid cells.
PORTO_TZ = "Europe/Lisbon"
PORTO_POINT_SECONDS = 15

FCT_TRIP_SCHEMA = {
    "trip_id": "string",
    "city_key": "string",
    "service_key": "string",
    "vehicle_key": "string",
    "pickup_zone_key": "string",
    "dropoff_zone_key": "string",
    "payment_type_key": "int",
    "pickup_date_key": "int",
    "pickup_hour_key": "int",
    "pickup_hour_ts": "timestamp",
    "request_hour_ts": "timestamp",
    "pickup_ts_local": "timestamp",
    "dropoff_ts_local": "timestamp",
    "distance_km": "double",
    "duration_s": "long",
    "wait_s": "long",
    "driver_arrival_s": "long",
    "boarding_wait_s": "long",
    # fare_amount: base fare. revenue_amount: what the rider paid in total
    # (taxi total_amount; HVFHV base fare + fees + tips). driver_pay: HVFHV only.
    "fare_amount": "double",
    "tip_amount": "double",
    "revenue_amount": "double",
    "driver_pay": "double",
    # HVFHV special requests (wheelchair / shared). Source of the Q5 proxy.
    "wav_requested": "boolean",
    "wav_matched": "boolean",
    "shared_requested": "boolean",
    "shared_matched": "boolean",
    "is_revenue_trip": "boolean",
    "dq_flags": "array<string>",
}

def silver(spark: SparkSession, name: str) -> DataFrame | None:
    path = SILVER_DIR / name
    if not (path / "_delta_log").exists():
        return None
    return spark.read.format("delta").load(str(path))


def fct_select(df: DataFrame, **cols) -> DataFrame:
    """Project to the unified fact schema, filling anything the source lacks with typed NULLs."""
    out = []
    for name, sql_type in FCT_TRIP_SCHEMA.items():
        expr = cols.get(name)
        if expr is None:
            expr = F.lit(None)
        out.append((F.col(expr) if isinstance(expr, str) else expr).cast(sql_type).alias(name))
    return df.select(*out)


def grid_key(lon, lat):
    return F.concat(
        F.lit("POR-"),
        F.floor(lon / GRID_DEG).cast("string"),
        F.lit("_"),
        F.floor(lat / GRID_DEG).cast("string"),
    )


def hour_cols(ts_col: str) -> dict:
    return {
        "pickup_date_key": F.date_format(ts_col, "yyyyMMdd"),
        "pickup_hour_key": F.hour(ts_col),
        "pickup_hour_ts": F.date_trunc("hour", ts_col),
    }


# --------------------------------------------------------------------------- fact: trips
def build_fct_trip(spark: SparkSession) -> DataFrame:
    parts: list[DataFrame] = []

    taxi = silver(spark, "slv_taxi_trip")
    if taxi is not None:
        parts.append(fct_select(
            taxi,
            trip_id="trip_id",
            city_key=F.lit("NYC"),
            service_key="service",
            vehicle_key=F.concat(F.lit("NYC-"), F.col("service"), F.lit("-fleet")),
            pickup_zone_key=F.concat(F.lit("NYC-"), F.col("pu_location_id")),
            dropoff_zone_key=F.concat(F.lit("NYC-"), F.col("do_location_id")),
            payment_type_key=F.coalesce(F.col("payment_type"), F.lit(-1)),
            request_hour_ts=F.date_trunc("hour", "pickup_ts_local"),
            pickup_ts_local="pickup_ts_local",
            dropoff_ts_local="dropoff_ts_local",
            distance_km=F.col("trip_distance_mi") * MILES_TO_KM,
            duration_s="duration_s",
            fare_amount="fare_amount",
            tip_amount="tip_amount",
            revenue_amount="total_amount",
            is_revenue_trip=~F.array_contains("dq_flags", "non_positive_amount"),
            dq_flags="dq_flags",
            **hour_cols("pickup_ts_local"),
        ))

    hvfhv = silver(spark, "slv_hvfhv_trip")
    if hvfhv is not None:
        parts.append(fct_select(
            hvfhv,
            trip_id="trip_id",
            city_key=F.lit("NYC"),
            service_key="service",
            vehicle_key=F.concat(F.lit("NYC-"), F.col("service"), F.lit("-"), F.coalesce(F.col("base_num"), F.lit("unknown"))),
            pickup_zone_key=F.concat(F.lit("NYC-"), F.col("pu_location_id")),
            dropoff_zone_key=F.concat(F.lit("NYC-"), F.col("do_location_id")),
            payment_type_key=F.lit(-1),
            request_hour_ts=F.date_trunc("hour", F.coalesce(F.col("request_ts_local"), F.col("pickup_ts_local"))),
            pickup_ts_local="pickup_ts_local",
            dropoff_ts_local="dropoff_ts_local",
            distance_km=F.col("trip_distance_mi") * MILES_TO_KM,
            duration_s="duration_s",
            wait_s="wait_s",
            driver_arrival_s="driver_arrival_s",
            boarding_wait_s="boarding_wait_s",
            fare_amount="base_passenger_fare",
            tip_amount="tips",
            revenue_amount=F.col("base_passenger_fare") + F.col("rider_fees_amount") + F.coalesce(F.col("tips"), F.lit(0)),
            driver_pay="driver_pay",
            wav_requested="wav_requested",
            wav_matched="wav_matched",
            shared_requested="shared_requested",
            shared_matched="shared_matched",
            is_revenue_trip=~F.array_contains("dq_flags", "non_positive_amount"),
            dq_flags="dq_flags",
            **hour_cols("pickup_ts_local"),
        ))

    porto = silver(spark, "slv_porto_trip")
    if porto is not None:
        porto = porto.where("is_complete")  # single-point trips have no duration or distance
        parts.append(fct_select(
            porto,
            trip_id=F.concat(F.col("trip_id"), F.lit("-"), F.col("taxi_id")),
            city_key=F.lit("POR"),
            service_key=F.lit("porto_taxi"),
            vehicle_key=F.concat(F.lit("POR-"), F.col("taxi_id")),
            pickup_zone_key=grid_key(F.col("start_lon"), F.col("start_lat")),
            dropoff_zone_key=grid_key(F.col("end_lon"), F.col("end_lat")),
            payment_type_key=F.lit(-1),
            request_hour_ts=F.date_trunc("hour", "start_ts_local"),
            pickup_ts_local="start_ts_local",
            dropoff_ts_local="end_ts_local",
            distance_km="distance_km",
            duration_s="duration_s",
            **hour_cols("start_ts_local"),
        ))

    if not parts:
        raise RuntimeError("No Silver trip tables found - run m2_bronze_to_silver.py first.")
    fct = parts[0]
    for p in parts[1:]:
        fct = fct.unionByName(p)
    return fct


# --------------------------------------------------------------------------- fact: vehicle activity
def build_vehicle_activity(spark: SparkSession, fct: DataFrame) -> DataFrame:
    """One row per vehicle x zone x hour.

    NYC: each trip is split across the hours it overlaps (busy seconds per hour).
    Porto: GPS points are counted per taxi, grid cell and hour (15 s each).
    """
    schema_cols = ["vehicle_key", "zone_key", "hour_ts", "date_key", "busy_seconds", "trips_started",
                   "pings", "driver_pay", "first_activity_ts", "last_activity_ts"]
    parts: list[DataFrame] = []

    nyc = fct.where("city_key = 'NYC'").select(
        "vehicle_key", F.col("pickup_zone_key").alias("zone_key"), "pickup_ts_local", "dropoff_ts_local",
        "duration_s", "driver_pay", "pickup_hour_ts",
    )
    sliced = (
        nyc.withColumn(
            "hour_ts",
            F.explode(F.expr(
                "sequence(date_trunc('hour', pickup_ts_local), date_trunc('hour', dropoff_ts_local), interval 1 hour)"
            )),
        )
        .withColumn("slice_start", F.greatest(F.col("pickup_ts_local"), F.col("hour_ts")))
        .withColumn("slice_end", F.least(F.col("dropoff_ts_local"), F.col("hour_ts") + F.expr("interval 1 hour")))
        .withColumn("slice_s", F.unix_timestamp("slice_end") - F.unix_timestamp("slice_start"))
        .where("slice_s > 0")
    )
    parts.append(
        sliced.groupBy("vehicle_key", "zone_key", "hour_ts").agg(
            F.sum("slice_s").alias("busy_seconds"),
            F.sum(F.when(F.col("hour_ts") == F.col("pickup_hour_ts"), 1).otherwise(0)).alias("trips_started"),
            F.lit(None).cast("long").alias("pings"),
            F.sum(F.when(F.col("duration_s") > 0, F.col("driver_pay") * F.col("slice_s") / F.col("duration_s"))).alias("driver_pay"),
            F.min("slice_start").alias("first_activity_ts"),
            F.max("slice_end").alias("last_activity_ts"),
        )
    )

    points = silver(spark, "slv_porto_gps_point")
    if points is not None:
        local = F.from_utc_timestamp("ts_utc", PORTO_TZ)
        parts.append(
            points.withColumn("ts_local", local)
            .groupBy(
                F.concat(F.lit("POR-"), F.col("taxi_id")).alias("vehicle_key"),
                grid_key(F.col("lon"), F.col("lat")).alias("zone_key"),
                F.date_trunc("hour", "ts_local").alias("hour_ts"),
            )
            .agg(
                (F.count("*") * PORTO_POINT_SECONDS).alias("busy_seconds"),
                F.sum(F.when(F.col("point_seq") == 0, 1).otherwise(0)).alias("trips_started"),
                F.count("*").alias("pings"),
                F.lit(None).cast("double").alias("driver_pay"),
                F.min("ts_local").alias("first_activity_ts"),
                F.max("ts_local").alias("last_activity_ts"),
            )
        )

    out = None
    for p in parts:
        p = p.withColumn("date_key", F.date_format("hour_ts", "yyyyMMdd").cast("int")).select(
            "vehicle_key", "zone_key", "hour_ts", "date_key",
            F.col("busy_seconds").cast("long"), F.col("trips_started").cast("long"),
            F.col("pings").cast("long"), F.col("driver_pay").cast("double"),
            "first_activity_ts", "last_activity_ts",
        )
        out = p if out is None else out.unionByName(p)
    return out.select(*schema_cols)


# --------------------------------------------------------------------------- dimensions
def build_dimensions(spark: SparkSession, fct: DataFrame) -> dict[str, DataFrame]:
    dims: dict[str, DataFrame] = {}

    pay = silver(spark, "ref_payment_type")
    if pay is not None:
        dims["dim_payment_type"] = pay.select(
            F.col("payment_type").alias("payment_type_key"),
            F.col("payment_type_name").alias("name"),
            "is_failed",
        )

    # NYC zones from the TLC lookup; Porto zones are the grid cells that GPS points fall in.
    zone_frames = []
    nyc = silver(spark, "slv_zone_nyc")
    if nyc is not None:
        zone_frames.append(nyc.select(
            F.concat(F.lit("NYC-"), F.col("location_id")).alias("zone_key"),
            F.col("zone_name"),
            F.col("borough").alias("area"),
        ))
    points = silver(spark, "slv_porto_gps_point")
    if points is not None:
        cells = points.select(grid_key(F.col("lon"), F.col("lat")).alias("zone_key")).dropDuplicates(["zone_key"])
        zone_frames.append(cells.select(
            "zone_key",
            F.concat(F.lit("Grid "), F.col("zone_key")).alias("zone_name"),
            F.lit("Porto").alias("area"),
        ))
    if zone_frames:
        dz = zone_frames[0]
        for z in zone_frames[1:]:
            dz = dz.unionByName(z)
        dims["dim_zone"] = dz

    # One row per vehicle that has trips. Grain: fleet (yellow/green), base (HVFHV), taxi (Porto).
    dims["dim_vehicle"] = (
        fct.select("vehicle_key", "service_key").dropDuplicates(["vehicle_key"])
        .withColumn(
            "vehicle_grain",
            F.when(F.col("service_key").isin("yellow", "green"), "fleet")
            .when(F.col("service_key") == "porto_taxi", "taxi")
            .otherwise("base"),
        )
        .select("vehicle_key", "vehicle_grain")
    )

    # Only dates that have trips (Porto is 2013-14 and NYC 2026, so a continuous calendar would be mostly empty).
    dims["dim_date"] = (
        fct.select("pickup_date_key").where("pickup_date_key IS NOT NULL").distinct()
        .withColumn("date", F.to_date(F.col("pickup_date_key").cast("string"), "yyyyMMdd"))
        .select(F.col("pickup_date_key").alias("date_key"), "date")
    )

    dims["dim_hour"] = spark.range(24).select(
        F.col("id").cast("int").alias("hour_key"),
        F.format_string("%02d:00", F.col("id")).alias("hour_label"),
    )
    return dims


# --------------------------------------------------------------------------- summaries
def build_aggregates(spark: SparkSession, fct: DataFrame, act: DataFrame) -> dict[str, DataFrame]:
    aggs: dict[str, DataFrame] = {}
    b = lambda c: F.sum(F.when(c, 1).otherwise(0))  # noqa: E731
    has_revenue = F.col("is_revenue_trip") & F.col("fare_amount").isNotNull()

    # Q1, Q4, Q5: one row per city/service/zone/hour. Sums and counts only.
    aggs["agg_zone_hour"] = fct.groupBy(
        "city_key", "service_key", "pickup_zone_key", "pickup_hour_ts", "pickup_date_key"
    ).agg(
        F.count("*").alias("trips"),
        b(has_revenue).alias("revenue_trips"),
        F.sum(F.when(has_revenue, F.col("revenue_amount"))).alias("sum_revenue_amount"),
        F.sum(F.when(has_revenue, F.col("fare_amount"))).alias("sum_fare_amount"),
        F.sum("distance_km").alias("sum_distance_km"),
        F.sum("duration_s").alias("sum_duration_s"),
        F.count("wait_s").alias("wait_trips"),
        F.sum("wait_s").alias("sum_wait_s"),
        F.count("driver_arrival_s").alias("arrival_trips"),
        F.sum("driver_arrival_s").alias("sum_driver_arrival_s"),
        F.count("boarding_wait_s").alias("boarding_trips"),
        F.sum("boarding_wait_s").alias("sum_boarding_wait_s"),
        b(F.col("wav_requested")).alias("wav_requests"),
        b(F.col("wav_requested") & ~F.coalesce(F.col("wav_matched"), F.lit(False))).alias("wav_unmatched"),
        b(F.col("shared_requested")).alias("shared_requests"),
        b(F.col("shared_requested") & ~F.coalesce(F.col("shared_matched"), F.lit(False))).alias("shared_unmatched"),
    )

    # Q6: payment mix per day.
    per_day = fct.groupBy("city_key", "service_key", "pickup_date_key", "payment_type_key").agg(
        F.count("*").alias("trips"),
        F.sum(F.when(F.col("is_revenue_trip"), F.col("revenue_amount"))).alias("sum_revenue_amount"),
    )
    w = Window.partitionBy("city_key", "service_key", "pickup_date_key")
    aggs["agg_payment_day"] = per_day.withColumn(
        "share_of_trips", F.round(F.col("trips") / F.sum("trips").over(w), 4)
    ).withColumnRenamed("pickup_date_key", "date_key")

    # Q3: vehicle x day from the hourly activity table.
    vday = act.groupBy("vehicle_key", "date_key").agg(
        F.sum("trips_started").alias("trips"),
        F.sum("busy_seconds").alias("busy_seconds"),
        F.countDistinct("hour_ts").alias("active_hours"),
        (F.unix_timestamp(F.max("last_activity_ts")) - F.unix_timestamp(F.min("first_activity_ts"))).alias("shift_seconds"),
        F.sum("driver_pay").alias("sum_driver_pay"),
    )
    is_taxi = F.col("vehicle_key").startswith("POR-")
    aggs["agg_vehicle_day"] = (
        vday.withColumn(
            # Utilisation only means something for a single taxi (Porto); fleets and bases hold many vehicles.
            "utilisation",
            F.when(is_taxi & (F.col("shift_seconds") > 0),
                   F.round(F.least(F.lit(1.0), F.col("busy_seconds") / F.col("shift_seconds")), 4)),
        )
        .withColumn(
            "earnings_per_busy_hour",
            F.when(F.col("sum_driver_pay").isNotNull() & (F.col("busy_seconds") > 0),
                   F.round(F.col("sum_driver_pay") / (F.col("busy_seconds") / 3600.0), 2)),
        )
        .withColumn(
            "earnings_basis",
            F.when(is_taxi, "taxi").when(F.col("vehicle_key").endswith("-fleet"), "fleet").otherwise("base"),
        )
    )

    # Q2: demand (trips by request hour) vs supply estimate, per zone and hour.
    demand = fct.groupBy(
        "city_key", F.col("pickup_zone_key").alias("zone_key"), F.col("request_hour_ts").alias("hour_ts")
    ).agg(F.count("*").alias("demand_requests"))
    supply = act.groupBy(
        F.split("zone_key", "-")[0].alias("city_key"), "zone_key", "hour_ts"
    ).agg(
        F.when(F.col("zone_key").startswith("POR-"), F.countDistinct("vehicle_key").cast("double"))
        .otherwise(F.sum("busy_seconds") / 3600.0).alias("supply_estimate"),
        F.when(F.col("zone_key").startswith("POR-"), F.lit("distinct_active_taxis"))
        .otherwise(F.lit("busy_vehicle_equivalents")).alias("supply_method"),
    )
    aggs["agg_demand_supply_zone_hour"] = (
        demand.join(supply, ["city_key", "zone_key", "hour_ts"], "full_outer")
        .withColumn("demand_requests", F.coalesce("demand_requests", F.lit(0)))
        .withColumn(
            "demand_per_supply",
            F.when(F.col("supply_estimate") > 0, F.round(F.col("demand_requests") / F.col("supply_estimate"), 3)),
        )
    )
    return aggs


def write(df: DataFrame, name: str, partition_by: str | None = None) -> None:
    if partition_by:
        # one task per few dates: otherwise each task keeps a Parquet writer open for every date (memory)
        df = df.repartition(F.col(partition_by))
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.save(str(GOLD_DIR / name))


def main() -> None:
    spark = build_spark("RideSharingLakehouse-Gold")
    try:
        fct = build_fct_trip(spark)
        write(fct, "fct_trip", "pickup_date_key")
        fct = spark.read.format("delta").load(str(GOLD_DIR / "fct_trip"))

        act = build_vehicle_activity(spark, fct)
        write(act, "fct_vehicle_activity_hour", "date_key")
        act = spark.read.format("delta").load(str(GOLD_DIR / "fct_vehicle_activity_hour"))

        tables: dict[str, DataFrame] = {}
        tables.update(build_dimensions(spark, fct))
        tables.update(build_aggregates(spark, fct, act))
        for name, df in tables.items():
            write(df, name)

        for name in ["fct_trip", "fct_vehicle_activity_hour", *tables]:
            rows = spark.read.format("delta").load(str(GOLD_DIR / name)).count()
            print(json.dumps({"table": f"gold.{name}", "rows": rows}))

        # Referential check: every key used by a fact must exist in its dimension.
        for fk, dim, key in [
            ("pickup_zone_key", "dim_zone", "zone_key"), ("dropoff_zone_key", "dim_zone", "zone_key"),
            ("vehicle_key", "dim_vehicle", "vehicle_key"),
            ("payment_type_key", "dim_payment_type", "payment_type_key"),
        ]:
            d = spark.read.format("delta").load(str(GOLD_DIR / dim)).select(F.col(key).alias("k"))
            orphans = fct.select(F.col(fk).alias("k")).where("k IS NOT NULL").distinct().join(d, "k", "left_anti").count()
            print(json.dumps({"check": f"fct_trip.{fk} -> {dim}.{key}", "orphan_keys": orphans}))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
