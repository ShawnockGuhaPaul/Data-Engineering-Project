"""
Check: run one query per business question (Q1-Q6) against the Gold layer.

Every result shows the Gold columns as they are stored, then any column this query calculates.
Each question also carries `docs`: how every shown column is obtained (shown under the table in the UI).

Usage (from the project root):
    venv/bin/python pipelines/m2_answer_questions.py            # print tables to the console
    venv/bin/python pipelines/m2_answer_questions.py --json     # one JSON line per question (used by the UI)
"""

import json
import os
import sys

from lakehouse import GOLD_DIR, build_spark, json_rows, stop_spark

# Gold holds far more rows than a browser table can show (e.g. hundreds of thousands of zone-hours),
# so each table returns the first ROW_LIMIT rows, most important first, plus the real total.
ROW_LIMIT = int(os.environ.get("LAKEHOUSE_ANSWER_ROWS", "500"))

# kinds: "lookup" = name from a dimension table, "gold" = Gold column as stored, "calc" = calculated by the query
L, G, C = "lookup", "gold", "calc"

QUESTIONS = [
    {
        "id": "Q1",
        "tab": "Revenue",
        "title": "Trips, revenue and average fare by zone, hour and day",
        "note": "One row per zone, hour and service, busiest first, shown separately for each city. "
        "Revenue is the sum_revenue_amount column.",
        "group_by": "city_key",
        "group_order": "trips DESC, day, hour, zone_name",
        "group_labels": {"NYC": "New York (NYC)", "POR": "Porto (no fare data in the source, so revenue and fare stay empty)"},
        "sql": """
        SELECT a.city_key, d.date AS day, h.hour_label AS hour, z.zone_name, a.service_key,
               a.trips, a.revenue_trips, a.sum_revenue_amount, a.sum_fare_amount,
               round(a.sum_fare_amount / nullif(a.revenue_trips, 0), 2) AS avg_fare,
               round(a.sum_revenue_amount / nullif(a.revenue_trips, 0), 2) AS avg_revenue_per_trip
        FROM agg_zone_hour a
        JOIN dim_date d ON d.date_key = a.pickup_date_key
        JOIN dim_hour h ON h.hour_key = hour(a.pickup_hour_ts)
        JOIN dim_zone z ON z.zone_key = a.pickup_zone_key
    """,
        "docs": [
            ("city_key", G, "agg_zone_hour.city_key. A constant added in Gold: NYC or POR."),
            ("day", L, "dim_date.date, joined on agg_zone_hour.pickup_date_key (the trip's local pickup date)."),
            ("hour", L, "dim_hour.hour_label for the hour of agg_zone_hour.pickup_hour_ts (local pickup time)."),
            ("zone_name", L, "dim_zone.zone_name for agg_zone_hour.pickup_zone_key. NYC: the zone name from the TLC lookup file. Porto: 'Grid x_y', a 0.01 degree (about 1 km) map square, because Porto has no zone map."),
            ("service_key", G, "agg_zone_hour.service_key: yellow, green, uber, lyft or porto_taxi."),
            ("trips", G, "agg_zone_hour.trips: number of trips picked up in this zone and hour (a count of fct_trip rows)."),
            ("revenue_trips", G, "agg_zone_hour.revenue_trips: trips that carry a usable fare, i.e. is_revenue_trip is true (no zero or negative amount flag) and fare_amount is not empty. Excludes no-charge and similar trips. Porto: 0, because it has no fare data."),
            ("sum_revenue_amount", G, "agg_zone_hour.sum_revenue_amount, the Q1 REVENUE: the sum of fct_trip.revenue_amount over the revenue trips. revenue_amount is what the rider paid in total. Yellow/green = the file's total_amount (fare, extras, MTA tax, tolls, surcharges, tips). Uber/Lyft = base_passenger_fare + rider fees (tolls, bcf, sales tax, congestion, airport, cbd fees) + tips. Cash tips are not recorded in the taxi data."),
            ("sum_fare_amount", G, "agg_zone_hour.sum_fare_amount: the sum of fct_trip.fare_amount over the revenue trips. Base fare only: yellow/green fare_amount, Uber/Lyft base_passenger_fare. It excludes tolls, fees and tips, so the two services are comparable."),
            ("avg_fare", C, "sum_fare_amount / revenue_trips, rounded to 2 decimals: the average base fare per paying trip (the Q1 AVERAGE FARE). Empty when there are no revenue trips."),
            ("avg_revenue_per_trip", C, "sum_revenue_amount / revenue_trips, rounded to 2 decimals: the average total paid per paying trip. It is higher than avg_fare by the average fees, tolls and tips. Use this one (not revenue / trips) to check revenue against a per-trip figure."),
        ],
    },
    {
        "id": "Q2",
        "tab": "Demand vs supply",
        "title": "Demand vs supply by zone and hour",
        "note": "Zone-hours with the most demand first. Every column is stored in Gold as shown.",
        "sql": """
        SELECT a.hour_ts, z.zone_name, a.demand_requests, a.supply_estimate, a.supply_method, a.demand_per_supply
        FROM agg_demand_supply_zone_hour a
        JOIN dim_zone z ON z.zone_key = a.zone_key
        ORDER BY a.demand_requests DESC
    """,
        "docs": [
            ("hour_ts", G, "agg_demand_supply_zone_hour.hour_ts: the local hour. For demand it is the hour the ride was requested (Uber/Lyft request time); taxi files have no request time, so their pickup hour is used."),
            ("zone_name", L, "dim_zone.zone_name for agg_demand_supply_zone_hour.zone_key."),
            ("demand_requests", G, "agg_demand_supply_zone_hour.demand_requests: the number of trips whose request hour is this hour, grouped by pickup zone (a count of fct_trip rows). 0 when the zone-hour only has supply."),
            ("supply_estimate", G, "agg_demand_supply_zone_hour.supply_estimate, an ESTIMATE. Porto: the number of distinct taxis with a GPS point in the zone-hour. NYC has no vehicle IDs, so: busy_seconds / 3600 from fct_vehicle_activity_hour, i.e. the trip-hours in the zone-hour ('busy-vehicle equivalents')."),
            ("supply_method", G, "agg_demand_supply_zone_hour.supply_method: which of the two methods above produced supply_estimate (distinct_active_taxis or busy_vehicle_equivalents)."),
            ("demand_per_supply", G, "agg_demand_supply_zone_hour.demand_per_supply, calculated when Gold is built: demand_requests / supply_estimate, rounded to 3 decimals; empty when supply is 0 or missing. For NYC, supply comes from the same trips as demand, so treat it as a rough indicator."),
        ],
    },
    {
        "id": "Q3",
        "tab": "Utilisation",
        "title": "Vehicle utilisation and driver earnings",
        "note": "One row per vehicle and day, most trips first, shown separately for each type of vehicle. "
        "Utilisation exists only for a single vehicle, and driver pay only for Uber/Lyft, so some cells are empty by design.",
        "group_by": "vehicle_grain",
        "group_order": "trips DESC, day, vehicle_key",
        "group_labels": {
            "taxi": "Porto taxis (one vehicle each: utilisation filled, no driver pay in the source)",
            "base": "Uber / Lyft dispatching bases (many vehicles each: driver pay filled, utilisation empty)",
            "fleet": "Yellow / green fleets (many vehicles each: neither available)",
        },
        "sql": """
        SELECT d.date AS day, a.vehicle_key, v.vehicle_grain, a.trips, a.busy_seconds,
               round(a.busy_seconds / 3600.0, 2) AS busy_hours, a.active_hours, a.shift_seconds,
               a.sum_driver_pay, a.utilisation, a.earnings_per_busy_hour, a.earnings_basis
        FROM agg_vehicle_day a
        JOIN dim_vehicle v ON v.vehicle_key = a.vehicle_key
        JOIN dim_date d ON d.date_key = a.date_key
    """,
        "docs": [
            ("day", L, "dim_date.date for agg_vehicle_day.date_key."),
            ("vehicle_key", G, "agg_vehicle_day.vehicle_key. Porto: POR- + the taxi ID. Uber/Lyft: NYC- + service + dispatching base number. Yellow/green: one fleet key each (NYC-yellow-fleet, NYC-green-fleet)."),
            ("vehicle_grain", L, "dim_vehicle.vehicle_grain: what the vehicle_key stands for. taxi = one car (Porto), base = a dispatching base with many cars, fleet = all yellow or all green taxis."),
            ("trips", G, "agg_vehicle_day.trips: the sum over the day of fct_vehicle_activity_hour.trips_started (trips that began in each hour)."),
            ("busy_seconds", G, "agg_vehicle_day.busy_seconds: the sum over the day of the hourly busy_seconds. NYC: each trip's seconds are split across the hours it overlaps and added up (for a base or fleet this is the total trip time of all its cars). Porto: the number of GPS points x 15 seconds."),
            ("busy_hours", C, "busy_seconds / 3600, rounded to 2 decimals. Only a unit conversion for easier reading."),
            ("active_hours", G, "agg_vehicle_day.active_hours: the number of distinct hours of the day with any activity for this vehicle."),
            ("shift_seconds", G, "agg_vehicle_day.shift_seconds: latest last_activity_ts minus earliest first_activity_ts of the day, i.e. from the first pickup (or GPS point) to the last drop-off (or GPS point). Used as the 'active window'."),
            ("sum_driver_pay", G, "agg_vehicle_day.sum_driver_pay: the sum of driver_pay for the day. Uber/Lyft only: each trip's driver_pay from the file is spread over the hours the trip spans in proportion to time, then added back per day, so the day total equals the file's pay. Porto and yellow/green have no pay data, so it is empty."),
            ("utilisation", G, "agg_vehicle_day.utilisation: busy_seconds / shift_seconds, capped at 1.0 and rounded to 4 decimals. Calculated only for a single vehicle (Porto taxis); empty for bases and fleets, because they hold many vehicles and the ratio would be meaningless."),
            ("earnings_per_busy_hour", G, "agg_vehicle_day.earnings_per_busy_hour: sum_driver_pay / (busy_seconds / 3600), rounded to 2 decimals. Empty when there is no driver pay."),
            ("earnings_basis", G, "agg_vehicle_day.earnings_basis: taxi, fleet or base, i.e. what the earnings figure refers to."),
        ],
    },
    {
        "id": "Q4",
        "tab": "Wait & duration",
        "title": "Pickup wait time, trip duration and distance",
        "note": "One row per service. The sums are totals of the Gold columns; the averages divide a sum by its count. "
        "Wait times exist for Uber/Lyft only.",
        "sql": """
        SELECT service_key,
               sum(trips) AS trips,
               sum(wait_trips) AS wait_trips, sum(sum_wait_s) AS sum_wait_s,
               sum(arrival_trips) AS arrival_trips, sum(sum_driver_arrival_s) AS sum_driver_arrival_s,
               sum(boarding_trips) AS boarding_trips, sum(sum_boarding_wait_s) AS sum_boarding_wait_s,
               sum(sum_duration_s) AS sum_duration_s, sum(sum_distance_km) AS sum_distance_km,
               round(sum(sum_wait_s) / nullif(sum(wait_trips), 0) / 60, 2) AS avg_wait_min,
               round(sum(sum_driver_arrival_s) / nullif(sum(arrival_trips), 0) / 60, 2) AS avg_driver_arrival_min,
               round(sum(sum_boarding_wait_s) / nullif(sum(boarding_trips), 0) / 60, 2) AS avg_boarding_wait_min,
               round(sum(sum_duration_s) / sum(trips) / 60, 2) AS avg_duration_min,
               round(sum(sum_distance_km) / sum(trips), 2) AS avg_distance_km
        FROM agg_zone_hour
        GROUP BY service_key
        ORDER BY service_key
    """,
        "docs": [
            ("service_key", G, "agg_zone_hour.service_key."),
            ("trips", G, "Total of agg_zone_hour.trips for the service: the number of trips."),
            ("wait_trips", G, "Total of agg_zone_hour.wait_trips: trips with a valid wait. Uber/Lyft only (needs a request time); a trip whose request time is after its pickup is left out."),
            ("sum_wait_s", G, "Total of agg_zone_hour.sum_wait_s: the sum of wait_s = pickup time minus request time, in seconds."),
            ("arrival_trips", G, "Total of agg_zone_hour.arrival_trips: trips with a valid driver arrival time. Uber/Lyft only."),
            ("sum_driver_arrival_s", G, "Total of agg_zone_hour.sum_driver_arrival_s: the sum of driver_arrival_s = on-scene time minus request time, in seconds."),
            ("boarding_trips", G, "Total of agg_zone_hour.boarding_trips: trips with a valid boarding wait. Uber/Lyft only."),
            ("sum_boarding_wait_s", G, "Total of agg_zone_hour.sum_boarding_wait_s: the sum of boarding_wait_s = pickup time minus on-scene time, in seconds."),
            ("sum_duration_s", G, "Total of agg_zone_hour.sum_duration_s: the sum of trip durations in seconds. Yellow/green: dropoff minus pickup. Uber/Lyft: the file's trip_time. Porto: ESTIMATED from the GPS trail, last point time minus first point time, with points assumed to be 15 seconds apart."),
            ("sum_distance_km", G, "Total of agg_zone_hour.sum_distance_km: the sum of trip distances in km. Yellow/green and Uber/Lyft: the file's miles x 1.609344. Porto: ESTIMATED as the sum of straight-line distances between consecutive GPS points (slightly below the road distance)."),
            ("avg_wait_min", C, "sum_wait_s / wait_trips / 60, rounded to 2 decimals: average minutes from request to pickup."),
            ("avg_driver_arrival_min", C, "sum_driver_arrival_s / arrival_trips / 60: average minutes from request until the driver is at the pickup spot."),
            ("avg_boarding_wait_min", C, "sum_boarding_wait_s / boarding_trips / 60: average minutes the driver waits at the pickup spot before the ride starts."),
            ("avg_duration_min", C, "sum_duration_s / trips / 60: average trip duration in minutes."),
            ("avg_distance_km", C, "sum_distance_km / trips: average trip distance in km."),
        ],
    },
    {
        "id": "Q5",
        "tab": "Unmatched",
        "title": "Unmatched request rate",
        "note": "A proxy, not true cancellations: the source files contain only trips that happened, so requests that "
        "never became a trip are not in the data. Uber/Lyft only.",
        "sql": """
        SELECT service_key,
               sum(wav_requests) AS wav_requests, sum(wav_unmatched) AS wav_unmatched,
               sum(shared_requests) AS shared_requests, sum(shared_unmatched) AS shared_unmatched,
               round(sum(wav_unmatched) / nullif(sum(wav_requests), 0), 4) AS wav_unmatched_rate,
               round(sum(shared_unmatched) / nullif(sum(shared_requests), 0), 4) AS shared_unmatched_rate
        FROM agg_zone_hour
        WHERE city_key = 'NYC'
        GROUP BY service_key
        HAVING sum(wav_requests) + sum(shared_requests) > 0
        ORDER BY service_key
    """,
        "docs": [
            ("service_key", G, "agg_zone_hour.service_key."),
            ("wav_requests", G, "Total of agg_zone_hour.wav_requests: trips where a wheelchair-accessible vehicle was requested (wav_request_flag = Y)."),
            ("wav_unmatched", G, "Total of agg_zone_hour.wav_unmatched: wheelchair requests where the match flag is not Y, i.e. a wheelchair vehicle was requested but not provided."),
            ("shared_requests", G, "Total of agg_zone_hour.shared_requests: trips where a shared ride was requested (shared_request_flag = Y)."),
            ("shared_unmatched", G, "Total of agg_zone_hour.shared_unmatched: shared requests where the match flag is not Y, i.e. the rider asked to share but was not paired."),
            ("wav_unmatched_rate", C, "wav_unmatched / wav_requests, rounded to 4 decimals. Empty when there were no wheelchair requests."),
            ("shared_unmatched_rate", C, "shared_unmatched / shared_requests, rounded to 4 decimals."),
        ],
    },
    {
        "id": "Q6",
        "tab": "Payments",
        "title": "Payment mix and failed payments",
        "note": "Yellow and green taxis only: the only services whose files report a payment type.",
        "sql": """
        SELECT a.service_key, p.name AS payment_type, p.is_failed,
               sum(a.trips) AS trips,
               sum(a.sum_revenue_amount) AS sum_revenue_amount,
               round(sum(a.trips) / sum(sum(a.trips)) OVER (PARTITION BY a.service_key), 4) AS share
        FROM agg_payment_day a
        JOIN dim_payment_type p ON p.payment_type_key = a.payment_type_key
        WHERE a.service_key IN ('yellow', 'green')
        GROUP BY a.service_key, p.name, p.is_failed
        ORDER BY a.service_key, trips DESC
    """,
        "docs": [
            ("service_key", G, "agg_payment_day.service_key (yellow or green)."),
            ("payment_type", L, "dim_payment_type.name for agg_payment_day.payment_type_key. The files hold only a numeric code; the names (Credit card, Cash, No charge, Dispute, ...) come from a typed-in list based on the TLC data dictionary."),
            ("is_failed", L, "dim_payment_type.is_failed: true for payment types that mean no money was collected normally (No charge, Dispute, Voided trip)."),
            ("trips", G, "Total of agg_payment_day.trips over all days: the number of trips with this payment type."),
            ("sum_revenue_amount", G, "Total of agg_payment_day.sum_revenue_amount: the sum of revenue_amount (the file's total_amount) over trips flagged as revenue trips. Failed payments usually add little or nothing."),
            ("share", C, "trips / total trips of the same service (all payment types), rounded to 4 decimals: the payment mix. Gold also stores a per-day share_of_trips; this query recalculates it over the whole period."),
        ],
    },
]


def run_question(spark, q):
    """Return (dataframe limited to ROW_LIMIT rows per table, {group: total rows in Gold})."""
    base = spark.sql(q["sql"])
    group = q.get("group_by")
    if not group:
        return base.limit(ROW_LIMIT), {"all": base.count()}
    # one table per group value: rank rows inside each group, keep the first ROW_LIMIT of each
    base.createOrReplaceTempView("_answer_base")
    ranked = spark.sql(f"""
        SELECT * FROM (
            SELECT *, count(*) OVER (PARTITION BY {group}) AS _total,
                   row_number() OVER (PARTITION BY {group} ORDER BY {q['group_order']}) AS _rn
            FROM _answer_base
        ) WHERE _rn <= {ROW_LIMIT} ORDER BY _rn
    """)  # no cache(): serverless compute does not support it
    totals = {str(r[group]): int(r["_total"]) for r in ranked.select(group, "_total").distinct().collect()}
    return ranked.drop("_total", "_rn"), totals


def main() -> None:
    as_json = "--json" in sys.argv[1:]
    spark = build_spark("RideSharingLakehouse-Answers")
    try:
        for table_dir in sorted(p for p in GOLD_DIR.iterdir() if p.is_dir() and (p / "_delta_log").exists()):
            spark.read.format("delta").load(str(table_dir)).createOrReplaceTempView(table_dir.name)
        for q in QUESTIONS:
            df, totals = run_question(spark, q)
            docs = [{"column": c, "kind": k, "how": h} for c, k, h in q["docs"]]
            if [d["column"] for d in docs] != df.columns:
                raise RuntimeError(f"{q['id']}: the column notes do not match the query columns: {df.columns}")
            if as_json:
                # toJSON() makes timestamps and decimals JSON-safe
                rows = [json.loads(r) for r in json_rows(df)]
                print(json.dumps({
                    "id": q["id"], "tab": q["tab"], "title": q["title"], "note": q["note"],
                    "group_by": q.get("group_by"), "group_labels": q.get("group_labels", {}),
                    "row_limit": ROW_LIMIT, "totals": totals,
                    "columns": df.columns, "docs": docs, "rows": rows,
                }))
            else:
                print(f"\n=== {q['id']}  {q['title']}  (first {ROW_LIMIT} rows per table; totals in Gold: {totals})")
                df.show(40, truncate=False)
                for d in docs:
                    print(f"  {d['column']} [{d['kind']}]: {d['how']}")
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
