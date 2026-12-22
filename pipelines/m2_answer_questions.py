"""
Check: run one query per business question (Q1-Q6) against the Gold layer.

Usage (from the project root):
    venv/bin/python pipelines/m2_answer_questions.py            # print tables to the console
    venv/bin/python pipelines/m2_answer_questions.py --json     # one JSON line per question (used by the UI)
"""

import json
import sys

from lakehouse import GOLD_DIR, build_spark

QUESTIONS = [
    {
        "id": "Q1",
        "tab": "Q1 Revenue",
        "title": "Trips, revenue and average fare by zone, hour and day",
        "note": "revenue = everything the rider paid (fare, fees, tolls, tips); avg_fare = base fare only, "
        "per paying trip, so revenue / trips will not equal avg_fare. First 40 rows.",
        "sql": """
        SELECT d.date AS day, h.hour_label AS hour, z.zone_name, a.service_key,
               a.trips, round(a.sum_revenue_amount, 2) AS revenue,
               round(a.sum_fare_amount / nullif(a.revenue_trips, 0), 2) AS avg_fare
        FROM agg_zone_hour a
        JOIN dim_date d ON d.date_key = a.pickup_date_key
        JOIN dim_hour h ON h.hour_key = hour(a.pickup_hour_ts)
        JOIN dim_zone z ON z.zone_key = a.pickup_zone_key
        ORDER BY d.date, h.hour_key, z.zone_name, a.service_key
        LIMIT 40
    """,
    },
    {
        "id": "Q2",
        "tab": "Q2 Demand vs supply",
        "title": "Demand vs supply by zone and hour",
        "note": "Supply is an estimate (NYC has no vehicle IDs): distinct active taxis for Porto, "
        "busy-vehicle equivalents for NYC. Top 30 zone-hours by demand.",
        "sql": """
        SELECT a.hour_ts, z.zone_name, a.demand_requests,
               round(a.supply_estimate, 2) AS supply_estimate, a.supply_method, a.demand_per_supply
        FROM agg_demand_supply_zone_hour a
        JOIN dim_zone z ON z.zone_key = a.zone_key
        ORDER BY a.demand_requests DESC
        LIMIT 30
    """,
    },
    {
        "id": "Q3",
        "tab": "Q3 Utilisation",
        "title": "Vehicle utilisation and driver earnings",
        "note": "Per fleet (yellow, green), dispatching base (Uber/Lyft) or taxi (Porto). "
        "Utilisation = busy time / active window. Top 30 by trips.",
        "sql": """
        SELECT d.date AS day, v.vehicle_key, v.vehicle_grain, a.trips,
               round(a.busy_seconds / 3600.0, 2) AS busy_hours, a.active_hours,
               a.utilisation, a.sum_driver_pay, a.earnings_per_busy_hour
        FROM agg_vehicle_day a
        JOIN dim_vehicle v ON v.vehicle_key = a.vehicle_key
        JOIN dim_date d ON d.date_key = a.date_key
        ORDER BY a.trips DESC
        LIMIT 30
    """,
    },
    {
        "id": "Q4",
        "tab": "Q4 Wait & duration",
        "title": "Pickup wait time, trip duration and distance",
        "note": "Wait times exist for Uber/Lyft only (taxi files have no request time). One row per service.",
        "sql": """
        SELECT service_key, sum(trips) AS trips,
               round(sum(sum_wait_s) / nullif(sum(wait_trips), 0) / 60, 2) AS avg_wait_min,
               round(sum(sum_driver_arrival_s) / nullif(sum(arrival_trips), 0) / 60, 2) AS avg_driver_arrival_min,
               round(sum(sum_boarding_wait_s) / nullif(sum(boarding_trips), 0) / 60, 2) AS avg_boarding_wait_min,
               round(sum(sum_duration_s) / sum(trips) / 60, 2) AS avg_duration_min,
               round(sum(sum_distance_km) / sum(trips), 2) AS avg_distance_km
        FROM agg_zone_hour
        GROUP BY service_key
        ORDER BY service_key
    """,
    },
    {
        "id": "Q5",
        "tab": "Q5 Unmatched",
        "title": "Unmatched request rate",
        "note": "Proxy: no public source publishes cancellations, so this is the share of wheelchair / "
        "shared-ride requests that were not matched. Uber/Lyft only.",
        "sql": """
        SELECT service_key,
               sum(wav_requests) AS wav_requests, sum(wav_unmatched) AS wav_unmatched,
               round(sum(wav_unmatched) / nullif(sum(wav_requests), 0), 4) AS wav_unmatched_rate,
               sum(shared_requests) AS shared_requests, sum(shared_unmatched) AS shared_unmatched,
               round(sum(shared_unmatched) / nullif(sum(shared_requests), 0), 4) AS shared_unmatched_rate
        FROM agg_zone_hour
        WHERE city_key = 'NYC'
        GROUP BY service_key
        HAVING sum(wav_requests) + sum(shared_requests) > 0
        ORDER BY service_key
    """,
    },
    {
        "id": "Q6",
        "tab": "Q6 Payments",
        "title": "Payment mix and failed payments",
        "note": "Yellow and green taxis only (the only services that report a payment type). "
        "share = trips of this type / all trips of the service; is_failed marks no-charge and dispute.",
        "sql": """
        SELECT a.service_key, p.name AS payment_type, p.is_failed,
               sum(a.trips) AS trips,
               round(sum(a.trips) / sum(sum(a.trips)) OVER (PARTITION BY a.service_key), 4) AS share,
               round(sum(a.sum_revenue_amount), 2) AS revenue
        FROM agg_payment_day a
        JOIN dim_payment_type p ON p.payment_type_key = a.payment_type_key
        WHERE a.service_key IN ('yellow', 'green')
        GROUP BY a.service_key, p.name, p.is_failed
        ORDER BY a.service_key, trips DESC
    """,
    },
]


def main() -> None:
    as_json = "--json" in sys.argv[1:]
    spark = build_spark("RideSharingLakehouse-Answers")
    try:
        for table_dir in sorted(p for p in GOLD_DIR.iterdir() if p.is_dir() and (p / "_delta_log").exists()):
            spark.read.format("delta").load(str(table_dir)).createOrReplaceTempView(table_dir.name)
        for q in QUESTIONS:
            df = spark.sql(q["sql"])
            if as_json:
                # toJSON() makes timestamps and decimals JSON-safe
                rows = [json.loads(r) for r in df.toJSON().collect()]
                print(json.dumps({
                    "id": q["id"], "tab": q["tab"], "title": q["title"], "note": q["note"],
                    "columns": df.columns, "rows": rows,
                }))
            else:
                print(f"\n=== {q['id']}  {q['title']}")
                df.show(40, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
