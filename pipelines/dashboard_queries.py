"""
Chart definitions for the UI dashboard (the same charts as the Looker Studio report).

One list, two engines: m2_dashboard.py runs it on the local Delta Gold tables (Spark SQL, table names
unprefixed) and bq_dashboard.py runs it on BigQuery (tables in the `gold` dataset). The SQL is kept to the
subset both understand; {t} is replaced by "" (local) or "gold." (BigQuery).

Each chart: page (Q1..Q6), id, title, kind (scorecard | bar | line | heatmap | pie | table),
x / series / y column names, `num` = columns that are numbers, `pct` = shown as a percent, and the SQL.
"""

CHARTS = [
    # ---- Q1 revenue (NYC: Porto has no fare data)
    {"page": "Q1", "id": "q1_totals", "title": "NYC trips and revenue", "kind": "scorecard",
     "y": ["trips", "revenue", "avg_fare"], "num": ["trips", "revenue", "avg_fare"],
     "sql": """SELECT SUM(trips) AS trips, ROUND(SUM(sum_revenue_amount), 0) AS revenue,
                      ROUND(SUM(sum_fare_amount) / NULLIF(SUM(revenue_trips), 0), 2) AS avg_fare
               FROM {t}agg_zone_hour WHERE city_key = 'NYC'"""},
    {"page": "Q1", "id": "q1_revenue_by_service", "title": "Revenue by service (NYC)", "kind": "bar",
     "x": "service_key", "y": ["revenue"], "num": ["revenue"],
     "sql": """SELECT service_key, ROUND(SUM(sum_revenue_amount), 0) AS revenue
               FROM {t}agg_zone_hour WHERE city_key = 'NYC' GROUP BY service_key ORDER BY revenue DESC"""},
    {"page": "Q1", "id": "q1_avg_fare_by_service", "title": "Average fare by service (NYC)", "kind": "bar",
     "x": "service_key", "y": ["avg_fare"], "num": ["avg_fare"],
     "sql": """SELECT service_key, ROUND(SUM(sum_fare_amount) / NULLIF(SUM(revenue_trips), 0), 2) AS avg_fare
               FROM {t}agg_zone_hour WHERE city_key = 'NYC' GROUP BY service_key ORDER BY avg_fare DESC"""},
    {"page": "Q1", "id": "q1_trips_by_day", "title": "Trips per day by service (NYC)", "kind": "line",
     "x": "day", "series": "service_key", "y": ["trips"], "num": ["trips"],
     "sql": """SELECT CAST(d.date AS STRING) AS day, a.service_key, SUM(a.trips) AS trips
               FROM {t}agg_zone_hour a JOIN {t}dim_date d ON d.date_key = a.pickup_date_key
               WHERE a.city_key = 'NYC' GROUP BY d.date, a.service_key ORDER BY d.date"""},
    {"page": "Q1", "id": "q1_heatmap", "title": "Trips by service and hour of day (NYC)", "kind": "heatmap",
     "x": "hour", "series": "service_key", "y": ["trips"], "num": ["hour", "trips"],
     "sql": """SELECT EXTRACT(HOUR FROM pickup_hour_ts) AS hour, service_key, SUM(trips) AS trips
               FROM {t}agg_zone_hour WHERE city_key = 'NYC'
               GROUP BY EXTRACT(HOUR FROM pickup_hour_ts), service_key ORDER BY hour"""},
    # ---- Q2 demand vs supply
    {"page": "Q2", "id": "q2_by_day", "title": "Demand and supply per day (all zones)", "kind": "line",
     "x": "day", "series": "series", "y": ["value"], "num": ["value"],
     "sql": """SELECT CAST(day AS STRING) AS day, series, value FROM (
                 SELECT CAST(hour_ts AS DATE) AS day, 'demand_requests' AS series,
                        SUM(demand_requests) AS value
                 FROM {t}agg_demand_supply_zone_hour GROUP BY CAST(hour_ts AS DATE)
                 UNION ALL
                 SELECT CAST(hour_ts AS DATE) AS day, 'supply_estimate' AS series,
                        ROUND(SUM(supply_estimate), 0) AS value
                 FROM {t}agg_demand_supply_zone_hour GROUP BY CAST(hour_ts AS DATE)
               ) u ORDER BY day"""},
    {"page": "Q2", "id": "q2_top_zones", "title": "Busiest zones: demand per supply", "kind": "table",
     "columns": ["zone_name", "demand_requests", "supply_estimate", "demand_per_supply"],
     "num": ["demand_requests", "supply_estimate", "demand_per_supply"],
     "sql": """SELECT z.zone_name, SUM(a.demand_requests) AS demand_requests,
                      ROUND(SUM(a.supply_estimate), 0) AS supply_estimate,
                      ROUND(SUM(a.demand_requests) / NULLIF(SUM(a.supply_estimate), 0), 3) AS demand_per_supply
               FROM {t}agg_demand_supply_zone_hour a JOIN {t}dim_zone z ON z.zone_key = a.zone_key
               GROUP BY z.zone_name ORDER BY demand_requests DESC LIMIT 15"""},
    # ---- Q3 utilisation
    {"page": "Q3", "id": "q3_taxi_utilisation", "title": "Taxi utilisation, top 20 (Porto taxis)", "kind": "bar",
     "x": "vehicle_key", "y": ["utilisation"], "num": ["utilisation"], "pct": ["utilisation"],
     "sql": """SELECT a.vehicle_key, ROUND(AVG(a.utilisation), 4) AS utilisation
               FROM {t}agg_vehicle_day a JOIN {t}dim_vehicle v ON v.vehicle_key = a.vehicle_key
               WHERE v.vehicle_grain = 'taxi' GROUP BY a.vehicle_key
               HAVING COUNT(*) >= 5 ORDER BY utilisation DESC LIMIT 20"""},
    {"page": "Q3", "id": "q3_base_earnings", "title": "Earnings per busy hour, top 20 (NYC bases)", "kind": "bar",
     "x": "vehicle_key", "y": ["earnings_per_busy_hour"], "num": ["earnings_per_busy_hour"],
     "sql": """SELECT a.vehicle_key,
                      ROUND(SUM(a.sum_driver_pay) / NULLIF(SUM(a.busy_seconds) / 3600.0, 0), 2) AS earnings_per_busy_hour
               FROM {t}agg_vehicle_day a JOIN {t}dim_vehicle v ON v.vehicle_key = a.vehicle_key
               WHERE v.vehicle_grain = 'base' GROUP BY a.vehicle_key
               HAVING SUM(a.busy_seconds) > 36000 ORDER BY earnings_per_busy_hour DESC LIMIT 20"""},
    # ---- Q4 waiting times
    {"page": "Q4", "id": "q4_waits", "title": "Average wait and driver arrival (minutes)", "kind": "bar",
     "x": "service_key", "y": ["avg_wait_min", "avg_driver_arrival_min"],
     "num": ["avg_wait_min", "avg_driver_arrival_min"],
     "sql": """SELECT service_key,
                      ROUND(SUM(sum_wait_s) / NULLIF(SUM(wait_trips), 0) / 60, 2) AS avg_wait_min,
                      ROUND(SUM(sum_driver_arrival_s) / NULLIF(SUM(arrival_trips), 0) / 60, 2) AS avg_driver_arrival_min
               FROM {t}agg_zone_hour GROUP BY service_key ORDER BY service_key"""},
    # ---- Q5 unmet requests
    {"page": "Q5", "id": "q5_rates", "title": "Unmet wheelchair and shared requests", "kind": "bar",
     "x": "service_key", "y": ["wav_unmatched_rate", "shared_unmatched_rate"],
     "num": ["wav_unmatched_rate", "shared_unmatched_rate"], "pct": ["wav_unmatched_rate", "shared_unmatched_rate"],
     "sql": """SELECT service_key,
                      ROUND(SUM(wav_unmatched) / NULLIF(SUM(wav_requests), 0), 4) AS wav_unmatched_rate,
                      ROUND(SUM(shared_unmatched) / NULLIF(SUM(shared_requests), 0), 4) AS shared_unmatched_rate
               FROM {t}agg_zone_hour WHERE city_key = 'NYC'
               GROUP BY service_key
               HAVING SUM(wav_requests) + SUM(shared_requests) > 0 ORDER BY service_key"""},
    # ---- Q6 payment mix
    {"page": "Q6", "id": "q6_payment_yellow", "title": "Payment types: yellow taxis (trips)", "kind": "pie",
     "x": "payment_type", "y": ["trips"], "num": ["trips"],
     "sql": """SELECT p.name AS payment_type, SUM(a.trips) AS trips
               FROM {t}agg_payment_day a JOIN {t}dim_payment_type p ON p.payment_type_key = a.payment_type_key
               WHERE a.service_key = 'yellow' GROUP BY p.name ORDER BY trips DESC"""},
    {"page": "Q6", "id": "q6_payment_green", "title": "Payment types: green taxis (trips)", "kind": "pie",
     "x": "payment_type", "y": ["trips"], "num": ["trips"],
     "sql": """SELECT p.name AS payment_type, SUM(a.trips) AS trips
               FROM {t}agg_payment_day a JOIN {t}dim_payment_type p ON p.payment_type_key = a.payment_type_key
               WHERE a.service_key = 'green' GROUP BY p.name ORDER BY trips DESC"""},
]

PAGES = {
    "Q1": "Q1 Revenue", "Q2": "Q2 Demand vs supply", "Q3": "Q3 Utilisation",
    "Q4": "Q4 Waiting times", "Q5": "Q5 Unmet requests", "Q6": "Q6 Payments",
}


def chart_meta(c: dict, rows: list[dict], source: str) -> dict:
    """The JSON line both engines print for one chart."""
    return {
        "id": c["id"], "page": c["page"], "page_title": PAGES[c["page"]], "title": c["title"], "kind": c["kind"],
        "x": c.get("x"), "series": c.get("series"), "y": c.get("y", []), "pct": c.get("pct", []),
        "columns": c.get("columns"), "rows": rows, "source": source,
    }
