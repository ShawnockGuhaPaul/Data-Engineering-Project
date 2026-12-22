-- The six business questions as views in the gold dataset (translated from m2_answer_questions.py).
-- Use them like tables, e.g.:   SELECT * FROM gold.q1_revenue WHERE city_key = 'NYC' LIMIT 100;

-- Q1 - Revenue and average fare by zone, hour and service
CREATE OR REPLACE VIEW gold.q1_revenue AS
SELECT a.city_key, d.date AS day, h.hour_label AS hour, z.zone_name, a.service_key,
       a.trips, a.revenue_trips, a.sum_revenue_amount, a.sum_fare_amount,
       ROUND(a.sum_fare_amount / NULLIF(a.revenue_trips, 0), 2) AS avg_fare,
       ROUND(a.sum_revenue_amount / NULLIF(a.revenue_trips, 0), 2) AS avg_revenue_per_trip
FROM gold.agg_zone_hour a
JOIN gold.dim_date d ON d.date_key = a.pickup_date_key
JOIN gold.dim_hour h ON h.hour_key = EXTRACT(HOUR FROM a.pickup_hour_ts)
JOIN gold.dim_zone z ON z.zone_key = a.pickup_zone_key;

-- Q2 - Demand vs supply by zone and hour
CREATE OR REPLACE VIEW gold.q2_demand_supply AS
SELECT a.hour_ts, z.zone_name, a.demand_requests, a.supply_estimate, a.supply_method, a.demand_per_supply
FROM gold.agg_demand_supply_zone_hour a
JOIN gold.dim_zone z ON z.zone_key = a.zone_key;

-- Q3 - Vehicle utilisation and driver earnings per day
CREATE OR REPLACE VIEW gold.q3_vehicle_utilisation AS
SELECT d.date AS day, a.vehicle_key, v.vehicle_grain, a.trips, a.busy_seconds,
       ROUND(a.busy_seconds / 3600.0, 2) AS busy_hours, a.active_hours, a.shift_seconds,
       a.sum_driver_pay, a.utilisation, a.earnings_per_busy_hour, a.earnings_basis
FROM gold.agg_vehicle_day a
JOIN gold.dim_vehicle v ON v.vehicle_key = a.vehicle_key
JOIN gold.dim_date d ON d.date_key = a.date_key;

-- Q4 - Waiting times and trip length by service
CREATE OR REPLACE VIEW gold.q4_waiting_times AS
SELECT service_key,
       SUM(trips) AS trips,
       SUM(wait_trips) AS wait_trips, SUM(sum_wait_s) AS sum_wait_s,
       SUM(arrival_trips) AS arrival_trips, SUM(sum_driver_arrival_s) AS sum_driver_arrival_s,
       SUM(boarding_trips) AS boarding_trips, SUM(sum_boarding_wait_s) AS sum_boarding_wait_s,
       SUM(sum_duration_s) AS sum_duration_s, SUM(sum_distance_km) AS sum_distance_km,
       ROUND(SUM(sum_wait_s) / NULLIF(SUM(wait_trips), 0) / 60, 2) AS avg_wait_min,
       ROUND(SUM(sum_driver_arrival_s) / NULLIF(SUM(arrival_trips), 0) / 60, 2) AS avg_driver_arrival_min,
       ROUND(SUM(sum_boarding_wait_s) / NULLIF(SUM(boarding_trips), 0) / 60, 2) AS avg_boarding_wait_min,
       ROUND(SUM(sum_duration_s) / SUM(trips) / 60, 2) AS avg_duration_min,
       ROUND(SUM(sum_distance_km) / SUM(trips), 2) AS avg_distance_km
FROM gold.agg_zone_hour
GROUP BY service_key;

-- Q5 - Unmet special requests (wheelchair / shared rides), NYC HVFHV only
CREATE OR REPLACE VIEW gold.q5_unmet_requests AS
SELECT service_key,
       SUM(wav_requests) AS wav_requests, SUM(wav_unmatched) AS wav_unmatched,
       SUM(shared_requests) AS shared_requests, SUM(shared_unmatched) AS shared_unmatched,
       ROUND(SUM(wav_unmatched) / NULLIF(SUM(wav_requests), 0), 4) AS wav_unmatched_rate,
       ROUND(SUM(shared_unmatched) / NULLIF(SUM(shared_requests), 0), 4) AS shared_unmatched_rate
FROM gold.agg_zone_hour
WHERE city_key = 'NYC'
GROUP BY service_key
HAVING wav_requests + shared_requests > 0;

-- Q6 - Payment mix for yellow and green taxis
CREATE OR REPLACE VIEW gold.q6_payment_mix AS
SELECT service_key, payment_type, is_failed, trips, sum_revenue_amount,
       ROUND(trips / SUM(trips) OVER (PARTITION BY service_key), 4) AS share
FROM (
  SELECT a.service_key, p.name AS payment_type, p.is_failed,
         SUM(a.trips) AS trips, SUM(a.sum_revenue_amount) AS sum_revenue_amount
  FROM gold.agg_payment_day a
  JOIN gold.dim_payment_type p ON p.payment_type_key = a.payment_type_key
  WHERE a.service_key IN ('yellow', 'green')
  GROUP BY a.service_key, p.name, p.is_failed
);

SELECT 'q1..q6 created' AS status;
