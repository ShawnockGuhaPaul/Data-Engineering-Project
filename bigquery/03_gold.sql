-- Silver -> Gold (translated from pipelines/m2_silver_to_gold.py).
--
-- Facts:       fct_trip (VIEW - 26 M rows would not fit the sandbox's 10 GB with Bronze),
--              fct_vehicle_activity_hour (table)
-- Dimensions:  dim_zone, dim_vehicle, dim_payment_type, dim_date, dim_hour
-- Summaries:   agg_zone_hour (Q1, Q4, Q5), agg_demand_supply_zone_hour (Q2),
--              agg_vehicle_day (Q3), agg_payment_day (Q6)
-- Summaries hold sums and counts only (never averages) so they can be rolled up correctly.

-- Porto has no zone map, so zones are ~1 km grid cells (0.01 degree).
CREATE OR REPLACE FUNCTION gold.grid_key(lon FLOAT64, lat FLOAT64) AS (
  CONCAT('POR-', CAST(FLOOR(lon / 0.01) AS INT64), '_', CAST(FLOOR(lat / 0.01) AS INT64))
);

-- ------------------------------------------------------------------ fact: trips
CREATE OR REPLACE VIEW gold.fct_trip AS
-- yellow + green taxis
SELECT
  trip_id,
  'NYC' AS city_key,
  service AS service_key,
  CONCAT('NYC-', service, '-fleet') AS vehicle_key,
  CONCAT('NYC-', CAST(pu_location_id AS STRING)) AS pickup_zone_key,
  CONCAT('NYC-', CAST(do_location_id AS STRING)) AS dropoff_zone_key,
  IFNULL(payment_type, -1) AS payment_type_key,
  CAST(FORMAT_DATETIME('%Y%m%d', pickup_ts_local) AS INT64) AS pickup_date_key,
  EXTRACT(HOUR FROM pickup_ts_local) AS pickup_hour_key,
  DATETIME_TRUNC(pickup_ts_local, HOUR) AS pickup_hour_ts,
  DATETIME_TRUNC(pickup_ts_local, HOUR) AS request_hour_ts,
  pickup_ts_local, dropoff_ts_local,
  trip_distance_mi * 1.609344 AS distance_km,
  duration_s,
  CAST(NULL AS INT64) AS wait_s,
  CAST(NULL AS INT64) AS driver_arrival_s,
  CAST(NULL AS INT64) AS boarding_wait_s,
  fare_amount,
  tip_amount,
  total_amount AS revenue_amount,
  CAST(NULL AS FLOAT64) AS driver_pay,
  CAST(NULL AS BOOL) AS wav_requested,
  CAST(NULL AS BOOL) AS wav_matched,
  CAST(NULL AS BOOL) AS shared_requested,
  CAST(NULL AS BOOL) AS shared_matched,
  'non_positive_amount' NOT IN UNNEST(dq_flags) AS is_revenue_trip,
  dq_flags
FROM silver.slv_taxi_trip

UNION ALL
-- HVFHV (Uber, Lyft)
SELECT
  trip_id,
  'NYC',
  service,
  CONCAT('NYC-', service, '-', IFNULL(base_num, 'unknown')),
  CONCAT('NYC-', CAST(pu_location_id AS STRING)),
  CONCAT('NYC-', CAST(do_location_id AS STRING)),
  -1,
  CAST(FORMAT_DATETIME('%Y%m%d', pickup_ts_local) AS INT64),
  EXTRACT(HOUR FROM pickup_ts_local),
  DATETIME_TRUNC(pickup_ts_local, HOUR),
  DATETIME_TRUNC(COALESCE(request_ts_local, pickup_ts_local), HOUR),
  pickup_ts_local, dropoff_ts_local,
  trip_distance_mi * 1.609344,
  duration_s,
  wait_s, driver_arrival_s, boarding_wait_s,
  base_passenger_fare,
  tips,
  base_passenger_fare + rider_fees_amount + IFNULL(tips, 0),
  driver_pay,
  wav_requested, wav_matched, shared_requested, shared_matched,
  'non_positive_amount' NOT IN UNNEST(dq_flags),
  dq_flags
FROM silver.slv_hvfhv_trip

UNION ALL
-- Porto taxis (no fare, payment or driver-pay data; duration and distance are GPS estimates)
SELECT
  CONCAT(trip_id, '-', taxi_id),
  'POR',
  'porto_taxi',
  CONCAT('POR-', taxi_id),
  gold.grid_key(start_lon, start_lat),
  gold.grid_key(end_lon, end_lat),
  -1,
  CAST(FORMAT_DATETIME('%Y%m%d', start_ts_local) AS INT64),
  EXTRACT(HOUR FROM start_ts_local),
  DATETIME_TRUNC(start_ts_local, HOUR),
  DATETIME_TRUNC(start_ts_local, HOUR),
  start_ts_local, end_ts_local,
  distance_km,
  duration_s,
  CAST(NULL AS INT64), CAST(NULL AS INT64), CAST(NULL AS INT64),
  CAST(NULL AS FLOAT64), CAST(NULL AS FLOAT64), CAST(NULL AS FLOAT64), CAST(NULL AS FLOAT64),
  CAST(NULL AS BOOL), CAST(NULL AS BOOL), CAST(NULL AS BOOL), CAST(NULL AS BOOL),
  CAST(NULL AS BOOL),
  ARRAY<STRING>[]
FROM silver.slv_porto_trip
WHERE is_complete;

-- ------------------------------------------------------------------ fact: vehicle activity
-- One row per vehicle x zone x hour.
-- NYC: each trip is split across the hours it overlaps (busy seconds per hour).
-- Porto: GPS points are counted per taxi, grid cell and hour (15 s each).
DROP TABLE IF EXISTS gold.fct_vehicle_activity_hour;
CREATE TABLE gold.fct_vehicle_activity_hour
CLUSTER BY vehicle_key AS
WITH nyc AS (
  SELECT vehicle_key, pickup_zone_key AS zone_key, pickup_ts_local, dropoff_ts_local,
         duration_s, driver_pay, pickup_hour_ts
  FROM gold.fct_trip
  WHERE city_key = 'NYC'
),
sliced AS (
  SELECT
    n.*, hour_ts,
    GREATEST(n.pickup_ts_local, hour_ts) AS slice_start,
    LEAST(n.dropoff_ts_local, DATETIME_ADD(hour_ts, INTERVAL 1 HOUR)) AS slice_end
  FROM nyc n,
  UNNEST(GENERATE_ARRAY(0, DATETIME_DIFF(DATETIME_TRUNC(n.dropoff_ts_local, HOUR),
                                         DATETIME_TRUNC(n.pickup_ts_local, HOUR), HOUR))) AS k
  CROSS JOIN UNNEST([DATETIME_ADD(DATETIME_TRUNC(n.pickup_ts_local, HOUR), INTERVAL k HOUR)]) AS hour_ts
),
nyc_act AS (
  SELECT
    vehicle_key, zone_key, hour_ts,
    SUM(DATETIME_DIFF(slice_end, slice_start, SECOND)) AS busy_seconds,
    SUM(IF(hour_ts = pickup_hour_ts, 1, 0)) AS trips_started,
    CAST(NULL AS INT64) AS pings,
    SUM(IF(duration_s > 0, driver_pay * DATETIME_DIFF(slice_end, slice_start, SECOND) / duration_s, NULL)) AS driver_pay,
    MIN(slice_start) AS first_activity_ts,
    MAX(slice_end) AS last_activity_ts
  FROM sliced
  WHERE DATETIME_DIFF(slice_end, slice_start, SECOND) > 0
  GROUP BY vehicle_key, zone_key, hour_ts
),
porto_act AS (
  SELECT
    CONCAT('POR-', taxi_id) AS vehicle_key,
    gold.grid_key(lon, lat) AS zone_key,
    DATETIME_TRUNC(DATETIME(ts_utc, 'Europe/Lisbon'), HOUR) AS hour_ts,
    COUNT(*) * 15 AS busy_seconds,
    COUNTIF(point_seq = 0) AS trips_started,
    COUNT(*) AS pings,
    CAST(NULL AS FLOAT64) AS driver_pay,
    MIN(DATETIME(ts_utc, 'Europe/Lisbon')) AS first_activity_ts,
    MAX(DATETIME(ts_utc, 'Europe/Lisbon')) AS last_activity_ts
  FROM silver.slv_porto_gps_point
  GROUP BY vehicle_key, zone_key, hour_ts
),
allact AS (
  SELECT * FROM nyc_act
  UNION ALL
  SELECT * FROM porto_act
)
SELECT
  vehicle_key, zone_key, hour_ts,
  CAST(FORMAT_DATETIME('%Y%m%d', hour_ts) AS INT64) AS date_key,
  CAST(busy_seconds AS INT64) AS busy_seconds,
  CAST(trips_started AS INT64) AS trips_started,
  CAST(pings AS INT64) AS pings,
  CAST(driver_pay AS FLOAT64) AS driver_pay,
  first_activity_ts, last_activity_ts
FROM allact;

-- ------------------------------------------------------------------ dimensions
CREATE OR REPLACE TABLE gold.dim_payment_type AS
SELECT payment_type AS payment_type_key, payment_type_name AS name, is_failed
FROM silver.ref_payment_type;

-- NYC zones come from the TLC lookup; Porto zones are the grid cells that GPS points fall in.
CREATE OR REPLACE TABLE gold.dim_zone AS
SELECT CONCAT('NYC-', CAST(location_id AS STRING)) AS zone_key, zone_name, borough AS area
FROM silver.slv_zone_nyc
UNION ALL
SELECT zone_key, CONCAT('Grid ', zone_key) AS zone_name, 'Porto' AS area
FROM (SELECT DISTINCT gold.grid_key(lon, lat) AS zone_key FROM silver.slv_porto_gps_point);

-- One row per vehicle that has trips. Grain: fleet (yellow/green), base (HVFHV), taxi (Porto).
CREATE OR REPLACE TABLE gold.dim_vehicle AS
SELECT vehicle_key,
       CASE WHEN ANY_VALUE(service_key) IN ('yellow', 'green') THEN 'fleet'
            WHEN ANY_VALUE(service_key) = 'porto_taxi' THEN 'taxi'
            ELSE 'base' END AS vehicle_grain
FROM gold.fct_trip
GROUP BY vehicle_key;

-- Only dates that have trips (Porto is 2013-14 and NYC 2026).
CREATE OR REPLACE TABLE gold.dim_date AS
SELECT pickup_date_key AS date_key, PARSE_DATE('%Y%m%d', CAST(pickup_date_key AS STRING)) AS date
FROM (SELECT DISTINCT pickup_date_key FROM gold.fct_trip WHERE pickup_date_key IS NOT NULL);

CREATE OR REPLACE TABLE gold.dim_hour AS
SELECT h AS hour_key, FORMAT('%02d:00', h) AS hour_label
FROM UNNEST(GENERATE_ARRAY(0, 23)) AS h;

-- ------------------------------------------------------------------ summaries
-- Q1, Q4, Q5: one row per city / service / zone / hour.
DROP TABLE IF EXISTS gold.agg_zone_hour;
CREATE TABLE gold.agg_zone_hour
CLUSTER BY city_key, service_key AS
SELECT
  city_key, service_key, pickup_zone_key, pickup_hour_ts, pickup_date_key,
  COUNT(*) AS trips,
  COUNTIF(is_revenue_trip AND fare_amount IS NOT NULL) AS revenue_trips,
  SUM(IF(is_revenue_trip AND fare_amount IS NOT NULL, revenue_amount, NULL)) AS sum_revenue_amount,
  SUM(IF(is_revenue_trip AND fare_amount IS NOT NULL, fare_amount, NULL)) AS sum_fare_amount,
  SUM(distance_km) AS sum_distance_km,
  SUM(duration_s) AS sum_duration_s,
  COUNT(wait_s) AS wait_trips,
  SUM(wait_s) AS sum_wait_s,
  COUNT(driver_arrival_s) AS arrival_trips,
  SUM(driver_arrival_s) AS sum_driver_arrival_s,
  COUNT(boarding_wait_s) AS boarding_trips,
  SUM(boarding_wait_s) AS sum_boarding_wait_s,
  COUNTIF(wav_requested) AS wav_requests,
  COUNTIF(wav_requested AND NOT IFNULL(wav_matched, FALSE)) AS wav_unmatched,
  COUNTIF(shared_requested) AS shared_requests,
  COUNTIF(shared_requested AND NOT IFNULL(shared_matched, FALSE)) AS shared_unmatched
FROM gold.fct_trip
GROUP BY city_key, service_key, pickup_zone_key, pickup_hour_ts, pickup_date_key;

-- Q6: payment mix per day.
CREATE OR REPLACE TABLE gold.agg_payment_day AS
SELECT
  city_key, service_key, pickup_date_key AS date_key, payment_type_key, trips, sum_revenue_amount,
  ROUND(trips / SUM(trips) OVER (PARTITION BY city_key, service_key, pickup_date_key), 4) AS share_of_trips
FROM (
  SELECT city_key, service_key, pickup_date_key, payment_type_key,
         COUNT(*) AS trips,
         SUM(IF(is_revenue_trip, revenue_amount, NULL)) AS sum_revenue_amount
  FROM gold.fct_trip
  GROUP BY city_key, service_key, pickup_date_key, payment_type_key
);

-- Q3: vehicle x day, from the hourly activity table.
-- Utilisation only means something for a single taxi (Porto); fleets and bases hold many vehicles.
DROP TABLE IF EXISTS gold.agg_vehicle_day;
CREATE TABLE gold.agg_vehicle_day AS
WITH vday AS (
  SELECT vehicle_key, date_key,
         SUM(trips_started) AS trips,
         SUM(busy_seconds) AS busy_seconds,
         COUNT(DISTINCT hour_ts) AS active_hours,
         DATETIME_DIFF(MAX(last_activity_ts), MIN(first_activity_ts), SECOND) AS shift_seconds,
         SUM(driver_pay) AS sum_driver_pay
  FROM gold.fct_vehicle_activity_hour
  GROUP BY vehicle_key, date_key
)
SELECT
  vehicle_key, date_key, trips, busy_seconds, active_hours, shift_seconds, sum_driver_pay,
  IF(STARTS_WITH(vehicle_key, 'POR-') AND shift_seconds > 0,
     ROUND(LEAST(1.0, busy_seconds / shift_seconds), 4), NULL) AS utilisation,
  IF(sum_driver_pay IS NOT NULL AND busy_seconds > 0,
     ROUND(sum_driver_pay / (busy_seconds / 3600.0), 2), NULL) AS earnings_per_busy_hour,
  CASE WHEN STARTS_WITH(vehicle_key, 'POR-') THEN 'taxi'
       WHEN ENDS_WITH(vehicle_key, '-fleet') THEN 'fleet'
       ELSE 'base' END AS earnings_basis
FROM vday;

-- Q2: demand (trips by request hour) vs supply estimate, per zone and hour.
DROP TABLE IF EXISTS gold.agg_demand_supply_zone_hour;
CREATE TABLE gold.agg_demand_supply_zone_hour AS
WITH demand AS (
  SELECT city_key, pickup_zone_key AS zone_key, request_hour_ts AS hour_ts, COUNT(*) AS demand_requests
  FROM gold.fct_trip
  GROUP BY city_key, zone_key, hour_ts
),
supply AS (
  SELECT
    SPLIT(zone_key, '-')[OFFSET(0)] AS city_key, zone_key, hour_ts,
    IF(STARTS_WITH(zone_key, 'POR-'), CAST(COUNT(DISTINCT vehicle_key) AS FLOAT64), SUM(busy_seconds) / 3600.0) AS supply_estimate,
    IF(STARTS_WITH(zone_key, 'POR-'), 'distinct_active_taxis', 'busy_vehicle_equivalents') AS supply_method
  FROM gold.fct_vehicle_activity_hour
  GROUP BY city_key, zone_key, hour_ts
),
joined AS (
  SELECT city_key, zone_key, hour_ts,
         IFNULL(d.demand_requests, 0) AS demand_requests,
         s.supply_estimate, s.supply_method
  FROM demand d
  FULL OUTER JOIN supply s USING (city_key, zone_key, hour_ts)
)
SELECT *,
       IF(supply_estimate > 0, ROUND(demand_requests / supply_estimate, 3), NULL) AS demand_per_supply
FROM joined;
