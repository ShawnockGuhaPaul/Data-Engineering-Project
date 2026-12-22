-- Bronze -> Silver (translated from pipelines/m2_bronze_to_silver.py).
--
-- Hard rules  -> the row goes to silver.slv_quarantine with the names of the rules it broke.
-- Soft rules  -> the row stays and the rule name is added to dq_flags.
--
-- Sandbox storage note (10 GB cap): the two biggest Silver sources are VIEWS, not tables:
--   * silver.slv_hvfhv_trip       (21 M rows)
--   * silver.slv_porto_gps_point  (~80 M GPS points, one per 15 s)
-- A view stores nothing and is recomputed from Bronze when queried. If billing is enabled later,
-- turn them into tables with CREATE TABLE ... AS SELECT * FROM <view>.
--
-- Local-time columns are DATETIME (a wall-clock time with no zone), like Spark's timestamp_ntz.

-- ------------------------------------------------------------------ reference tables
CREATE OR REPLACE TABLE silver.ref_payment_type AS
SELECT * FROM UNNEST([
  STRUCT(-1 AS payment_type, 'Not recorded' AS payment_type_name, FALSE AS is_failed),
  STRUCT(0,  'Flex fare trip', FALSE),
  STRUCT(1,  'Credit card',    FALSE),
  STRUCT(2,  'Cash',           FALSE),
  STRUCT(3,  'No charge',      TRUE),
  STRUCT(4,  'Dispute',        TRUE),
  STRUCT(5,  'Unknown',        FALSE),
  STRUCT(6,  'Voided trip',    TRUE)
]);

CREATE OR REPLACE TABLE silver.ref_hvfhv_service AS
SELECT * FROM UNNEST([
  STRUCT('HV0002' AS license_num, 'juno' AS service),
  STRUCT('HV0003', 'uber'),
  STRUCT('HV0004', 'via'),
  STRUCT('HV0005', 'lyft')
]);

-- ------------------------------------------------------------------ NYC zones
CREATE OR REPLACE TABLE silver.slv_zone_nyc AS
WITH z AS (
  SELECT SAFE_CAST(LocationID AS INT64) AS location_id,
         TRIM(Borough) AS borough, TRIM(Zone) AS zone_name, TRIM(service_zone) AS service_zone
  FROM bronze.brz_zone_lookup
  WHERE SAFE_CAST(LocationID AS INT64) IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY SAFE_CAST(LocationID AS INT64) ORDER BY LocationID) = 1
)
SELECT * FROM z
UNION ALL SELECT 264, 'Unknown', 'Unknown', 'N/A'
          FROM (SELECT 1) WHERE 264 NOT IN (SELECT location_id FROM z)
UNION ALL SELECT 265, 'N/A', 'Outside of NYC', 'N/A'
          FROM (SELECT 1) WHERE 265 NOT IN (SELECT location_id FROM z);

-- ------------------------------------------------------------------ yellow + green taxis
CREATE OR REPLACE VIEW silver.v_taxi_checked AS
WITH zones AS (SELECT ARRAY_AGG(location_id) AS ids FROM silver.slv_zone_nyc),
src AS (
  SELECT 'yellow' AS service, tpep_pickup_datetime AS pu_ts, tpep_dropoff_datetime AS do_ts,
         PULocationID, DOLocationID, trip_distance, payment_type, fare_amount, tip_amount, total_amount,
         _batch_id, _source_file
  FROM bronze.brz_yellow_trips
  UNION ALL
  SELECT 'green', lpep_pickup_datetime, lpep_dropoff_datetime,
         PULocationID, DOLocationID, trip_distance, payment_type, fare_amount, tip_amount, total_amount,
         _batch_id, _source_file
  FROM bronze.brz_green_trips
),
typed AS (
  SELECT
    TO_HEX(SHA256(ARRAY_TO_STRING([service, CAST(pu_ts AS STRING), CAST(do_ts AS STRING),
        CAST(PULocationID AS STRING), CAST(DOLocationID AS STRING), CAST(trip_distance AS STRING),
        CAST(payment_type AS STRING), CAST(fare_amount AS STRING), CAST(total_amount AS STRING)],
        '|', ''))) AS trip_id,
    service,
    SAFE_CAST(pu_ts AS DATETIME) AS pickup_ts_local,
    SAFE_CAST(do_ts AS DATETIME) AS dropoff_ts_local,
    SAFE_CAST(PULocationID AS INT64) AS pu_location_id,
    SAFE_CAST(DOLocationID AS INT64) AS do_location_id,
    SAFE_CAST(payment_type AS INT64) AS payment_type_i,
    SAFE_CAST(trip_distance AS FLOAT64) AS trip_distance_mi,
    ROUND(SAFE_CAST(fare_amount  AS FLOAT64), 2) AS fare_amount_d,
    ROUND(SAFE_CAST(tip_amount   AS FLOAT64), 2) AS tip_amount_d,
    ROUND(SAFE_CAST(total_amount AS FLOAT64), 2) AS total_amount_d,
    IFNULL(REPLACE(REGEXP_EXTRACT(_source_file, r'(\d{4}[-_]\d{2})'), '_', '-'), '') AS src_month,
    TO_JSON_STRING(STRUCT(service, pu_ts, do_ts, PULocationID, DOLocationID, trip_distance,
                          payment_type, fare_amount, tip_amount, total_amount)) AS _raw_payload,
    _batch_id, _source_file
  FROM src
)
SELECT
  t.*,
  DATETIME_DIFF(t.dropoff_ts_local, t.pickup_ts_local, SECOND) AS duration_s,
  ARRAY(SELECT n FROM UNNEST([
    IF(COALESCE(t.pickup_ts_local  IS NULL, FALSE), 'missing_pickup_ts',  NULL),
    IF(COALESCE(t.dropoff_ts_local IS NULL, FALSE), 'missing_dropoff_ts', NULL),
    IF(COALESCE(t.pu_location_id IS NULL OR t.do_location_id IS NULL, FALSE), 'missing_zone', NULL),
    IF(COALESCE(t.dropoff_ts_local <= t.pickup_ts_local, FALSE), 'bad_time_order', NULL),
    IF(COALESCE(t.trip_distance_mi > 200, FALSE), 'distance_over_200', NULL),
    IF(COALESCE(t.src_month != '' AND FORMAT_DATETIME('%Y-%m', t.pickup_ts_local) != t.src_month, FALSE),
       'out_of_period', NULL),
    IF(COALESCE((t.pu_location_id IS NOT NULL AND t.pu_location_id NOT IN UNNEST(z.ids))
             OR (t.do_location_id IS NOT NULL AND t.do_location_id NOT IN UNNEST(z.ids)), FALSE),
       'unknown_zone', NULL)
  ]) AS n WHERE n IS NOT NULL) AS _violations,
  ARRAY(SELECT n FROM UNNEST([
    IF(COALESCE(t.trip_distance_mi IS NULL, FALSE), 'missing_distance', NULL),
    IF(COALESCE(t.trip_distance_mi <= 0, FALSE),    'zero_distance', NULL),
    IF(COALESCE(t.fare_amount_d IS NULL OR t.total_amount_d IS NULL, FALSE), 'missing_amount', NULL),
    IF(COALESCE(t.fare_amount_d <= 0 OR t.total_amount_d <= 0, FALSE), 'non_positive_amount', NULL)
  ]) AS n WHERE n IS NOT NULL) AS dq_flags
FROM typed t CROSS JOIN zones z;

-- Not partitioned on purpose: in the BigQuery sandbox every partition expires after 60 days,
-- so a table partitioned by a 2026-01 date would be emptied the moment it is created.
-- drop first: replacing a big table in place holds the old and new copy at once, which the 10 GB sandbox cannot take
DROP TABLE IF EXISTS silver.slv_taxi_trip;
CREATE TABLE silver.slv_taxi_trip
CLUSTER BY service AS
SELECT
  trip_id, service, pickup_ts_local, dropoff_ts_local,
  DATE(pickup_ts_local) AS pickup_date,
  pu_location_id, do_location_id,
  payment_type_i AS payment_type,
  trip_distance_mi,
  fare_amount_d AS fare_amount, tip_amount_d AS tip_amount, total_amount_d AS total_amount,
  duration_s, dq_flags
FROM silver.v_taxi_checked
WHERE ARRAY_LENGTH(_violations) = 0
QUALIFY ROW_NUMBER() OVER (PARTITION BY trip_id) = 1;

-- ------------------------------------------------------------------ HVFHV (Uber / Lyft)
CREATE OR REPLACE VIEW silver.v_hvfhv_checked AS
WITH zones AS (SELECT ARRAY_AGG(location_id) AS ids FROM silver.slv_zone_nyc),
typed AS (
  SELECT
    TO_HEX(SHA256(ARRAY_TO_STRING([hvfhs_license_num, CAST(request_datetime AS STRING),
        CAST(pickup_datetime AS STRING), CAST(dropoff_datetime AS STRING),
        CAST(PULocationID AS STRING), CAST(DOLocationID AS STRING), CAST(trip_miles AS STRING),
        CAST(base_passenger_fare AS STRING), CAST(driver_pay AS STRING)], '|', ''))) AS trip_id,
    CASE hvfhs_license_num WHEN 'HV0002' THEN 'juno' WHEN 'HV0003' THEN 'uber'
                           WHEN 'HV0004' THEN 'via'  WHEN 'HV0005' THEN 'lyft'
                           ELSE 'hvfhv_other' END AS service,
    dispatching_base_num AS base_num,
    SAFE_CAST(request_datetime  AS DATETIME) AS request_ts_local,
    SAFE_CAST(on_scene_datetime AS DATETIME) AS on_scene_ts_local,
    SAFE_CAST(pickup_datetime   AS DATETIME) AS pickup_ts_local,
    SAFE_CAST(dropoff_datetime  AS DATETIME) AS dropoff_ts_local,
    SAFE_CAST(PULocationID AS INT64) AS pu_location_id,
    SAFE_CAST(DOLocationID AS INT64) AS do_location_id,
    SAFE_CAST(trip_miles AS FLOAT64) AS trip_distance_mi,
    SAFE_CAST(trip_time  AS INT64)   AS trip_time_s,
    ROUND(SAFE_CAST(base_passenger_fare AS FLOAT64), 2) AS base_fare_d,
    ROUND(SAFE_CAST(tips       AS FLOAT64), 2)          AS tips_d,
    ROUND(SAFE_CAST(driver_pay AS FLOAT64), 2)          AS driver_pay_d,
    ROUND(IFNULL(SAFE_CAST(tolls AS FLOAT64), 0) + IFNULL(SAFE_CAST(bcf AS FLOAT64), 0)
        + IFNULL(SAFE_CAST(sales_tax AS FLOAT64), 0) + IFNULL(SAFE_CAST(congestion_surcharge AS FLOAT64), 0)
        + IFNULL(SAFE_CAST(airport_fee AS FLOAT64), 0) + IFNULL(SAFE_CAST(cbd_congestion_fee AS FLOAT64), 0), 2)
        AS rider_fees_amount,
    wav_request_flag, wav_match_flag, shared_request_flag, shared_match_flag,
    IFNULL(REPLACE(REGEXP_EXTRACT(_source_file, r'(\d{4}[-_]\d{2})'), '_', '-'), '') AS src_month,
    TO_JSON_STRING(STRUCT(hvfhs_license_num, dispatching_base_num, request_datetime, on_scene_datetime,
        pickup_datetime, dropoff_datetime, PULocationID, DOLocationID, trip_miles, trip_time,
        base_passenger_fare, tolls, bcf, sales_tax, congestion_surcharge, airport_fee,
        cbd_congestion_fee, tips, driver_pay, shared_request_flag, shared_match_flag,
        wav_request_flag, wav_match_flag)) AS _raw_payload,
    _batch_id, _source_file
  FROM bronze.brz_hvfhv_trips
)
SELECT
  t.*,
  ARRAY(SELECT n FROM UNNEST([
    IF(COALESCE(t.pickup_ts_local  IS NULL, FALSE), 'missing_pickup_ts',  NULL),
    IF(COALESCE(t.dropoff_ts_local IS NULL, FALSE), 'missing_dropoff_ts', NULL),
    IF(COALESCE(t.pu_location_id IS NULL OR t.do_location_id IS NULL, FALSE), 'missing_zone', NULL),
    IF(COALESCE(t.dropoff_ts_local <= t.pickup_ts_local, FALSE), 'bad_time_order', NULL),
    IF(COALESCE(t.trip_distance_mi > 200, FALSE), 'distance_over_200', NULL),
    IF(COALESCE(t.src_month != '' AND FORMAT_DATETIME('%Y-%m', t.pickup_ts_local) != t.src_month, FALSE),
       'out_of_period', NULL),
    IF(COALESCE((t.pu_location_id IS NOT NULL AND t.pu_location_id NOT IN UNNEST(z.ids))
             OR (t.do_location_id IS NOT NULL AND t.do_location_id NOT IN UNNEST(z.ids)), FALSE),
       'unknown_zone', NULL)
  ]) AS n WHERE n IS NOT NULL) AS _violations,
  ARRAY(SELECT n FROM UNNEST([
    IF(COALESCE(t.trip_distance_mi IS NULL, FALSE), 'missing_distance', NULL),
    IF(COALESCE(t.trip_distance_mi <= 0, FALSE),    'zero_distance', NULL),
    IF(COALESCE(t.base_fare_d IS NULL, FALSE),      'missing_amount', NULL),
    IF(COALESCE(t.base_fare_d <= 0 OR t.driver_pay_d < 0, FALSE), 'non_positive_amount', NULL),
    IF(COALESCE(t.request_ts_local  > t.pickup_ts_local,   FALSE), 'request_after_pickup', NULL),
    IF(COALESCE(t.on_scene_ts_local < t.request_ts_local,  FALSE), 'on_scene_before_request', NULL),
    IF(COALESCE(t.on_scene_ts_local > t.pickup_ts_local,   FALSE), 'on_scene_after_pickup', NULL)
  ]) AS n WHERE n IS NOT NULL) AS dq_flags
FROM typed t CROSS JOIN zones z;

CREATE OR REPLACE VIEW silver.slv_hvfhv_trip AS
SELECT
  trip_id, service, base_num,
  request_ts_local, on_scene_ts_local, pickup_ts_local, dropoff_ts_local,
  DATE(pickup_ts_local) AS pickup_date,
  pu_location_id, do_location_id, trip_distance_mi,
  COALESCE(trip_time_s, DATETIME_DIFF(dropoff_ts_local, pickup_ts_local, SECOND)) AS duration_s,
  -- waits are NULL when the timestamps contradict each other (see the soft rules)
  IF('request_after_pickup'    NOT IN UNNEST(dq_flags), DATETIME_DIFF(pickup_ts_local,   request_ts_local,  SECOND), NULL) AS wait_s,
  IF('on_scene_before_request' NOT IN UNNEST(dq_flags), DATETIME_DIFF(on_scene_ts_local, request_ts_local,  SECOND), NULL) AS driver_arrival_s,
  IF('on_scene_after_pickup'   NOT IN UNNEST(dq_flags), DATETIME_DIFF(pickup_ts_local,   on_scene_ts_local, SECOND), NULL) AS boarding_wait_s,
  base_fare_d AS base_passenger_fare,
  rider_fees_amount,
  tips_d AS tips,
  driver_pay_d AS driver_pay,
  CASE wav_request_flag    WHEN 'Y' THEN TRUE WHEN 'N' THEN FALSE END AS wav_requested,
  CASE wav_match_flag      WHEN 'Y' THEN TRUE WHEN 'N' THEN FALSE END AS wav_matched,
  CASE shared_request_flag WHEN 'Y' THEN TRUE WHEN 'N' THEN FALSE END AS shared_requested,
  CASE shared_match_flag   WHEN 'Y' THEN TRUE WHEN 'N' THEN FALSE END AS shared_matched,
  dq_flags
FROM silver.v_hvfhv_checked
WHERE ARRAY_LENGTH(_violations) = 0
QUALIFY ROW_NUMBER() OVER (PARTITION BY trip_id) = 1;

-- ------------------------------------------------------------------ Porto
-- Trips: validate the row, parse POLYLINE (a JSON array of [lon, lat] pairs).
CREATE OR REPLACE VIEW silver.v_porto_trips_checked AS
WITH typed AS (
  SELECT
    TRIP_ID AS trip_id, TAXI_ID AS taxi_id,
    SAFE_CAST(`TIMESTAMP` AS INT64) AS start_ts,
    MISSING_DATA,
    IF(JSON_TYPE(pj) = 'array', JSON_QUERY_ARRAY(pj), NULL) AS pts,
    TO_JSON_STRING(STRUCT(TRIP_ID, TAXI_ID, `TIMESTAMP` AS ts, MISSING_DATA, POLYLINE)) AS _raw_payload,
    _batch_id, _source_file
  -- wide_number_mode 'round': the default 'exact' mode fails on ~260 k polylines whose
  -- coordinates cannot be stored exactly as FLOAT64
  FROM (SELECT *, SAFE.PARSE_JSON(POLYLINE, wide_number_mode => 'round') AS pj FROM bronze.brz_porto_trip)
)
SELECT
  t.*,
  ARRAY(SELECT n FROM UNNEST([
    IF(COALESCE(t.trip_id IS NULL OR t.taxi_id IS NULL, FALSE), 'missing_trip_or_taxi_id', NULL),
    IF(COALESCE(t.start_ts IS NULL, FALSE), 'missing_ts', NULL),
    IF(COALESCE(LOWER(t.MISSING_DATA) = 'true', FALSE), 'missing_data_flag', NULL),
    IF(COALESCE(t.pts IS NULL OR ARRAY_LENGTH(t.pts) = 0, FALSE), 'empty_polyline', NULL)
  ]) AS n WHERE n IS NOT NULL) AS _violations
FROM typed t;

CREATE OR REPLACE VIEW silver.v_porto_trips_valid AS
SELECT * FROM silver.v_porto_trips_checked
WHERE ARRAY_LENGTH(_violations) = 0
QUALIFY ROW_NUMBER() OVER (PARTITION BY trip_id, taxi_id ORDER BY start_ts) = 1;

-- Points: one row per GPS fix = trip start + 15 s x position in POLYLINE.
CREATE OR REPLACE VIEW silver.v_porto_points_checked AS
WITH pts AS (
  SELECT
    t.trip_id, t.taxi_id, seq AS point_seq,
    TIMESTAMP_SECONDS(t.start_ts + seq * 15) AS ts_utc,
    SAFE_CAST(JSON_VALUE(pt, '$[0]') AS FLOAT64) AS lon,
    SAFE_CAST(JSON_VALUE(pt, '$[1]') AS FLOAT64) AS lat,
    t._batch_id, t._source_file
  FROM silver.v_porto_trips_valid t, UNNEST(t.pts) AS pt WITH OFFSET AS seq
)
SELECT
  p.*,
  ARRAY(SELECT n FROM UNNEST([
    IF(COALESCE(p.lon = 0 AND p.lat = 0, FALSE), 'null_island_coordinates', NULL),
    IF(COALESCE(p.lon IS NULL OR p.lat IS NULL
             OR NOT (p.lon BETWEEN -8.8 AND -8.4) OR NOT (p.lat BETWEEN 40.9 AND 41.4), FALSE),
       'outside_porto', NULL)
  ]) AS n WHERE n IS NOT NULL) AS _violations
FROM pts p;

CREATE OR REPLACE VIEW silver.slv_porto_gps_point AS
SELECT trip_id, taxi_id, point_seq, ts_utc,
       DATE(ts_utc, 'Europe/Lisbon') AS point_date, lon, lat
FROM silver.v_porto_points_checked
WHERE ARRAY_LENGTH(_violations) = 0;

-- Trip summary (table, ~1.7 M rows). Distance = sum of the steps between consecutive points.
-- BigQuery's ST_DISTANCE uses the WGS84 ellipsoid; the Spark job used a spherical haversine, so
-- distances can differ by a fraction of a percent.
-- drop first: replacing a big table in place holds the old and new copy at once, which the 10 GB sandbox cannot take
DROP TABLE IF EXISTS silver.slv_porto_trip;
CREATE TABLE silver.slv_porto_trip AS
WITH steps AS (
  SELECT trip_id, taxi_id, point_seq, ts_utc, lon, lat,
         ST_DISTANCE(ST_GEOGPOINT(lon, lat),
                     ST_GEOGPOINT(LAG(lon) OVER (PARTITION BY trip_id, taxi_id ORDER BY point_seq),
                                  LAG(lat) OVER (PARTITION BY trip_id, taxi_id ORDER BY point_seq))) / 1000 AS step_km
  FROM silver.slv_porto_gps_point
)
SELECT
  trip_id, taxi_id,
  DATETIME(MIN(ts_utc), 'Europe/Lisbon') AS start_ts_local,
  DATETIME(MAX(ts_utc), 'Europe/Lisbon') AS end_ts_local,
  MIN_BY(lon, point_seq) AS start_lon, MIN_BY(lat, point_seq) AS start_lat,
  MAX_BY(lon, point_seq) AS end_lon,   MAX_BY(lat, point_seq) AS end_lat,
  IFNULL(SUM(step_km), 0.0) AS distance_km,
  TIMESTAMP_DIFF(MAX(ts_utc), MIN(ts_utc), SECOND) AS duration_s,
  -- a trip needs two points to have a duration and distance
  COUNT(*) >= 2 AS is_complete
FROM steps
GROUP BY trip_id, taxi_id;

-- ------------------------------------------------------------------ quarantine
-- drop first: replacing a big table in place holds the old and new copy at once, which the 10 GB sandbox cannot take
DROP TABLE IF EXISTS silver.slv_quarantine;
CREATE TABLE silver.slv_quarantine AS
WITH q AS (
  SELECT CONCAT('taxi_', service) AS source, ARRAY_TO_STRING(_violations, ',') AS rule_names,
         _raw_payload AS raw_payload, _batch_id, _source_file
  FROM silver.v_taxi_checked WHERE ARRAY_LENGTH(_violations) > 0
  UNION ALL
  SELECT 'hvfhv', ARRAY_TO_STRING(_violations, ','), _raw_payload, _batch_id, _source_file
  FROM silver.v_hvfhv_checked WHERE ARRAY_LENGTH(_violations) > 0
  UNION ALL
  SELECT 'porto_trip', ARRAY_TO_STRING(_violations, ','), _raw_payload, _batch_id, _source_file
  FROM silver.v_porto_trips_checked WHERE ARRAY_LENGTH(_violations) > 0
  UNION ALL
  SELECT 'porto_point', ARRAY_TO_STRING(_violations, ','),
         TO_JSON_STRING(STRUCT(trip_id, taxi_id, point_seq, lon, lat)), _batch_id, _source_file
  FROM silver.v_porto_points_checked WHERE ARRAY_LENGTH(_violations) > 0
),
keyed AS (
  SELECT TO_HEX(SHA256(CONCAT(source, '|', raw_payload))) AS record_id, source, rule_names,
         raw_payload, _batch_id, _source_file, CURRENT_TIMESTAMP() AS quarantined_at
  FROM q
)
SELECT * FROM keyed
WHERE TRUE
QUALIFY ROW_NUMBER() OVER (PARTITION BY record_id) = 1;

-- ------------------------------------------------------------------ summary
SELECT source, rule_names, COUNT(*) AS rows_rejected
FROM silver.slv_quarantine
GROUP BY source, rule_names
ORDER BY source, rule_names;
