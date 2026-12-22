-- Bronze: yellow, green and the zone lookup (allowlisted columns + lineage columns).

DECLARE batch_id STRING DEFAULT FORMAT_TIMESTAMP('BRZ-%Y%m%d%H%M%S', CURRENT_TIMESTAMP());

CREATE OR REPLACE TABLE bronze.brz_yellow_trips AS
SELECT
  SAFE_CAST(tpep_pickup_datetime  AS DATETIME) AS tpep_pickup_datetime,
  SAFE_CAST(tpep_dropoff_datetime AS DATETIME) AS tpep_dropoff_datetime,
  PULocationID, DOLocationID, trip_distance, payment_type, fare_amount, tip_amount, total_amount,
  batch_id AS _batch_id, 'yellow_tripdata_2026-01' AS _source_file, CURRENT_TIMESTAMP() AS _ingested_at
FROM bronze.raw_yellow;

CREATE OR REPLACE TABLE bronze.brz_green_trips AS
SELECT
  SAFE_CAST(lpep_pickup_datetime  AS DATETIME) AS lpep_pickup_datetime,
  SAFE_CAST(lpep_dropoff_datetime AS DATETIME) AS lpep_dropoff_datetime,
  PULocationID, DOLocationID, trip_distance, payment_type, fare_amount, tip_amount, total_amount,
  batch_id AS _batch_id, 'green_tripdata_2026-01' AS _source_file, CURRENT_TIMESTAMP() AS _ingested_at
FROM bronze.raw_green;

CREATE OR REPLACE TABLE bronze.brz_zone_lookup AS
SELECT LocationID, Borough, Zone, service_zone,
       batch_id AS _batch_id, 'taxi_zone_lookup.csv' AS _source_file, CURRENT_TIMESTAMP() AS _ingested_at
FROM bronze.raw_zone;

DROP TABLE bronze.raw_yellow;
DROP TABLE bronze.raw_green;
DROP TABLE bronze.raw_zone;

SELECT 'brz_yellow_trips' AS table_name, COUNT(*) AS row_count FROM bronze.brz_yellow_trips
UNION ALL SELECT 'brz_green_trips', COUNT(*) FROM bronze.brz_green_trips
UNION ALL SELECT 'brz_zone_lookup', COUNT(*) FROM bronze.brz_zone_lookup;
