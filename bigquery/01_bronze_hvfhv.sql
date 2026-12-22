-- Bronze: HVFHV (Uber/Lyft). Copies the allowlisted columns from the staging table
-- bronze.raw_hvfhv (loaded by run.sh) and adds the lineage columns, then drops the staging table.
--
-- Lineage values are kept short on purpose: this table has ~21 M rows and the sandbox allows 10 GB.
-- Sandbox fallback if storage runs out: add  WHERE pickup_datetime < DATETIME '2026-01-11'
-- (about the first 10 days) to the SELECT below.

CREATE OR REPLACE TABLE bronze.brz_hvfhv_trips AS
SELECT
  hvfhs_license_num,
  dispatching_base_num,
  SAFE_CAST(request_datetime  AS DATETIME) AS request_datetime,
  SAFE_CAST(on_scene_datetime AS DATETIME) AS on_scene_datetime,
  SAFE_CAST(pickup_datetime   AS DATETIME) AS pickup_datetime,
  SAFE_CAST(dropoff_datetime  AS DATETIME) AS dropoff_datetime,
  PULocationID, DOLocationID, trip_miles, trip_time, base_passenger_fare,
  tolls, bcf, sales_tax, congestion_surcharge, airport_fee, cbd_congestion_fee,
  tips, driver_pay, shared_request_flag, shared_match_flag, wav_request_flag, wav_match_flag,
  FORMAT_TIMESTAMP('BRZ-%Y%m%d%H%M%S', CURRENT_TIMESTAMP()) AS _batch_id,
  'hvfhv_tripdata_2026-01'                                 AS _source_file,
  CURRENT_TIMESTAMP()                                      AS _ingested_at
FROM bronze.raw_hvfhv;

DROP TABLE bronze.raw_hvfhv;

SELECT 'bronze.brz_hvfhv_trips' AS table_name, COUNT(*) AS row_count FROM bronze.brz_hvfhv_trips;
