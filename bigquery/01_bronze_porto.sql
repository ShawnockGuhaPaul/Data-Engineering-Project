-- Bronze: Porto taxi trips (train.csv). All columns stay text; only the 5 allowlisted columns are kept.

CREATE OR REPLACE TABLE bronze.brz_porto_trip AS
SELECT
  TRIP_ID, TAXI_ID, `TIMESTAMP`, MISSING_DATA, POLYLINE,
  FORMAT_TIMESTAMP('BRZ-%Y%m%d%H%M%S', CURRENT_TIMESTAMP()) AS _batch_id,
  'train.csv'                                              AS _source_file,
  CURRENT_TIMESTAMP()                                      AS _ingested_at
FROM bronze.raw_porto;

DROP TABLE bronze.raw_porto;

SELECT 'bronze.brz_porto_trip' AS table_name, COUNT(*) AS row_count FROM bronze.brz_porto_trip;
