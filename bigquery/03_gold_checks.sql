-- Row counts and referential checks for Gold.
-- Local PySpark run for comparison: fct_trip NYC 24,660,163 / POR 1,673,781 rows.

SELECT 'fct_trip ' || city_key AS check_name, COUNT(*) AS value FROM gold.fct_trip GROUP BY city_key
UNION ALL SELECT 'fct_vehicle_activity_hour', COUNT(*) FROM gold.fct_vehicle_activity_hour
UNION ALL SELECT 'dim_zone', COUNT(*) FROM gold.dim_zone
UNION ALL SELECT 'dim_vehicle', COUNT(*) FROM gold.dim_vehicle
UNION ALL SELECT 'dim_date', COUNT(*) FROM gold.dim_date
UNION ALL SELECT 'agg_zone_hour', COUNT(*) FROM gold.agg_zone_hour
UNION ALL SELECT 'agg_payment_day', COUNT(*) FROM gold.agg_payment_day
UNION ALL SELECT 'agg_vehicle_day', COUNT(*) FROM gold.agg_vehicle_day
UNION ALL SELECT 'agg_demand_supply_zone_hour', COUNT(*) FROM gold.agg_demand_supply_zone_hour
-- every key used by the fact must exist in its dimension (expect 0 orphans)
UNION ALL SELECT 'orphan pickup zones', COUNT(*) FROM (SELECT DISTINCT pickup_zone_key k FROM gold.fct_trip) f
          LEFT JOIN gold.dim_zone z ON z.zone_key = f.k WHERE z.zone_key IS NULL
UNION ALL SELECT 'orphan dropoff zones', COUNT(*) FROM (SELECT DISTINCT dropoff_zone_key k FROM gold.fct_trip) f
          LEFT JOIN gold.dim_zone z ON z.zone_key = f.k WHERE z.zone_key IS NULL
UNION ALL SELECT 'orphan vehicles', COUNT(*) FROM (SELECT DISTINCT vehicle_key k FROM gold.fct_trip) f
          LEFT JOIN gold.dim_vehicle v ON v.vehicle_key = f.k WHERE v.vehicle_key IS NULL
UNION ALL SELECT 'orphan payment types', COUNT(*) FROM (SELECT DISTINCT payment_type_key k FROM gold.fct_trip) f
          LEFT JOIN gold.dim_payment_type p ON p.payment_type_key = f.k WHERE p.payment_type_key IS NULL
ORDER BY check_name;
