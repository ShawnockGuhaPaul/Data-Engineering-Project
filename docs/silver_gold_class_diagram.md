# Silver and Gold data class diagram

Derived from `pipelines/m2_bronze_to_silver.py` and `pipelines/m2_silver_to_gold.py`.
Gold keys are deterministic strings (e.g. `NYC-161`, `POR-20000589`). Dotted arrows are
lineage (Silver -> Gold); solid lines are foreign-key relationships.

## Silver layer

```mermaid
classDiagram
    direction LR

    class dim_zone_nyc {
        +int location_id PK
        string borough
        string zone_name
        string service_zone
    }
    class nyc_yellow_trips {
        +string trip_id PK
        string service = yellow
        int vendor_id
        timestamp pickup_ts_local
        timestamp dropoff_ts_local
        timestamp pickup_ts_utc
        timestamp dropoff_ts_utc
        date pickup_date partition
        int passenger_count
        double trip_distance_mi
        int pu_location_id FK
        int do_location_id FK
        int payment_type
        decimal fare_amount
        decimal tip_amount
        decimal total_amount
        long duration_s
        string _batch_id
        string _source_file
        timestamp _silver_loaded_at
    }
    class nyc_hvfhv_trips {
        +string trip_id PK
        string service
        string license_num
        string base_num
        timestamp request_ts_local
        timestamp on_scene_ts_local
        timestamp pickup_ts_local
        timestamp dropoff_ts_local
        timestamp pickup_ts_utc
        timestamp dropoff_ts_utc
        date pickup_date partition
        double trip_distance_mi
        long duration_s
        long wait_s
        int pu_location_id FK
        int do_location_id FK
        decimal base_passenger_fare
        decimal tips
        decimal driver_pay
        boolean shared_requested
        boolean shared_matched
        boolean wav_requested
        boolean wav_matched
        string _batch_id
        string _source_file
        timestamp _silver_loaded_at
    }
    class porto_gps_points {
        +string trip_id PK
        +string taxi_id PK
        +timestamp ts_utc PK
        string call_type
        timestamp ts_local
        date point_date partition
        double lon
        double lat
        string _batch_id
        string _source_file
        timestamp _silver_loaded_at
    }
    class porto_trips {
        +string trip_id PK
        +string taxi_id PK
        string call_type
        timestamp start_ts_utc
        timestamp end_ts_utc
        timestamp start_ts_local
        timestamp end_ts_local
        int n_points
        double start_lon
        double start_lat
        double end_lon
        double end_lat
        double distance_km
        long duration_s
        boolean is_complete
    }
    class quarantine {
        +string record_id PK
        string source
        string rule_names
        string raw_payload
        string _batch_id
        string _source_file
        timestamp quarantined_at
    }

    dim_zone_nyc "1" <-- "0..*" nyc_yellow_trips : pu/do_location_id
    dim_zone_nyc "1" <-- "0..*" nyc_hvfhv_trips : pu/do_location_id
    porto_gps_points "2..*" --> "1" porto_trips : aggregated (rebuilt each run)
    nyc_yellow_trips ..> quarantine : rejected rows
    nyc_hvfhv_trips ..> quarantine : rejected rows
    porto_gps_points ..> quarantine : rejected rows
```

## Gold layer (star schema)

```mermaid
classDiagram
    direction TB

    class fct_trip {
        +string trip_id PK
        string city_key FK
        string service_key FK
        string pickup_zone_key FK
        string dropoff_zone_key FK
        string vehicle_key FK
        int payment_type_key FK
        int date_key FK
        timestamp pickup_hour_ts
        timestamp pickup_ts_local
        timestamp dropoff_ts_local
        double distance_km
        long duration_s
        long wait_s
        double fare_amount
        double tip_amount
        double total_amount
        double driver_pay
        boolean special_request
        boolean unfulfilled_request
    }
    class dim_city {
        +string city_key PK
        string city_name
        string country
        string timezone
    }
    class dim_service {
        +string service_key PK
        string service_name
        string city_key FK
        string service_type
    }
    class dim_zone {
        +string zone_key PK
        string city_key FK
        string zone_name
        string area
        string service_zone
        double centroid_lon
        double centroid_lat
    }
    class dim_vehicle {
        +string vehicle_key PK
        string city_key FK
        string service_key FK
        string vehicle_type
    }
    class dim_payment_type {
        +int payment_type_key PK
        string payment_type_name
        boolean is_failed
    }
    class dim_date {
        +int date_key PK
        date date
        int year
        int month
        int day
        string day_name
        boolean is_weekend
    }
    class agg_zone_hour {
        city_key FK
        service_key FK
        pickup_zone_key FK
        pickup_hour_ts
        date_key FK
        long trips
        double revenue
        double avg_fare
        double avg_distance_km
        double avg_duration_s
        double avg_wait_s
        long special_requests
        long unfulfilled_requests
        double unmatched_request_rate_proxy
    }
    class fct_vehicle_hour {
        vehicle_key FK
        city_key FK
        service_key FK
        pickup_hour_ts
        date_key FK
        long trips
        long trip_seconds
        double driver_pay
        double tips
        double utilisation
    }
    class agg_vehicle_day {
        vehicle_key FK
        city_key FK
        service_key FK
        date_key FK
        long trips
        long trip_seconds
        long active_hours
        double driver_pay
        double avg_hourly_utilisation
        double driver_pay_per_trip
    }
    class agg_payment_day {
        city_key FK
        service_key FK
        date_key FK
        int payment_type_key FK
        long trips
        double total_amount
        double share_of_trips
    }

    dim_city "1" <-- "0..*" dim_service
    dim_city "1" <-- "0..*" dim_zone
    dim_city "1" <-- "0..*" dim_vehicle
    dim_service "1" <-- "0..*" dim_vehicle

    fct_trip "0..*" --> "1" dim_city
    fct_trip "0..*" --> "1" dim_service
    fct_trip "0..*" --> "1" dim_zone : pickup_zone_key
    fct_trip "0..*" --> "1" dim_zone : dropoff_zone_key
    fct_trip "0..*" --> "1" dim_vehicle
    fct_trip "0..*" --> "1" dim_payment_type
    fct_trip "0..*" --> "1" dim_date

    fct_trip ..> agg_zone_hour : Q1 Q4 Q5
    fct_trip ..> fct_vehicle_hour : Q3
    fct_vehicle_hour ..> agg_vehicle_day : Q3
    fct_trip ..> agg_payment_day : Q6
    agg_zone_hour "0..*" --> "1" dim_zone
    agg_zone_hour "0..*" --> "1" dim_date
    agg_vehicle_day "0..*" --> "1" dim_vehicle
    agg_vehicle_day "0..*" --> "1" dim_date
    agg_payment_day "0..*" --> "1" dim_payment_type
    agg_payment_day "0..*" --> "1" dim_date
```

## Silver -> Gold lineage

```mermaid
flowchart LR
    Y[nyc_yellow_trips] --> F[fct_trip]
    H[nyc_hvfhv_trips] --> F
    P[porto_trips<br/>is_complete only] --> F
    Z[dim_zone_nyc] --> DZ[dim_zone]
    P --> DZ
    F --> DV[dim_vehicle]
    F --> DD[dim_date]
    F --> AZ[agg_zone_hour]
    F --> VH[fct_vehicle_hour] --> AV[agg_vehicle_day]
    F --> AP[agg_payment_day]
```
