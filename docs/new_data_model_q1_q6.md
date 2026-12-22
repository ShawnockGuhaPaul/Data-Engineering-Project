# New data model for Q1–Q6 (Bronze → Silver → Gold)

Design proposal built from the project plan and the real sample files in `data/raw/New folder/`
(profiled with Spark; see section 11). Nothing here is implemented yet. Q7 (ML forecast) is out of scope.

| # | Question (from the plan) |
|---|---|
| Q1 | Trips, revenue and average fare by zone, hour and day |
| Q2 | Demand vs supply by zone and hour |
| Q3 | Vehicle utilisation and driver earnings |
| Q4 | Pickup wait time, trip duration and distance |
| Q5 | Unmatched request rate |
| Q6 | Payment mix and failed payments |

## 1. The source files and what they can give us

| File | Format | Rows | Used for |
|---|---|---|---|
| `yellow_tripdata_2026-01.parquet` | parquet, typed | 3,724,889 | Q1, Q4 (no wait), Q6 |
| `green_tripdata_2026-01.parquet` | parquet, typed | 40,272 | Same as yellow (a second taxi service) |
| `High_Volume_For-Hire_Vehicle…_2026-01.parquet` | parquet, typed | 20,940,373 | Q1–Q5 (Uber and Lyft only) |
| `taxi_zone_lookup.csv` | CSV | 265 | Zone dimension |
| `train.csv` (Porto, ECML/PKDD 2015) | CSV, one row per trip with GPS points packed in `POLYLINE` | 1,710,670 trips, about 83.4M points, 448 taxis | Q2 supply, Q3 utilisation |

Not used: `For-Hire-Vehicle_tripdata` (no fare or request time), and the Porto `test` and `solution` files (prediction-challenge files).

Limits that no table design can remove:
- NYC has no driver IDs. HVFHV has only two dispatching bases, so Q3 for NYC is effectively **per company** (Uber, Lyft); yellow and green are one fleet each. Only Porto has a per-taxi grain.
- There are no cancellations anywhere, so Q5 is a **proxy**. In the data, every wheelchair request was matched (50,462 requests, 0 unmatched), so only **shared** requests (414,004 requests, 176,385 not matched) give a non-zero rate, and "not matched" means no co-rider was found, not a failed ride.
- There is no idle-driver data, so Q2 supply is an **estimate**.
- Only yellow and green have a payment type, so Q6 covers those two.
- Porto GPS covers trips only, so Porto "utilisation" is trip time over the taxi's active window that day, not idle time.
- Porto is July 2013 – June 2014 and NYC is January 2026. They never overlap in time, so do not compare the two cities by date.

## 2. One fact table or many?

**Not everything goes into one fact table.** A fact table has one grain (what one row means), and the questions need two grains:

| Fact table | One row is | Holds | Answers |
|---|---|---|---|
| `fct_trip` | one completed trip (yellow, green, HVFHV and Porto together) | times, zones, distance, duration, waits, fare, tip, revenue, driver pay, request flags | Q1, Q4, Q5, Q6 |
| `fct_vehicle_activity_hour` | one vehicle in one zone in one hour | busy seconds, trips started, pings, driver pay | Q2 (supply), Q3 |

All trip sources share `fct_trip`, with NULL where a source lacks a column (Porto has no fare). Vehicle questions (Q2, Q3) are about time and capacity, not individual trips, so they need the second table.

There are also **7 dimension tables** and **4 summary tables** (`agg_*`) built from the facts. The dimensions describe the facts; the summaries are pre-computed answers.

## 3. All tables at a glance

| Layer | Tables |
|---|---|
| **Bronze** (raw copy, allowlisted columns) | `brz_yellow_trips`, `brz_green_trips`, `brz_hvfhv_trips`, `brz_zone_lookup`, `brz_porto_trip` |
| **Silver** (clean, typed) | `slv_taxi_trip` (yellow + green), `slv_hvfhv_trip`, `slv_porto_gps_point`, `slv_porto_trip`, `slv_zone_nyc`, `slv_quarantine`; reference lists `ref_payment_type`, `ref_hvfhv_service` |
| **Gold facts** | `fct_trip`, `fct_vehicle_activity_hour` |
| **Gold dimensions** | `dim_date`, `dim_hour`, `dim_zone`, `dim_vehicle`, `dim_payment_type` |
| **Gold summaries** | `agg_zone_hour`, `agg_demand_supply_zone_hour`, `agg_vehicle_day`, `agg_payment_day` |

```mermaid
flowchart LR
  subgraph RAW[Raw files]
    r1[yellow parquet]:::r
    r1b[green parquet]:::r
    r2[hvfhv parquet]:::r
    r3[zone lookup csv]:::r
    r4[porto train.csv]:::r
  end
  subgraph BRZ[Bronze]
    b1[brz_yellow_trips]
    b1b[brz_green_trips]
    b2[brz_hvfhv_trips]
    b3[brz_zone_lookup]
    b4[brz_porto_trip]
  end
  subgraph SLV[Silver]
    s1[slv_taxi_trip]
    s2[slv_hvfhv_trip]
    s3[slv_zone_nyc]
    s4[slv_porto_gps_point]
    s5[slv_porto_trip]
    sq[slv_quarantine]
    ref[ref_payment_type<br/>ref_hvfhv_service]
  end
  subgraph GLD[Gold]
    f1[fct_trip]
    f2[fct_vehicle_activity_hour]
    d[5 dimensions]
    a[4 agg_ tables]
  end
  r1-->b1-->s1
  r1b-->b1b-->s1
  s1-->f1
  r2-->b2-->s2-->f1
  r3-->b3-->s3-->d
  r4-->b4-->s4-->s5-->f1
  s4-->f2
  f1-->f2
  ref-->d
  f1-->a
  f2-->a
  b1 & b1b & b2 & b4 -.rejected.-> sq
  classDef r fill:#eee,stroke:#999
```

## 4. Bronze: raw copy, lean allowlist

One table per raw file (yellow and green are separate files, so separate tables). **Parquet columns keep their native types** (the source is already typed). **CSV columns are stored as strings.** Source column names are unchanged, plus `_batch_id`, `_source_file`, `_ingested_at`. Only columns needed by Q1–Q6, a validation rule or lineage are ingested.

| Table | Columns ingested | Left out |
|---|---|---|
| `brz_yellow_trips` | tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, trip_distance, payment_type, fare_amount, tip_amount, total_amount | VendorID, passenger_count, RatecodeID, store_and_fwd_flag, extra, mta_tax, tolls_amount, improvement_surcharge, congestion_surcharge, Airport_fee, cbd_congestion_fee |
| `brz_green_trips` | lpep_pickup_datetime, lpep_dropoff_datetime, PULocationID, DOLocationID, trip_distance, payment_type, fare_amount, tip_amount, total_amount | VendorID, store_and_fwd_flag, RatecodeID, passenger_count, extra, mta_tax, tolls_amount, ehail_fee, improvement_surcharge, trip_type, congestion_surcharge, cbd_congestion_fee |
| `brz_hvfhv_trips` | hvfhs_license_num, dispatching_base_num, request_datetime, on_scene_datetime, pickup_datetime, dropoff_datetime, PULocationID, DOLocationID, trip_miles, trip_time, base_passenger_fare, tolls, bcf, sales_tax, congestion_surcharge, airport_fee, cbd_congestion_fee, tips, driver_pay, shared_request_flag, shared_match_flag, wav_request_flag, wav_match_flag | originating_base_num, access_a_ride_flag |
| `brz_zone_lookup` | LocationID, Borough, Zone, service_zone | none |
| `brz_porto_trip` | TRIP_ID, TAXI_ID, TIMESTAMP, MISSING_DATA, POLYLINE | CALL_TYPE, ORIGIN_CALL, ORIGIN_STAND, DAY_TYPE |

Trade-off: a column left out here can only be recovered by re-reading the raw file. If raw files might be deleted later, ingest the full column set instead.

## 5. Silver: clean, typed, flagged

Each raw row either lands in a Silver table or in `slv_quarantine`, never silently dropped. Two kinds of problem:

| Kind | Rules | Action |
|---|---|---|
| **Hard** (row unusable) | missing pickup or dropoff time, missing or unknown zone, dropoff ≤ pickup, distance > 200, pickup outside the file's month. Porto: `MISSING_DATA` true, empty `POLYLINE`, a point outside Porto or at (0, 0) | Row goes to `slv_quarantine` with the rule names and raw payload |
| **Soft** (row usable, value suspect) | zero or negative fare, total or driver pay; zero distance; request after pickup (`wait_s` set to NULL); on-scene before request (`driver_arrival_s` set to NULL) | Row stays, with the rule in `dq_flags` |

Soft rules are what keep **failed payments** (no charge, dispute: often zero or negative amounts) available for Q6.

| Silver table | Columns |
|---|---|
| `slv_taxi_trip` | **trip_id** (SHA-256 of service + 8 columns), service (`yellow` / `green`), pickup_ts_local, dropoff_ts_local, pickup_date (partition), pu_location_id, do_location_id, payment_type, trip_distance_mi, fare_amount, tip_amount, total_amount, duration_s, dq_flags |
| `slv_hvfhv_trip` | **trip_id**, service (from license number), base_num, request_ts_local, on_scene_ts_local, pickup_ts_local, dropoff_ts_local, pickup_date (partition), pu_location_id, do_location_id, trip_distance_mi, duration_s, wait_s (request → pickup), driver_arrival_s (request → on scene), boarding_wait_s (on scene → pickup), base_passenger_fare, rider_fees_amount (tolls + bcf + sales_tax + congestion + airport + cbd fee), tips, driver_pay, wav_requested, wav_matched, shared_requested, shared_matched, dq_flags |
| `slv_porto_gps_point` | **trip_id, taxi_id, point_seq**, ts_utc (trip start + 15 s × point_seq), point_date (partition), lon, lat. Built by exploding `POLYLINE` |
| `slv_porto_trip` | **trip_id, taxi_id**, start_ts_local, end_ts_local, start_lon/lat, end_lon/lat, distance_km (sum of haversine steps), duration_s, is_complete (≥ 2 points) |
| `slv_zone_nyc` | **location_id**, borough, zone_name, service_zone (the real lookup already includes 264 and 265) |
| `slv_quarantine` | **record_id**, source, rule_names, raw_payload, quarantined_at |
| `ref_payment_type` | payment_type code, name, is_failed (typed in once from the TLC data dictionary, plus -1 = Not recorded) |
| `ref_hvfhv_service` | license number → service (HV0002 juno, HV0003 uber, HV0004 via, HV0005 lyft). Only HV0003 and HV0005 appear in the data |

## 6. Gold: facts

### `fct_trip` (grain: one trip)

| Column | Source | Calculated how |
|---|---|---|
| trip_id (PK) | Silver trip tables | taxi and HVFHV: `trip_id`; Porto: `trip_id + "-" + taxi_id` |
| city_key | constant | `NYC` or `POR` |
| service_key | taxi = `service`; HVFHV = `service`; Porto = `porto_taxi` | |
| vehicle_key | yellow and green: one fleet each; HVFHV: dispatching base; Porto: taxi | `NYC-yellow-fleet`, `NYC-green-fleet`, `NYC-<service>-<base_num>` or `POR-<taxi_id>` |
| pickup_zone_key, dropoff_zone_key | location IDs; Porto start/end coordinates | `NYC-<id>` or Porto grid cell `POR-<floor(lon/0.01)>_<floor(lat/0.01)>` |
| payment_type_key | taxi `payment_type`; others | null or HVFHV/Porto becomes -1 |
| pickup_date_key | `pickup_ts_local` | `yyyyMMdd` |
| pickup_hour_key | `pickup_ts_local` | hour of day, 0–23 |
| pickup_hour_ts | `pickup_ts_local` | truncated to the hour |
| request_hour_ts | HVFHV `request_ts_local`; others = `pickup_hour_ts` | truncated to the hour (demand time for Q2) |
| pickup_ts_local, dropoff_ts_local | Silver | copied (Porto from start/end) |
| distance_km | miles × 1.609344; Porto already km | |
| duration_s | Silver | copied |
| wait_s | HVFHV only | pickup − request; NULL for others |
| driver_arrival_s | HVFHV only | on scene − request; NULL for others |
| boarding_wait_s | HVFHV only | pickup − on scene; NULL for others |
| fare_amount | taxi `fare_amount`; HVFHV `base_passenger_fare` | base fare, comparable across services |
| tip_amount | taxi `tip_amount`; HVFHV `tips` | NULL for Porto |
| revenue_amount | taxi `total_amount`; HVFHV `base_passenger_fare + rider_fees_amount + tips` | what the rider paid in total, so Q1 revenue is like-for-like. (Cash tips are not recorded in taxi data.) |
| driver_pay | HVFHV only | |
| wav_requested, wav_matched, shared_requested, shared_matched | HVFHV only | the four flags, kept separate so Q5 can report each type |
| is_revenue_trip | calculated | true when `dq_flags` has no `non_positive_amount` |
| dq_flags | Silver | copied |

### `fct_vehicle_activity_hour` (grain: vehicle × zone × hour)

| Column | How it is built |
|---|---|
| vehicle_key, zone_key, hour_ts, date_key | key columns |
| busy_seconds | NYC: each trip is split across the hours it overlaps, and the seconds in each hour are summed (a 08:50–09:10 trip counts 600 s in each hour). Porto: ping count × 15 s |
| trips_started | trips whose pickup falls in that hour |
| pings | Porto GPS points in that zone-hour (NYC = NULL) |
| driver_pay | allocated by busy-second share (HVFHV only) |
| first_activity_ts, last_activity_ts | earliest and latest pickup, dropoff or ping in the group (for the daily active window) |

NYC zone = pickup zone of the trip. Porto zone comes from each GPS point's grid cell.

## 7. Gold: dimensions, how each is built and mapped

| Dimension | Key | Columns | Built from | How `fct_trip` links to it |
|---|---|---|---|---|
| `dim_zone` | zone_key | zone_name, area | NYC: `slv_zone_nyc`, key = `NYC-<location_id>`, area = borough. Porto: distinct grid cells found in the GPS coordinates, key = `POR-<x>_<y>`, name = "Grid POR-…", area = "Porto" | `pickup_zone_key`, `dropoff_zone_key` (two links to one dimension) |
| `dim_vehicle` | vehicle_key | vehicle_grain (`fleet`, `base` or `taxi`) | yellow and green: one fleet row each. HVFHV: one row per distinct (service, `base_num`) (2 in the data). Porto: distinct taxi IDs (448) | `fct_trip.vehicle_key`, `fct_vehicle_activity_hour.vehicle_key` |
| `dim_payment_type` | payment_type_key | name, is_failed | `ref_payment_type` | `fct_trip.payment_type_key` |
| `dim_date` | date_key (`yyyyMMdd`) | date | one row per distinct trip date (not a continuous calendar, because Porto 2013–14 and NYC 2026 are far apart) | `pickup_date_key` |
| `dim_hour` | hour_key (0–23) | hour_label | generated, 24 rows | `pickup_hour_key` |

There is no `dim_city` or `dim_service` table: no question needs a city or service name, so `city_key` (`NYC`, `POR`) and `service_key` (`yellow`, `green`, `uber`, `lyft`, `porto_taxi`, ...) stay as plain codes in the facts and summaries.

How the keys line up: the key is built the same way in the dimension and the fact (`"NYC-" + location_id`), so a join needs no lookup table. Keys are deterministic text, so a rebuild gives the same keys. A check after each Gold build should confirm that every key in the facts exists in its dimension.

```mermaid
erDiagram
  fct_trip }o--|| dim_zone : "pickup_zone_key / dropoff_zone_key"
  fct_trip }o--|| dim_vehicle : vehicle_key
  fct_trip }o--|| dim_payment_type : payment_type_key
  fct_trip }o--|| dim_date : pickup_date_key
  fct_trip }o--|| dim_hour : pickup_hour_key
  fct_vehicle_activity_hour }o--|| dim_vehicle : vehicle_key
  fct_vehicle_activity_hour }o--|| dim_zone : zone_key
  fct_vehicle_activity_hour }o--|| dim_date : date_key
  fct_trip {
    string trip_id PK
    string city_key
    string service_key
    string vehicle_key FK
    string pickup_zone_key FK
    string dropoff_zone_key FK
    int payment_type_key FK
    int pickup_date_key FK
    int pickup_hour_key FK
    timestamp pickup_hour_ts
    timestamp request_hour_ts
    double distance_km
    long duration_s
    long wait_s
    long driver_arrival_s
    long boarding_wait_s
    double fare_amount
    double tip_amount
    double revenue_amount
    double driver_pay
    boolean wav_requested
    boolean wav_matched
    boolean shared_requested
    boolean shared_matched
    boolean is_revenue_trip
  }
  fct_vehicle_activity_hour {
    string vehicle_key FK
    string zone_key FK
    timestamp hour_ts
    int date_key FK
    long busy_seconds
    long trips_started
    long pings
    double driver_pay
    timestamp first_activity_ts
    timestamp last_activity_ts
  }
  dim_zone {
    string zone_key PK
    string zone_name
    string area
  }
  dim_vehicle {
    string vehicle_key PK
    string vehicle_grain
  }
  dim_payment_type {
    int payment_type_key PK
    string name
    boolean is_failed
  }
  dim_date {
    int date_key PK
    date date
  }
  dim_hour {
    int hour_key PK
    string hour_label
  }
```

## 8. Gold: summary tables (additive measures only)

They store sums and counts, never averages, so a zone-hour table can be rolled up to a day and stay correct. Averages are computed at query time (`sum_x / count`).

| Table | Grain | Measures |
|---|---|---|
| `agg_zone_hour` | city, service, pickup zone, hour | trips, revenue_trips, sum_revenue_amount, sum_fare_amount, sum_distance_km, sum_duration_s, wait_trips, sum_wait_s, arrival_trips, sum_driver_arrival_s, boarding_trips, sum_boarding_wait_s, wav_requests, wav_unmatched, shared_requests, shared_unmatched |
| `agg_demand_supply_zone_hour` | city, zone, hour | demand_requests, supply_estimate, supply_method, demand_per_supply |
| `agg_vehicle_day` | vehicle, day | trips, busy_seconds, active_hours, shift_seconds, sum_driver_pay, utilisation, earnings_per_busy_hour, earnings_basis |
| `agg_payment_day` | city, service, day, payment type | trips, sum_revenue_amount, share_of_trips |

## 9. Which columns each question needs

| Q | Table(s) | Columns used | Formula |
|---|---|---|---|
| **Q1** | `agg_zone_hour` + `dim_zone`, `dim_date`, `dim_hour` | pickup_zone_key, pickup_hour_ts, date_key, trips, revenue_trips, sum_revenue_amount, sum_fare_amount | trips; revenue = `sum_revenue_amount` (revenue trips only, what the rider paid); average fare = `sum_fare_amount / revenue_trips` |
| **Q2** | `agg_demand_supply_zone_hour` + `dim_zone` | demand: `fct_trip.request_hour_ts`, `pickup_zone_key`; supply: `fct_vehicle_activity_hour.vehicle_key`, `zone_key`, `hour_ts`, `busy_seconds`, `pings` | demand = trips by request hour; supply = Porto distinct taxis with a point in the zone-hour, NYC = `busy_seconds / 3600` ("busy vehicles"); ratio = demand / supply |
| **Q3** | `agg_vehicle_day` + `dim_vehicle`, `dim_date` | `vehicle_key`, `busy_seconds`, `first_activity_ts`, `last_activity_ts`, `driver_pay`, `trips_started` | utilisation = busy seconds / active window (Porto taxis only; fleets and bases = NULL). Earnings = `sum_driver_pay`, per trip and per busy hour (HVFHV only; effectively Uber and Lyft) |
| **Q4** | `agg_zone_hour` (or `fct_trip` directly) | `sum_wait_s`, `wait_trips`, `sum_driver_arrival_s`, `arrival_trips`, `sum_boarding_wait_s`, `boarding_trips`, `sum_duration_s`, `sum_distance_km`, `trips` | average wait = `sum_wait_s / wait_trips`, split into driver arrival and boarding wait; duration and distance work the same way. Wait columns exist for HVFHV only |
| **Q5** | `agg_zone_hour` | `wav_requests`, `wav_unmatched`, `shared_requests`, `shared_unmatched` (from the four flags in `fct_trip`) | per request type: unmatched / requests. HVFHV only. Wheelchair is 0% unmatched in the data; shared is about 43%. Proxy, not cancellations |
| **Q6** | `agg_payment_day` + `dim_payment_type` | `payment_type_key`, `trips`, `sum_revenue_amount`, `is_failed` | mix = `trips / sum(trips)` per day and service; failed = rows where `dim_payment_type.is_failed` is true. Yellow and green only |

## 10. How the data is found: the query path

All questions follow the same pattern: start at a summary or fact table, join to the dimensions with keys, then group.

```sql
-- Q1: trips, revenue, average fare by zone, hour, day
SELECT d.date, h.hour_label, z.zone_name,
       SUM(a.trips) trips,
       SUM(a.sum_revenue_amount) revenue,
       SUM(a.sum_fare_amount) / NULLIF(SUM(a.revenue_trips),0) avg_fare
FROM agg_zone_hour a
JOIN dim_zone z ON z.zone_key = a.pickup_zone_key
JOIN dim_date d ON d.date_key = a.date_key
JOIN dim_hour h ON h.hour_key = HOUR(a.pickup_hour_ts)
GROUP BY d.date, h.hour_label, z.zone_name;

-- Q6: payment mix and failed payments (yellow and green)
SELECT p.name, p.is_failed, SUM(a.trips) trips,
       SUM(a.trips) / SUM(SUM(a.trips)) OVER () share
FROM agg_payment_day a
JOIN dim_payment_type p ON p.payment_type_key = a.payment_type_key
WHERE a.service_key IN ('yellow', 'green')
GROUP BY p.name, p.is_failed;
```

Q2–Q5 are the same shape on their own summary tables.

## 11. What the real files show (profile of January 2026, Porto full year)

| Check | Result | Design response |
|---|---|---|
| Yellow dropoff ≤ pickup | 45,070 (1.2%) | Hard rule, quarantined |
| Yellow pickup outside January | 7 | Hard rule, quarantined |
| Yellow zero distance | 125,738 (3.4%) | Soft flag, kept |
| Yellow total ≤ 0 | 40,417; of those, 30,824 are no-charge or dispute trips | Soft flag, kept, so Q6 can count failed payments |
| Yellow payment types | 0 flex: 1,088,058; 1 card: 2,249,747; 2 cash: 314,043; 3 no charge: 16,641; 4 dispute: 56,400 | `ref_payment_type` covers 0–6 |
| HVFHV services | Uber (HV0003): 15,245,631; Lyft (HV0005): 5,694,742 | No Via or Juno data |
| HVFHV dispatching bases | 2 distinct | Q3 per base ≈ per company |
| HVFHV request after pickup | 267,757 (1.3%) | Soft flag, `wait_s` NULL |
| HVFHV on-scene before request | 356,754 (1.7%) | Soft flag, `driver_arrival_s` NULL |
| HVFHV base fare ≤ 0 | 100,495 (0.5%) | Soft flag, kept |
| HVFHV null request or on-scene time | 0 | Wait columns are fully populated otherwise |
| Porto trips with empty `POLYLINE` | 5,901 | Hard rule, quarantined |
| Porto trips with `MISSING_DATA` true | 10 | Hard rule, quarantined |
| Porto average points per trip | 48.8 (max 3,881) | Explode in Silver, about 83M rows |

## 12. Build order

1. Bronze ingestion with the allowlists (parquet native types, CSV strings).
2. Silver tables with hard/soft rules, the Porto polyline explode, `ref_*` lists and quarantine.
3. Gold dimensions, then `fct_trip`.
4. `agg_zone_hour` and `agg_payment_day` (answers Q1, Q4, Q5, Q6).
5. `fct_vehicle_activity_hour`, then `agg_vehicle_day` (Q3).
6. `agg_demand_supply_zone_hour` (Q2).
