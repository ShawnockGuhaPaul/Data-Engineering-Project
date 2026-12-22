# Target layer design for Q1–Q7

Design proposal. It is **not implemented**; the current pipelines are described in
`silver_gold_class_diagram.md`.

## 1. Design principles (what goes wrong today and the rule that fixes it)

| Problem in the current design | Rule |
|---|---|
| Silver keeps only ~11 of ~19 real yellow columns and ~17 HVFHV columns drop most fee fields | **Silver keeps every source column** (typed). Gold decides what to use. |
| Rows with zero/negative amounts are quarantined, so failed payments (types 3, 4, 6) vanish (Q6) | **Quarantine only unusable rows** (unparseable, impossible). Business oddities become **flags** on the row (`dq_flags`) and stay in Silver and Gold. |
| Aggregates store `avg_*` values; rolling up zone-hour → day gives wrong averages | Aggregates store **additive measures** (sums and counts, plus the count each average needs). Averages are computed at query time. |
| A trip is counted only in its pickup hour, so utilisation and supply are wrong | Add an **hour-slice** table that splits each trip across the hours it overlaps. |
| Yellow `total_amount` and HVFHV fare+tips are both called "revenue" | Store **decomposed money columns** plus two named, comparable measures. |
| Q5 proxy blends wheelchair and shared requests | One **request-level fact** with a typed outcome; report each request type separately. |
| No supply, no forecast tables | Add supply, demand and forecast tables, each with a **method** column that states how it was estimated. |

## 2. Layer overview

```mermaid
flowchart LR
    subgraph BRONZE[Bronze: raw, all strings]
      b1[nyc_yellow_*]
      b2[fhvhv_*]
      b3[nyc_taxi_zone_lookup]
      b4[porto_gps_batch]
      b5[porto_gps_stream]
    end
    subgraph SILVER[Silver: every column typed, flags not drops]
      s1[nyc_yellow_trips]
      s2[nyc_hvfhv_trips]
      s3[dim_zone_nyc]
      s4[porto_gps_points]
      s5[porto_trips]
      s6[quarantine: unusable rows only]
    end
    subgraph GOLD[Gold: star + question marts]
      g1[fct_trip]
      g2[fct_service_request]
      g3[fct_vehicle_hour_slice]
      g4[agg_*  marts]
      g5[feat_zone_hour]
      g6[fct_forecast + accuracy]
    end
    b1 --> s1 --> g1
    b2 --> s2 --> g1
    s2 --> g2
    b3 --> s3 --> g1
    b4 --> s4
    b5 --> s4
    s4 --> s5 --> g1
    s1 & s2 & s5 --> g3
    g1 & g2 & g3 --> g4
    g4 --> g5 --> g6
    s1 & s2 & s4 -.unusable.-> s6
```

## 3. Bronze (change: small)

- Keep one table per file, all strings, plus `_batch_id`, `_source_file`, `_ingested_at`.
- Add `porto_gps_stream` fed by Structured Streaming (M3). Same columns as the batch file plus `_event_time` and `_kafka_offset`.
- Keep **all** source columns. Never select a subset at this layer.

## 4. Silver (change: keep everything, flag instead of drop)

| Table | Change |
|---|---|
| `nyc_yellow_trips` | Add `extra`, `mta_tax`, `tolls_amount`, `improvement_surcharge`, `congestion_surcharge`, `airport_fee`, `store_and_fwd_flag`, `ratecode_id`. Add `dq_flags array<string>`. |
| `nyc_hvfhv_trips` | Add `originating_base_num`, `tolls`, `bcf`, `sales_tax`, `congestion_surcharge`, `airport_fee`, `access_a_ride_flag`, `wav_*` flags. Add `dq_flags`. |
| `porto_gps_points` | Unchanged, plus `is_stream` and `event_time`. |
| `porto_trips` | Add `day_type`, and `is_complete` stays. |
| `quarantine` | Only unusable rows (unparseable timestamp, missing key, null island, outside Porto). Keep `rule_names` and `raw_payload`. |

**Rules that move from reject to flag** (the row is kept):

| Rule | New behaviour |
|---|---|
| zero or negative fare or total | `dq_flags += 'non_positive_amount'` (keeps no-charge, dispute and voided trips for Q6) |
| `bad_distance` where distance = 0 | `dq_flags += 'zero_distance'` |
| `request_after_pickup` | `dq_flags += 'bad_request_order'`, and `wait_s` is set to NULL |
| `out_of_period` | `dq_flags += 'out_of_period'`, which Gold marts exclude by default |

**Rules that stay as rejects:** missing pickup or dropoff timestamp, `dropoff <= pickup`, missing zone, unknown zone, and for Porto the null-island and outside-Porto rules.

Every row that is flagged or rejected appears in `agg_dq_daily` (below), so "no bad record is silently dropped" stays true.

## 5. Gold: new data model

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
        int pickup_date_key FK
        int pickup_hour_key FK
        timestamp request_ts_local
        timestamp pickup_ts_local
        timestamp dropoff_ts_local
        timestamp pickup_hour_ts
        double distance_km
        long duration_s
        long wait_s
        double base_fare
        double tip_amount
        double tolls
        double taxes_and_fees
        double rider_total
        double driver_pay
        string trip_status
        boolean is_failed_payment
        array dq_flags
        boolean in_scope_for_revenue
    }
    class fct_service_request {
        +string request_id PK
        string trip_id FK
        string service_key FK
        string pickup_zone_key FK
        timestamp request_ts_local
        int request_hour_key FK
        string request_type
        boolean was_requested
        boolean was_matched
        string outcome
    }
    class fct_vehicle_hour_slice {
        string vehicle_key FK
        string zone_key FK
        timestamp hour_ts
        int date_key FK
        long busy_seconds
        long trips_started
        long trips_active
        double driver_pay_allocated
    }
    class agg_zone_hour {
        city_key FK
        service_key FK
        pickup_zone_key FK
        pickup_hour_ts
        long trips
        double sum_base_fare
        double sum_rider_total
        double sum_distance_km
        long sum_duration_s
        long wait_trips
        long sum_wait_s
    }
    class agg_demand_supply_zone_hour {
        city_key FK
        zone_key FK
        hour_ts
        long demand_requests
        double supply_estimate
        string supply_method
        double demand_per_supply
        long sum_wait_s
        long wait_trips
    }
    class agg_vehicle_day {
        vehicle_key FK
        date_key FK
        long trips
        long busy_seconds
        long available_seconds
        double sum_driver_pay
        double sum_tips
        string earnings_basis
    }
    class agg_payment_day {
        city_key FK
        service_key FK
        date_key FK
        payment_type_key FK
        long trips
        double sum_rider_total
    }
    class agg_request_outcome_zone_hour {
        service_key FK
        zone_key FK
        hour_ts
        string request_type
        long requests
        long unmatched
    }
    class agg_dq_daily {
        source
        date_key FK
        string rule_name
        string action
        long rows
    }
    class feat_zone_hour {
        zone_key FK
        hour_ts
        long trips
        long lag_1h
        long lag_24h
        long lag_168h
        double roll_mean_24h
        int hour_of_day
        int day_of_week
        boolean is_holiday
    }
    class fct_forecast_zone_hour {
        zone_key FK
        forecast_hour_ts
        double predicted_trips
        double lower_80
        double upper_80
        string model_version
        timestamp scored_at
    }
    class fct_forecast_accuracy {
        zone_key FK
        hour_ts
        long actual_trips
        double predicted_trips
        double baseline_same_hour_last_week
        string model_version
    }
    class dim_zone {
        +string zone_key PK
        string city_key FK
        string zone_name
        string area
        string zone_type
        boolean is_airport
        double centroid_lon
        double centroid_lat
    }
    class dim_date {
        +int date_key PK
        date date
        int year
        int month
        string day_name
        boolean is_weekend
        boolean is_holiday
        string holiday_name
    }
    class dim_hour {
        +int hour_key PK
        int hour_of_day
        string day_part
    }
    class dim_payment_type {
        +int payment_type_key PK
        string name
        boolean is_failed
        boolean is_revenue
    }
    class dim_service {
        +string service_key PK
        string service_name
        string city_key FK
        string service_type
    }
    class dim_vehicle {
        +string vehicle_key PK
        string city_key FK
        string service_key FK
        string vehicle_grain
    }
    class dim_city {
        +string city_key PK
        string city_name
        string timezone
    }
    class meta_metric_definition {
        +string metric_name PK
        string question
        string formula
        string source_table
        string known_limit
    }

    fct_trip --> dim_city
    fct_trip --> dim_service
    fct_trip --> dim_zone
    fct_trip --> dim_vehicle
    fct_trip --> dim_payment_type
    fct_trip --> dim_date
    fct_trip --> dim_hour
    fct_service_request --> fct_trip
    fct_vehicle_hour_slice --> dim_vehicle
    fct_trip ..> agg_zone_hour
    fct_trip ..> agg_payment_day
    fct_service_request ..> agg_request_outcome_zone_hour
    fct_service_request ..> agg_demand_supply_zone_hour
    fct_vehicle_hour_slice ..> agg_demand_supply_zone_hour
    fct_vehicle_hour_slice ..> agg_vehicle_day
    agg_zone_hour ..> feat_zone_hour
    feat_zone_hour ..> fct_forecast_zone_hour
    fct_forecast_zone_hour ..> fct_forecast_accuracy
```

## 6. How each question is answered

| Q | Answered from | Formula | Accuracy after the change | Remaining limit |
|---|---|---|---|---|
| **Q1** trips, revenue and average fare by zone, hour and day | `agg_zone_hour` + `dim_zone`, `dim_date`, `dim_hour` | trips = `trips`. Revenue = `sum_rider_total`. Avg fare = `sum_base_fare / trips`. | Revenue is comparable across services: `rider_total` = base fare + tolls + taxes and fees + tips for both yellow and HVFHV. Daily and weekly numbers roll up correctly. | Porto has no fare data, so its revenue is NULL. |
| **Q2** demand vs supply by zone and hour | `agg_demand_supply_zone_hour` | demand = requests by **request** hour (HVFHV `request_datetime`; yellow uses pickup time). Supply = Porto distinct active taxis with a GPS fix in the zone-hour. NYC = `busy_seconds / 3600` from the hour slice (busy-vehicle equivalents). `demand_per_supply = demand / supply`. | First version that answers Q2. The `supply_method` column states which estimate each row uses. | Supply is estimated, because no public idle-driver data exists. Porto and NYC supply are not directly comparable. |
| **Q3** vehicle utilisation and driver earnings | `fct_vehicle_hour_slice` → `agg_vehicle_day` | utilisation = `busy_seconds / available_seconds`. Earnings per engaged hour = `sum_driver_pay / (busy_seconds/3600)`. | A trip that spans two hours is split correctly. Earnings are shown **per fleet and per engaged hour**. | NYC has no driver IDs, so there is no per-driver earnings. `earnings_basis` = `fleet`. Porto has utilisation but no earnings. `available_seconds` for Porto is the span between first and last fix per taxi per day (an estimate). |
| **Q4** wait time, duration and distance | `agg_zone_hour` | avg wait = `sum_wait_s / wait_trips`. Duration and distance work the same way. | `wait_trips` is stored, so averages are weighted correctly at any rollup level. Rows with a bad request order are excluded from wait only, not from the trip. | Wait exists only for HVFHV. Yellow and Porto are NULL. |
| **Q5** unmatched request rate | `fct_service_request` → `agg_request_outcome_zone_hour` | per `request_type` (wheelchair, shared): `unmatched / requests`. Reported separately, never blended. | Clear definition and denominator for each request type. The rate can be drilled to zone and hour. | Still a **proxy**: it means an unmatched special request, not a cancelled ride. No public data has cancellations. |
| **Q6** payment mix and failed payments | `agg_payment_day` + `dim_payment_type` | share = `trips / day trips`. Failed = types with `is_failed` (no charge, dispute, voided). | Failed trips are no longer quarantined, so they are counted. `trip_status` and `is_failed_payment` mark them, and `in_scope_for_revenue` keeps them out of revenue. | Only yellow has a payment type. HVFHV and Porto show "Not recorded". |
| **Q7** next-24h demand per zone | `feat_zone_hour` → `fct_forecast_zone_hour`, `fct_forecast_accuracy` | features: lags at 1, 24 and 168 hours, 24-hour rolling mean, hour, weekday and holiday. Target = `trips`. Baseline = same hour last week. | Accuracy is tracked as WAPE against the baseline (the plan's target is 10% lower). | Needs multi-week history, so it needs the larger Databricks data. Weather is an optional later feature. |

## 7. Supporting tables the plan already needs

- `agg_dq_daily`: counts of rejected rows (by rule) and flagged rows (by rule) per source and day. This feeds the **Data health dashboard**.
- `meta_metric_definition`: one row per metric with its formula, source and known limit. The AI agent reads this so it quotes definitions, not guesses (plan risk "AI agent gives wrong answers").
- `dim_hour`: hour-of-day and day-part, for Q1 and Q7 charts.

## 8. Suggested build order

1. Silver: keep all columns and convert the four reject rules to flags (fixes Q6 and Q1 comparability).
2. Gold: add `rider_total`, `taxes_and_fees`, `trip_status`, `is_failed_payment` to `fct_trip`, then switch aggregates to additive measures.
3. Gold: `fct_service_request` and the Q5 mart.
4. Gold: `fct_vehicle_hour_slice`, then Q3 and the Q2 supply estimate (finish after the streaming work in M3).
5. Gold: `agg_dq_daily` and `meta_metric_definition`.
6. M8: `feat_zone_hour` and the forecast tables.
