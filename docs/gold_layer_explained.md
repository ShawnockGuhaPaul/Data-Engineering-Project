 # Gold layer explained: what the tables are and how they answer the business questions

## 1. The short version

The Gold layer is the part of the lakehouse that people query. It holds **14 tables in three groups**:

| Group | Tables | Plain-language job |
|---|---|---|
| **Facts** (2) | `fct_trip`, `fct_vehicle_activity_hour` | The detailed records: one row per trip, and one row per vehicle per zone per hour |
| **Dimensions** (5) | `dim_date`, `dim_hour`, `dim_zone`, `dim_vehicle`, `dim_payment_type` | Lookup lists that give the codes in the facts readable names (zone 161 is "Midtown Center", payment type 2 is "Cash"). Only the columns the six questions read are kept. City and service stay as plain codes (`NYC`, `uber`) in the facts, with no lookup table |
| **Summary tables** (4) | `agg_zone_hour`, `agg_demand_supply_zone_hour`, `agg_vehicle_day`, `agg_payment_day` | Pre-added totals, so a question is answered by reading a few thousand rows instead of 25 million |

Each business question is answered from a summary table plus a few dimensions. The facts feed the summaries. The facts are also available for any question the summaries can't answer.

> **Note on the folder:** `data/gold_delta/` also contains `fct_vehicle_hour`. That table belongs to the earlier design and is **not used any more**. It can be deleted. The 11 tables above are the current model. Gold folders for `dim_city` and `dim_service` are also leftovers if they appear: those two tables were removed because no question reads them.

## 2. Where the data comes from

The data moves through three layers. Each layer is built from the one before it.

```
Raw files  ->  Bronze  ->  Silver  ->  Gold  ->  Answers (Q1-Q6)
```

| Layer | What happens | Example |
|---|---|---|
| **Raw files** | Public NYC taxi and Uber/Lyft trip files, the NYC zone list, and Porto taxi GPS tracks | 3.7M yellow, 40K green and 20.9M Uber/Lyft trips (January 2026) |
| **Bronze** | An untouched copy, keeping only the columns the questions need | `brz_yellow_trips` |
| **Silver** | Clean, typed and checked. Unusable rows are set aside in a quarantine table with the rule they broke. Suspect-but-usable rows are kept and flagged | 45,371 of 24.7M NYC rows quarantined (0.2%) |
| **Gold** | Combines yellow, green, Uber/Lyft and Porto into one common shape, adds the lookup lists, and pre-adds the totals | The 11 tables above |

### How the Gold tables are built (`m2_silver_to_gold.py`)

1. **`fct_trip`**: one row per trip. Yellow, green, Uber/Lyft and Porto trips are stacked into a single table with the same columns. Missing information is left blank, not invented. For example, wait time exists only for Uber/Lyft, because the taxi files have no request time.
2. **`fct_vehicle_activity_hour`**: one row per vehicle, zone and hour. A trip that spans two hours is split between them. This table feeds the supply side of Q2 and all of Q3.
3. **Dimensions** (only the columns the questions read):
   - **`dim_zone`** (zone name and borough): the 265 NYC zones from the official lookup file, plus Porto map grid squares found in the GPS data.
   - **`dim_vehicle`** (vehicle and its grain): a vehicle ID where the data has one (Porto taxis), otherwise the nearest thing it has (the yellow fleet, the green fleet, or the Uber/Lyft dispatching base).
   - **`dim_payment_type`** (name and failed flag): a typed-in list from the TLC data dictionary.
   - **`dim_date`** (the date) and **`dim_hour`** (the hour label): derived from the trip dates and generated.
4. **Summary tables**: the facts grouped and added up, keeping sums and counts only (never averages), so they stay correct when added together at any level. An average is computed at query time as `sum ÷ count`.

## 3. How each question is answered

All six queries are in `pipelines/m2_answer_questions.py` and run from the UI button **Show Q1-Q6 Answers**.

| # | Question | Tables used | How it is answered |
|---|---|---|---|
| **Q1** | Trips, revenue and average fare by zone, hour and day | `agg_zone_hour` + `dim_zone`, `dim_date`, `dim_hour` | Trips are counted and revenue is summed per zone, hour and day. Average fare = total base fare ÷ number of paying trips |
| **Q2** | Demand vs supply by zone and hour | `agg_demand_supply_zone_hour` + `dim_zone` | Demand is the number of ride requests. Supply is the number of vehicles active in that zone and hour. The result is requests per vehicle |
| **Q3** | Vehicle utilisation and driver earnings | `agg_vehicle_day` + `dim_vehicle`, `dim_date` | Utilisation = time carrying passengers ÷ time on shift. Earnings = driver pay ÷ busy hours |
| **Q4** | Pickup wait time, trip duration and distance | `agg_zone_hour` | Averages of wait, duration and distance, computed from the stored sums and counts |
| **Q5** | Unmatched request rate | `agg_zone_hour` | Share of wheelchair and shared-ride requests that were not matched to a trip |
| **Q6** | Payment mix and failed payments | `agg_payment_day` + `dim_payment_type` | Share of trips per payment type, with failed types (no charge, dispute) marked |

## 4. What the data can and cannot tell us

These limits come from the public data, not from the design. They matter when reading the answers.

- **Revenue and fare are different columns on purpose.** `revenue` is everything the rider paid (fare, tolls, fees and tips). `avg_fare` is the base fare only, because that is the one amount defined the same way across taxis and Uber/Lyft. Because of this, revenue ÷ trips will not equal `avg_fare`.
- **Q2 supply is an estimate for New York.** NYC data has no driver or vehicle IDs, so supply is derived from the trips themselves. Real supply is only observable for Porto, which has taxi IDs.
- **Q3 per driver is only possible in Porto.** For New York it is per fleet (yellow, green) or per Uber/Lyft dispatching base.
- **Q5 is a proxy.** No public source publishes cancelled requests, so "unmatched" means wheelchair or shared requests that did not end in a matched trip. In January 2026 every wheelchair request was matched, so only the shared-ride rate is above zero.
- **Q6 covers yellow and green taxis.** They are the only services that report a payment type.
- **Porto (2013-14) and New York (2026) do not overlap in time**, so the two cities should not be compared by date.
- **Q7 (machine-learning forecast) is out of scope.**

## 5. Current status

- **Bronze to Silver has been run on the full January 2026 data.**

  | Source | Rows in | Kept | Quarantined |
  |---|---|---|---|
  | Yellow taxi | 3,724,889 | 3,679,697 | 45,192 |
  | Green taxi | 40,272 | 40,214 | 58 |
  | Uber/Lyft | 20,940,373 | 20,940,252 | 121 |

  Almost all yellow rejects (45,070) are trips whose drop-off time is not after the pickup time.
- **Porto is not yet loaded.** The Porto file has not been ingested, so Porto Silver and Gold tables and the Porto parts of Q2 and Q3 are empty until it is.
- **Silver to Gold on the full data has not been run yet.** The Gold build and the Q1-Q6 queries were checked on sample files and on slices of the real files (no orphan keys; results matched hand calculations).


Where each dimension column comes from
Dimension	Column	Source	Needed by
dim_city	all 4 columns	Typed in m2_silver_to_gold.py: NYC / New York City / US / America/New_York, and POR / Porto / PT / Europe/Lisbon	None
dim_service	all 4 columns	Typed list of 8 services. It includes Via, Juno and "other", which are not in your data	None
dim_zone	zone_key, zone_name, area, service_zone (NYC)	taxi_zone_lookup.csv → Bronze → slv_zone_nyc. Key = "NYC-" + LocationID, area = Borough	Q1, Q2 (zone_name)
zone_key, zone_name, centroid_lon, centroid_lat (Porto)	Calculated from Porto GPS points (0.01° grid squares). Name = "Grid " + key	Q1, Q2 (zone_name)
city_key	Typed in (NYC / POR)	None
area, service_zone (Porto)	Typed in: "Porto" and "Grid cell"	None
centroid_lon/lat (NYC)	Always empty (NULL), since the lookup has no coordinates	None
dim_vehicle	vehicle_key, city_key, service_key	Distinct values taken from fct_trip. The key itself is built from data: base number (Uber/Lyft) or TAXI_ID (Porto). Yellow and green are typed-in "fleet" keys	Q3 (vehicle_key)
vehicle_grain	Calculated from the service: fleet, base or taxi	Q3
dim_payment_type	payment_type_key, name, is_failed	Typed in from the TLC data dictionary (PAYMENT_TYPES in Silver, ref_payment_type). The yellow and green files contain only the numeric code	Q6
dim_date	all 7 columns	Calculated from the distinct trip dates in fct_trip. Year, month, day, weekday name and weekend flag are derived from the date	Q1 (date)
dim_hour	all 3 columns	Generated: 24 rows, hour 0 to 23, labelled "08:00", with a typed rule for night, morning, midday and evening	Q1 (hour_label)
Which question needs what
Question	Dimension columns actually read
Q1	dim_zone.zone_name, dim_date.date, dim_hour.hour_label
Q2	dim_zone.zone_name
Q3	dim_vehicle.vehicle_key, dim_vehicle.vehicle_grain, dim_date.date
Q4	None. It reads only the summary table
Q5	None. It reads only the summary table
Q6	dim_payment_type.name, dim_payment_type.is_failed
What this means
Unused by Q1–Q6:
dim_city and dim_service are not read by any query at all. The queries show the raw codes (yellow, uber).
Several columns elsewhere are also unused: dim_zone city_key, service_zone and the centroids, dim_vehicle city_key and service_key, dim_date year, month, day, day_name and is_weekend, and dim_hour.day_part.
They exist only for readability or a future dashboard, or to follow the star-schema convention.
Not loaded from any file: the typed-in lists are dim_city, dim_service, dim_payment_type and the Porto labels in dim_zone. They are small and stable, but a person maintains them. For example, a new Uber/Lyft licence code would need a manual edit.
Fixing the diagram: it should show the typed-in dimensions as "typed in, no source file", with no line from the facts. I'd also mark the unused columns the way the diagram already marks unused ones. I haven't changed it yet.