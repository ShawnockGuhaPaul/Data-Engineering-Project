// Data for the Data Flow tab: how each column moves from the raw file through Bronze and Silver to Gold.
// Source of truth for the design: docs/new_data_model_q1_q6.md.
//
// Node format: "key|kind|note". key is unique inside a layer ("table.column" for the shared Gold tables); the part after
// the first dot is what is shown. Kinds: src, copy, cast, calc, add, nul (NULL placeholder), tbl (table heading).
// Edge format: "a,b>c" = columns a and b feed column c in the next layer. "@2:a>c" reads a from layer 2 instead.
// A leading "?" means the source column exists on only some tabs, so a missing node is not an error.

export interface FlowNode {
  l: string;
  k: string;
  n: string;
  d: string;
}

export interface FlowLayer {
  t: string;
  s: string;
  /** Gold layer (wider column, and it is the end of the flow) */
  g?: boolean;
  /** the two shared Gold layers (dimensions, summaries): widest */
  w?: boolean;
  nodes: FlowNode[];
}

export interface FlowSource {
  title: string;
  layers: FlowLayer[];
  edges: Array<string[] | null>;
}

const N = (s: string[]): FlowNode[] =>
  s.map((x) => {
    const [l, k, n] = x.split('|');
    return { l, k, n: n || '', d: l.includes('.') ? l.slice(l.indexOf('.') + 1) : l };
  });
const csvN = (cols: string[]) => N(cols.map((c) => (c.includes('|') ? c : c + '|src')));
// Bronze: allowlisted columns + lineage. Parquet keeps native types, CSV is stored as strings.
// `rule` lists columns only read by a validation rule.
const bronze = (cols: string[], type: string, rule: string[] = []) =>
  N([
    ...cols.map((c) => c + '|copy|' + (rule.includes(c) ? type + ' · rule' : type)),
    '_batch_id|add|lineage',
    '_source_file|add|lineage',
    '_ingested_at|add|lineage',
  ]);

const YC = ['VendorID', 'tpep_pickup_datetime', 'tpep_dropoff_datetime', 'passenger_count', 'trip_distance', 'RatecodeID', 'store_and_fwd_flag', 'PULocationID', 'DOLocationID', 'payment_type', 'fare_amount', 'extra', 'mta_tax', 'tip_amount', 'tolls_amount', 'improvement_surcharge', 'total_amount', 'congestion_surcharge', 'Airport_fee', 'cbd_congestion_fee'];
const YB = ['tpep_pickup_datetime', 'tpep_dropoff_datetime', 'PULocationID', 'DOLocationID', 'trip_distance', 'payment_type', 'fare_amount', 'tip_amount', 'total_amount'];
const HC = ['hvfhs_license_num', 'dispatching_base_num', 'originating_base_num', 'request_datetime', 'on_scene_datetime', 'pickup_datetime', 'dropoff_datetime', 'PULocationID', 'DOLocationID', 'trip_miles', 'trip_time', 'base_passenger_fare', 'tolls', 'bcf', 'sales_tax', 'congestion_surcharge', 'airport_fee', 'tips', 'driver_pay', 'shared_request_flag', 'shared_match_flag', 'access_a_ride_flag', 'wav_request_flag', 'wav_match_flag', 'cbd_congestion_fee'];
const HB = HC.filter((c) => c !== 'originating_base_num' && c !== 'access_a_ride_flag');
const PC = ['TRIP_ID', 'CALL_TYPE', 'ORIGIN_CALL', 'ORIGIN_STAND', 'TAXI_ID', 'TIMESTAMP', 'DAY_TYPE', 'MISSING_DATA', 'POLYLINE'];
const PB = ['TRIP_ID', 'TAXI_ID', 'TIMESTAMP', 'MISSING_DATA', 'POLYLINE'];

const ACT_LAYER = (o: { busy: string; pk: string; pn: string; dk: string; dn: string }): FlowLayer => ({
  t: 'Gold · fct_vehicle_activity_hour',
  s: 'one row per vehicle × zone × hour',
  g: true,
  nodes: N([
    'vehicle_key|calc|FK→dim_vehicle · Q2 Q3', 'zone_key|calc|FK→dim_zone · Q2', 'hour_ts|calc|hour · Q2', 'date_key|calc|FK→dim_date · Q3',
    'busy_seconds|calc|' + o.busy + ' · Q2 Q3', 'trips_started|calc|count · Q3', 'pings|' + o.pk + '|' + o.pn, 'driver_pay|' + o.dk + '|' + o.dn + ' · Q3',
    'first_activity_ts|calc|min · Q3', 'last_activity_ts|calc|max · Q3',
  ]),
});
const ACT_NYC = ['vehicle_key>vehicle_key', 'pickup_zone_key>zone_key', 'pickup_hour_ts>hour_ts', 'pickup_date_key>date_key', 'duration_s>busy_seconds', 'pickup_ts_local>trips_started', 'pickup_ts_local>first_activity_ts', 'dropoff_ts_local>last_activity_ts'];

const S: Record<string, FlowSource> = {
  yellow: {
    title: 'Yellow / green taxi',
    layers: [
      { t: 'Parquet', s: 'yellow_tripdata_*.parquet (green: same, lpep_ names)', nodes: csvN(YC) },
      { t: 'Bronze', s: 'brz_yellow_trips · allowlist, native types', nodes: bronze(YB, 'native') },
      { t: 'Silver', s: 'slv_taxi_trip · yellow + green, flagged', nodes: N(['trip_id|calc|SHA-256 of 9 cols', 'service|add|yellow / green', 'pickup_ts_local|cast|renamed', 'dropoff_ts_local|cast|renamed', 'pickup_date|calc|partition', 'pu_location_id|cast|renamed', 'do_location_id|cast|renamed', 'payment_type|cast|int', 'trip_distance_mi|cast|renamed', 'fare_amount|cast|decimal', 'tip_amount|cast|decimal', 'total_amount|cast|decimal', 'duration_s|calc|drop − pick', 'dq_flags|calc|soft rules']) },
      { t: 'Gold · fct_trip', s: 'one row per trip (all services)', g: true, nodes: N(['trip_id|copy|PK · all', 'city_key|add|"NYC" · plain code', 'service_key|copy|yellow / green · plain code', 'vehicle_key|add|NYC-<svc>-fleet · Q2 Q3', 'pickup_zone_key|calc|"NYC-"+id · FK→dim_zone · Q1 Q2 Q4 Q5', 'dropoff_zone_key|calc|"NYC-"+id · FK→dim_zone', 'payment_type_key|calc|null→-1 · FK · Q6', 'pickup_date_key|calc|yyyyMMdd · FK · Q1', 'pickup_hour_key|calc|0–23 · FK→dim_hour · Q1', 'pickup_hour_ts|calc|trunc hour · Q1 Q4 Q5', 'request_hour_ts|calc|= pickup hour · Q2', 'pickup_ts_local|copy|Q3', 'dropoff_ts_local|copy|Q3', 'distance_km|calc|miles×1.609 · Q4', 'duration_s|copy|Q3 Q4', 'fare_amount|copy|Q1', 'tip_amount|copy|Q3', 'revenue_amount|cast|= total_amount · Q1 Q6', 'is_revenue_trip|calc|no non_positive flag · Q1', 'dq_flags|copy', 'wait_s, arrival, boarding|nul|HVFHV only · Q4', 'driver_pay|nul|HVFHV only · Q3', 'wav/shared flags (4)|nul|HVFHV only · Q5']) },
      ACT_LAYER({ busy: 'split by hour', pk: 'nul', pn: 'Porto only', dk: 'nul', dn: 'HVFHV only' }),
    ],
    edges: [
      null,
      ['tpep_pickup_datetime>pickup_ts_local', 'tpep_pickup_datetime>pickup_date', 'tpep_dropoff_datetime>dropoff_ts_local', 'trip_distance>trip_distance_mi', 'PULocationID>pu_location_id', 'DOLocationID>do_location_id', 'payment_type>payment_type', 'fare_amount>fare_amount', 'tip_amount>tip_amount', 'total_amount>total_amount', 'tpep_pickup_datetime,tpep_dropoff_datetime,PULocationID,DOLocationID,trip_distance,payment_type,fare_amount,total_amount>trip_id', 'tpep_pickup_datetime,tpep_dropoff_datetime>duration_s', 'fare_amount,total_amount,trip_distance>dq_flags'],
      ['trip_id>trip_id', 'service>service_key', 'pu_location_id>pickup_zone_key', 'do_location_id>dropoff_zone_key', 'payment_type>payment_type_key', 'pickup_ts_local>pickup_date_key', 'pickup_ts_local>pickup_hour_key', 'pickup_ts_local>pickup_hour_ts', 'pickup_ts_local>request_hour_ts', 'pickup_ts_local>pickup_ts_local', 'dropoff_ts_local>dropoff_ts_local', 'trip_distance_mi>distance_km', 'duration_s>duration_s', 'fare_amount>fare_amount', 'tip_amount>tip_amount', 'total_amount>revenue_amount', 'dq_flags>dq_flags', 'dq_flags>is_revenue_trip'],
      ACT_NYC,
    ],
  },

  hvfhv: {
    title: 'HVFHV (Uber / Lyft)',
    layers: [
      { t: 'Parquet', s: 'High_Volume_For-Hire_*.parquet', nodes: csvN(HC) },
      { t: 'Bronze', s: 'brz_hvfhv_trips · allowlist, native types', nodes: bronze(HB, 'native') },
      { t: 'Silver', s: 'slv_hvfhv_trip · typed, flagged', nodes: N(['trip_id|calc|SHA-256', 'service|calc|license→name (ref list)', 'base_num|cast|renamed', 'request_ts_local|cast|renamed', 'on_scene_ts_local|cast|renamed', 'pickup_ts_local|cast|renamed', 'dropoff_ts_local|cast|renamed', 'pickup_date|calc|partition', 'pu_location_id|cast|renamed', 'do_location_id|cast|renamed', 'trip_distance_mi|cast|renamed', 'duration_s|calc|trip_time or diff', 'wait_s|calc|pickup − request', 'driver_arrival_s|calc|on scene − request', 'boarding_wait_s|calc|pickup − on scene', 'base_passenger_fare|cast|decimal', 'rider_fees_amount|calc|sum of 6 fee cols', 'tips|cast|decimal', 'driver_pay|cast|decimal', 'wav_requested|cast|Y/N→bool', 'wav_matched|cast|Y/N→bool', 'shared_requested|cast|Y/N→bool', 'shared_matched|cast|Y/N→bool', 'dq_flags|calc|soft rules']) },
      { t: 'Gold · fct_trip', s: 'one row per trip (all services)', g: true, nodes: N(['trip_id|copy|PK · all', 'city_key|add|"NYC" · plain code', 'service_key|copy|plain code', 'vehicle_key|calc|NYC-<svc>-<base> · Q2 Q3', 'pickup_zone_key|calc|"NYC-"+id · FK→dim_zone · Q1 Q2 Q4 Q5', 'dropoff_zone_key|calc|"NYC-"+id · FK→dim_zone', 'payment_type_key|add|-1 · FK · Q6', 'pickup_date_key|calc|yyyyMMdd · FK · Q1', 'pickup_hour_key|calc|0–23 · FK→dim_hour · Q1', 'pickup_hour_ts|calc|trunc hour · Q1 Q4 Q5', 'request_hour_ts|calc|trunc request · Q2', 'pickup_ts_local|copy|Q3', 'dropoff_ts_local|copy|Q3', 'distance_km|calc|miles×1.609 · Q4', 'duration_s|copy|Q3 Q4', 'wait_s|copy|Q4', 'driver_arrival_s|copy|Q4', 'boarding_wait_s|copy|Q4', 'fare_amount|cast|renamed · Q1', 'tip_amount|cast|renamed · Q3', 'revenue_amount|calc|fare + fees + tips · Q1 Q6', 'driver_pay|copy|Q3', 'wav_requested|copy|Q5', 'wav_matched|copy|Q5', 'shared_requested|copy|Q5', 'shared_matched|copy|Q5', 'is_revenue_trip|calc|no non_positive flag · Q1', 'dq_flags|copy']) },
      ACT_LAYER({ busy: 'split by hour', pk: 'nul', pn: 'Porto only', dk: 'copy', dn: 'allocated' }),
    ],
    edges: [
      null,
      ['hvfhs_license_num>service', 'dispatching_base_num>base_num', 'request_datetime>request_ts_local', 'on_scene_datetime>on_scene_ts_local', 'pickup_datetime>pickup_ts_local', 'dropoff_datetime>dropoff_ts_local', 'pickup_datetime>pickup_date', 'trip_miles>trip_distance_mi', 'trip_time,pickup_datetime,dropoff_datetime>duration_s', 'pickup_datetime,request_datetime>wait_s', 'on_scene_datetime,request_datetime>driver_arrival_s', 'pickup_datetime,on_scene_datetime>boarding_wait_s', 'PULocationID>pu_location_id', 'DOLocationID>do_location_id', 'base_passenger_fare>base_passenger_fare', 'tolls,bcf,sales_tax,congestion_surcharge,airport_fee,cbd_congestion_fee>rider_fees_amount', 'tips>tips', 'driver_pay>driver_pay', 'wav_request_flag>wav_requested', 'wav_match_flag>wav_matched', 'shared_request_flag>shared_requested', 'shared_match_flag>shared_matched', 'hvfhs_license_num,request_datetime,pickup_datetime,dropoff_datetime,PULocationID,DOLocationID,trip_miles,base_passenger_fare,driver_pay>trip_id', 'base_passenger_fare,driver_pay,trip_miles,request_datetime,pickup_datetime,on_scene_datetime>dq_flags'],
      ['trip_id>trip_id', 'service>service_key', 'service,base_num>vehicle_key', 'pu_location_id>pickup_zone_key', 'do_location_id>dropoff_zone_key', 'pickup_ts_local>pickup_date_key', 'pickup_ts_local>pickup_hour_key', 'pickup_ts_local>pickup_hour_ts', 'request_ts_local>request_hour_ts', 'pickup_ts_local>pickup_ts_local', 'dropoff_ts_local>dropoff_ts_local', 'trip_distance_mi>distance_km', 'duration_s>duration_s', 'wait_s>wait_s', 'driver_arrival_s>driver_arrival_s', 'boarding_wait_s>boarding_wait_s', 'base_passenger_fare>fare_amount', 'tips>tip_amount', 'base_passenger_fare,rider_fees_amount,tips>revenue_amount', 'driver_pay>driver_pay', 'wav_requested>wav_requested', 'wav_matched>wav_matched', 'shared_requested>shared_requested', 'shared_matched>shared_matched', 'dq_flags>dq_flags', 'dq_flags>is_revenue_trip'],
      [...ACT_NYC, 'driver_pay>driver_pay'],
    ],
  },

  porto: {
    title: 'Porto GPS',
    layers: [
      { t: 'CSV', s: 'train.csv · one row per trip', nodes: csvN(PC) },
      { t: 'Bronze', s: 'brz_porto_trip · allowlist, all strings', nodes: bronze(PB, 'string', ['MISSING_DATA']) },
      { t: 'Silver · points', s: 'slv_porto_gps_point · POLYLINE exploded', nodes: N(['trip_id|copy', 'taxi_id|copy', 'point_seq|calc|position in polyline', 'ts_utc|calc|start + 15 s × seq', 'point_date|calc|partition', 'lon|calc|from POLYLINE', 'lat|calc|from POLYLINE']) },
      { t: 'Silver · trips', s: 'slv_porto_trip · rebuilt by grouping points', nodes: N(['trip_id|copy', 'taxi_id|copy', 'start_ts_local|calc|min(ts)→Lisbon', 'end_ts_local|calc|max(ts)→Lisbon', 'start_lon|calc|first point', 'start_lat|calc|first point', 'end_lon|calc|last point', 'end_lat|calc|last point', 'distance_km|calc|Σ haversine', 'duration_s|calc|last − first', 'is_complete|calc|filter: ≥2 points']) },
      { t: 'Gold · fct_trip', s: 'one row per trip · complete trips only', g: true, nodes: N(['trip_id|calc|trip+"-"+taxi · PK', 'city_key|add|"POR" · plain code', 'service_key|add|"porto_taxi" · plain code', 'vehicle_key|calc|"POR-"+taxi · Q2 Q3', 'pickup_zone_key|calc|0.01° grid · FK→dim_zone · Q1 Q2', 'dropoff_zone_key|calc|0.01° grid · FK→dim_zone', 'payment_type_key|add|-1 · FK · Q6', 'pickup_date_key|calc|yyyyMMdd · FK · Q1', 'pickup_hour_key|calc|0–23 · FK→dim_hour · Q1', 'pickup_hour_ts|calc|trunc hour · Q1 Q4', 'request_hour_ts|calc|= pickup hour · Q2', 'pickup_ts_local|cast|renamed · Q3', 'dropoff_ts_local|cast|renamed · Q3', 'distance_km|copy|Q4', 'duration_s|copy|Q3 Q4', 'fare, tip, revenue, pay, waits, flags|nul|no Porto source']) },
      ACT_LAYER({ busy: 'points × 15 s', pk: 'calc', pn: 'count of points', dk: 'nul', dn: 'no Porto source' }),
    ],
    edges: [
      null,
      ['TRIP_ID>trip_id', 'TAXI_ID>taxi_id', 'POLYLINE>point_seq', 'TIMESTAMP,POLYLINE>ts_utc', 'TIMESTAMP,POLYLINE>point_date', 'POLYLINE>lon', 'POLYLINE>lat'],
      ['trip_id>trip_id', 'taxi_id>taxi_id', 'ts_utc>start_ts_local', 'ts_utc>end_ts_local', 'lon>start_lon', 'lat>start_lat', 'lon>end_lon', 'lat>end_lat', 'lon,lat>distance_km', 'ts_utc>duration_s', 'point_seq>is_complete'],
      ['trip_id,taxi_id>trip_id', 'taxi_id>vehicle_key', 'start_lon,start_lat>pickup_zone_key', 'end_lon,end_lat>dropoff_zone_key', 'start_ts_local>pickup_date_key', 'start_ts_local>pickup_hour_key', 'start_ts_local>pickup_hour_ts', 'start_ts_local>request_hour_ts', 'start_ts_local>pickup_ts_local', 'end_ts_local>dropoff_ts_local', 'distance_km>distance_km', 'duration_s>duration_s'],
      ['pickup_hour_ts>trips_started', '@2:taxi_id>vehicle_key', '@2:lon,lat>zone_key', '@2:ts_utc>hour_ts', '@2:ts_utc>date_key', '@2:ts_utc>busy_seconds', '@2:ts_utc>pings', '@2:ts_utc>first_activity_ts', '@2:ts_utc>last_activity_ts'],
    ],
  },

  zones: {
    title: 'Zone lookup → dim_zone',
    layers: [
      { t: 'CSV', s: 'taxi_zone_lookup.csv', nodes: csvN(['LocationID', 'Borough', 'Zone', 'service_zone']) },
      { t: 'Bronze', s: 'brz_zone_lookup · all columns, strings', nodes: bronze(['LocationID', 'Borough', 'Zone', 'service_zone'], 'string') },
      { t: 'Silver', s: 'slv_zone_nyc · incl. 264 / 265 from the file', nodes: N(['location_id|cast|int', 'borough|cast|trim', 'zone_name|cast|renamed', 'service_zone|cast|trim']) },
      { t: 'Gold · dim_zone', s: 'NYC rows here; Porto grid cells added from trip coordinates', g: true, nodes: N(['zone_key|calc|"NYC-"+id · PK', 'zone_name|copy|Q1 Q2', 'area|cast|= borough · Q1']) },
    ],
    edges: [
      null,
      ['LocationID>location_id', 'Borough>borough', 'Zone>zone_name', 'service_zone>service_zone'],
      ['location_id>zone_key', 'zone_name>zone_name', 'borough>area'],
    ],
  },
};

// ---- Remaining Gold tables: 5 dimensions + 4 summary tables, shared by the trip tabs ----
const DIM_LAYER: FlowLayer = {
  t: 'Gold · dimensions', s: '5 lookup tables: key → readable name', g: true, w: true,
  nodes: N([
    'dim_zone|tbl|NYC lookup + Porto grid cells',
    'dim_zone.zone_key|copy|PK ← pickup / dropoff zone', 'dim_zone.zone_name|cast|from slv_zone_nyc · Q1 Q2', 'dim_zone.area|cast|= borough · Q1',
    'dim_vehicle|tbl|distinct vehicle_key in fct_trip',
    'dim_vehicle.vehicle_key|copy|PK ← fct vehicle_key · Q3', 'dim_vehicle.vehicle_grain|calc|fleet / base / taxi · Q3',
    'dim_payment_type|tbl|typed in (ref_payment_type)',
    'dim_payment_type.payment_type_key|copy|PK ← fct payment_type_key', 'dim_payment_type.name|cast|typed in · Q6', 'dim_payment_type.is_failed|cast|typed in · Q6',
    'dim_date|tbl|distinct trip dates in fct_trip',
    'dim_date.date_key|copy|PK ← pickup_date_key', 'dim_date.date|calc|from key · Q1',
    'dim_hour|tbl|generated · 24 rows',
    'dim_hour.hour_key|add|0–23 ← pickup_hour_key', 'dim_hour.hour_label|add|"08:00" · Q1',
  ]),
};
const ZH = 'agg_zone_hour.', PD = 'agg_payment_day.', DS = 'agg_demand_supply_zone_hour.', VD = 'agg_vehicle_day.';
const AGG_LAYER: FlowLayer = {
  t: 'Gold · summary tables', s: '4 pre-added tables: sums and counts only', g: true, w: true,
  nodes: N([
    'agg_zone_hour|tbl|city × service × zone × hour · Q1 Q4 Q5',
    ZH + 'city_key|copy|key', ZH + 'service_key|copy|key', ZH + 'pickup_zone_key|copy|key · Q1 Q4 Q5', ZH + 'pickup_hour_ts|copy|key · Q1', ZH + 'pickup_date_key|copy|key · Q1',
    ZH + 'trips|calc|count · Q1 Q4', ZH + 'revenue_trips|calc|count of paying trips · Q1', ZH + 'sum_revenue_amount|calc|Σ · Q1', ZH + 'sum_fare_amount|calc|Σ · Q1', ZH + 'sum_distance_km|calc|Σ · Q4', ZH + 'sum_duration_s|calc|Σ · Q4',
    ZH + 'wait_trips|calc|count · Q4', ZH + 'sum_wait_s|calc|Σ · Q4', ZH + 'arrival_trips|calc|count · Q4', ZH + 'sum_driver_arrival_s|calc|Σ · Q4', ZH + 'boarding_trips|calc|count · Q4', ZH + 'sum_boarding_wait_s|calc|Σ · Q4',
    ZH + 'wav_requests|calc|count · Q5', ZH + 'wav_unmatched|calc|count · Q5', ZH + 'shared_requests|calc|count · Q5', ZH + 'shared_unmatched|calc|count · Q5',
    'agg_payment_day|tbl|city × service × day × payment type · Q6',
    PD + 'city_key|copy|key', PD + 'service_key|copy|key', PD + 'date_key|copy|key ← pickup_date_key', PD + 'payment_type_key|copy|key · Q6',
    PD + 'trips|calc|count · Q6', PD + 'sum_revenue_amount|calc|Σ · Q6', PD + 'share_of_trips|calc|trips ÷ day total · Q6',
    'agg_demand_supply_zone_hour|tbl|city × zone × hour · Q2',
    DS + 'city_key|copy|key', DS + 'zone_key|copy|key · Q2', DS + 'hour_ts|copy|key ← request hour · Q2',
    DS + 'demand_requests|calc|count (from fct_trip) · Q2', DS + 'supply_estimate|calc|from vehicle activity · Q2', DS + 'supply_method|calc|taxis vs busy-vehicle equivalents · Q2', DS + 'demand_per_supply|calc|demand ÷ supply · Q2',
    'agg_vehicle_day|tbl|vehicle × day · Q3',
    VD + 'vehicle_key|copy|key · Q3', VD + 'date_key|copy|key · Q3', VD + 'trips|calc|Σ trips_started · Q3', VD + 'busy_seconds|calc|Σ · Q3', VD + 'active_hours|calc|distinct hours · Q3', VD + 'shift_seconds|calc|last − first activity · Q3', VD + 'sum_driver_pay|calc|Σ · Q3',
    VD + 'utilisation|calc|busy ÷ shift (Porto taxis) · Q3', VD + 'earnings_per_busy_hour|calc|pay ÷ busy hours · Q3', VD + 'earnings_basis|calc|taxi / fleet / base · Q3',
  ]),
};
// Lines into the extra Gold layers. fi = index of fct_trip, fi+1 = fct_vehicle_activity_hour.
const X = (fi: number, l: string[], opt = false) => l.map((e) => (opt ? '?' : '') + '@' + fi + ':' + e);
const DIM_E = (fi: number) => X(fi, ['pickup_zone_key,dropoff_zone_key>dim_zone.zone_key', 'vehicle_key>dim_vehicle.vehicle_key', 'payment_type_key>dim_payment_type.payment_type_key', 'pickup_date_key>dim_date.date_key', 'pickup_hour_key>dim_hour.hour_key']);
const AGG_E = (fi: number) => [
  ...X(fi, ['city_key>' + ZH + 'city_key', 'service_key>' + ZH + 'service_key', 'pickup_zone_key>' + ZH + 'pickup_zone_key', 'pickup_hour_ts>' + ZH + 'pickup_hour_ts', 'pickup_date_key>' + ZH + 'pickup_date_key', 'trip_id>' + ZH + 'trips', 'distance_km>' + ZH + 'sum_distance_km', 'duration_s>' + ZH + 'sum_duration_s',
    'city_key>' + PD + 'city_key', 'service_key>' + PD + 'service_key', 'pickup_date_key>' + PD + 'date_key', 'payment_type_key>' + PD + 'payment_type_key', 'trip_id>' + PD + 'trips', 'trip_id>' + PD + 'share_of_trips',
    'city_key>' + DS + 'city_key', 'pickup_zone_key>' + DS + 'zone_key', 'request_hour_ts>' + DS + 'hour_ts', 'trip_id>' + DS + 'demand_requests']),
  ...X(fi, ['is_revenue_trip,fare_amount>' + ZH + 'revenue_trips', 'is_revenue_trip,fare_amount,revenue_amount>' + ZH + 'sum_revenue_amount', 'is_revenue_trip,fare_amount>' + ZH + 'sum_fare_amount', 'is_revenue_trip,revenue_amount>' + PD + 'sum_revenue_amount',
    'wait_s>' + ZH + 'wait_trips', 'wait_s>' + ZH + 'sum_wait_s', 'driver_arrival_s>' + ZH + 'arrival_trips', 'driver_arrival_s>' + ZH + 'sum_driver_arrival_s', 'boarding_wait_s>' + ZH + 'boarding_trips', 'boarding_wait_s>' + ZH + 'sum_boarding_wait_s',
    'wav_requested>' + ZH + 'wav_requests', 'wav_requested,wav_matched>' + ZH + 'wav_unmatched', 'shared_requested>' + ZH + 'shared_requests', 'shared_requested,shared_matched>' + ZH + 'shared_unmatched'], true),
  ...X(fi + 1, ['zone_key>' + DS + 'zone_key', 'hour_ts>' + DS + 'hour_ts', 'busy_seconds,vehicle_key>' + DS + 'supply_estimate', 'zone_key>' + DS + 'supply_method',
    'vehicle_key>' + VD + 'vehicle_key', 'date_key>' + VD + 'date_key', 'trips_started>' + VD + 'trips', 'busy_seconds>' + VD + 'busy_seconds', 'hour_ts>' + VD + 'active_hours', 'first_activity_ts,last_activity_ts>' + VD + 'shift_seconds', 'driver_pay>' + VD + 'sum_driver_pay',
    'vehicle_key,busy_seconds,first_activity_ts,last_activity_ts>' + VD + 'utilisation', 'driver_pay,busy_seconds>' + VD + 'earnings_per_busy_hour', 'vehicle_key>' + VD + 'earnings_basis']),
];
for (const k of ['yellow', 'hvfhv', 'porto']) {
  const s = S[k];
  const fi = s.layers.findIndex((L) => L.t === 'Gold · fct_trip');
  s.layers.push(DIM_LAYER, AGG_LAYER);
  s.edges.push(DIM_E(fi), AGG_E(fi));
}

export const FLOW_SOURCES = S;

export interface FlowEdge {
  from: string;
  to: string;
}

export const nodeId = (layer: number, key: string) => `${layer}:${key}`;

/** Turns the edge strings of one source tab into node-to-node edges (node id = "layer:key"). */
export function computeEdges(src: FlowSource): FlowEdge[] {
  const sets = src.layers.map((L) => new Set(L.nodes.map((n) => n.l)));
  const out: FlowEdge[] = [];
  src.layers.forEach((L, i) => {
    if (i === 0) return;
    let list = src.edges[i - 1];
    // null = every unchanged ("copy") column of this layer comes straight from the same name in the layer before
    if (list === null) list = L.nodes.filter((n) => sets[i - 1].has(n.l) && n.k === 'copy').map((n) => n.l + '>' + n.l);
    for (const e of list) {
      let fl = i - 1;
      let s = e;
      let optional = false;
      if (s[0] === '?') {
        optional = true;
        s = s.slice(1);
      }
      const m = s.match(/^@(\d+):/);
      if (m) {
        fl = +m[1];
        s = s.slice(m[0].length);
      }
      const [a, b] = s.split('>');
      for (const x of a.split(',')) {
        if (sets[fl].has(x) && sets[i].has(b)) out.push({ from: nodeId(fl, x), to: nodeId(i, b) });
        else if (!(optional && sets[i].has(b))) console.warn('Data flow: edge not found', i, e);
      }
    }
  });
  return out;
}
