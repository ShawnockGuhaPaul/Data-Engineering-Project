Page by page
Q1 Revenue (source q1_revenue)

Scorecard (trips): Add a chart → Scorecard. Metric trips, with the aggregation set to Sum.
Scorecard (revenue): Metric sum_revenue_amount, aggregation Sum.
Bar chart by service: Dimension service_key, metric sum_revenue_amount.
Time series: Dimension day (type Date), metric trips, breakdown dimension service_key.
Heatmap table: Add a chart → Table with heatmap. Dimension service_key, Heatmap dimension hour, metric trips.
Calculated field: avg_fare_calc = SUM(sum_fare_amount) / SUM(revenue_trips). Add it as a metric in a bar chart by service_key.
Filter: Drop-down list on city_key.
Q2 Demand vs supply (source q2_demand_supply)

Time series: dimension hour_ts (type Date Hour), metrics demand_requests and supply_estimate.
Table: dimension zone_name, metrics demand_requests, supply_estimate, demand_per_supply. Sort by demand_per_supply descending.
Q3 Utilisation (source q3_vehicle_utilisation)

Page filter: Add a control → Fixed-size list or Drop-down on vehicle_grain. Default it to taxi.
Bar chart: dimension vehicle_key, metric utilisation (aggregation Average), sort descending, rows limited to 20.
Table: vehicle_key, busy_hours, active_hours, utilisation.
Earnings (NYC): a bar chart with dimension vehicle_key and metric earnings_per_busy_hour, filtered to vehicle_grain = base.
Q4 Waiting times (source q4_waiting_times): Bar chart, dimension service_key, metrics avg_wait_min and avg_driver_arrival_min.

Q5 Unmet requests (source q5_unmet_requests): Bar chart, dimension service_key, metrics wav_unmatched_rate and shared_unmatched_rate. Format the metrics as Percent under Setup → click the metric → Type.

Q6 Payments (source q6_payment_mix):

Pie chart: dimension payment_type, metric trips.
To show yellow and green side by side, use a Stacked bar instead, with dimension service_key and breakdown dimension payment_type.