CREATE OR REFRESH MATERIALIZED VIEW zone_daily_gold
COMMENT "Daily trips, revenue and average distance per pickup zone"
AS SELECT pickup_zone,
          date_trunc('DD', pickup_time) AS trip_date,
          COUNT(*) AS trips,
          ROUND(SUM(fare_amount), 2) AS revenue,
          ROUND(AVG(trip_distance), 2) AS avg_distance
FROM trips_silver
GROUP BY pickup_zone, date_trunc('DD', pickup_time);


CREATE OR REFRESH MATERIALIZED VIEW hourly_demand_gold
COMMENT "Trips and average fare per hour of the day"
AS SELECT HOUR(pickup_time) AS pickup_hour,
          COUNT(*) AS trips,
          ROUND(AVG(fare_amount), 2) AS avg_fare
FROM trips_silver
GROUP BY HOUR(pickup_time);