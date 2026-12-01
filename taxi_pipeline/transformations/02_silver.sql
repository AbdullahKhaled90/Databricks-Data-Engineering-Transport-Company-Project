CREATE OR REFRESH STREAMING TABLE trips_silver (
  CONSTRAINT positive_fare EXPECT (fare_amount > 0) ON VIOLATION DROP ROW,
  CONSTRAINT positive_distance EXPECT (trip_distance > 0) ON VIOLATION DROP ROW,
  CONSTRAINT valid_pickup_time EXPECT (pickup_time IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT valid_trip_times EXPECT (dropoff_time > pickup_time),
  CONSTRAINT known_zone EXPECT (pickup_zone <> 'Unknown')
)
COMMENT "Clean taxi trips with typed columns and pickup zone names"
AS SELECT CAST(b.pickup.time AS TIMESTAMP) AS pickup_time,
          CAST(b.dropoff.time AS TIMESTAMP) AS dropoff_time,
          CAST(b.pickup.zip AS INT) AS pickup_zip,
          COALESCE(z.zone_name, 'Unknown') AS pickup_zone,
          CAST(b.dropoff.zip AS INT) AS dropoff_zip,
          CAST(b.trip_distance AS DOUBLE) AS trip_distance,
          CAST(b.fare_amount AS DOUBLE) AS fare_amount,
          b.source_file,
          b.arrival_time
FROM STREAM trips_bronze AS b
LEFT JOIN demoworkspace.taxi.zip_zones AS z
ON CAST(b.pickup.zip AS INT) = z.zip;