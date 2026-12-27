-- The 10 busiest pickup zones in January 2023.
SELECT trips_rank, zone_name, trips, revenue_usd
FROM top_pickup_zones
WHERE trip_month = '2023-01' AND trips_rank <= 10
ORDER BY trips_rank;
