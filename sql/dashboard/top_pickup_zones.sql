-- The 10 busiest pickup zones over every published month. trips_rank is for one month only.
SELECT zone_name, sum(trips) AS trips
FROM top_pickup_zones
WHERE pickup_area_id IS NOT NULL
GROUP BY pickup_area_id, zone_name
ORDER BY sum(trips) DESC, zone_name
LIMIT 10;
