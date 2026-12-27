-- Average trip duration by hour of the day in January 2023, in Chicago local time.
-- Total seconds over timed trips: an average of hourly averages would ignore how busy each hour is.
SELECT
    trip_hour,
    sum(timed_trips) AS timed_trips,
    round(sum(total_seconds) / nullif(sum(timed_trips), 0) / 60, 1) AS avg_minutes
FROM trip_duration
WHERE trip_month = '2023-01'
GROUP BY trip_hour
ORDER BY trip_hour;
