-- Average trip duration by hour of the day, in Chicago local time.
-- Total seconds over timed trips: an average of hourly averages would ignore how busy each hour is.
SELECT
    trip_hour,
    round(sum(total_seconds) / nullif(sum(timed_trips), 0) / 60, 1) AS avg_minutes
FROM trip_duration
GROUP BY trip_hour
ORDER BY trip_hour;
