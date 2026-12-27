-- Revenue per day in January 2023.
SELECT trip_date, trips, revenue_usd, avg_revenue_usd
FROM daily_revenue
WHERE trip_month = '2023-01'
ORDER BY trip_date;
