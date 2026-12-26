# Sample data

Real trips, exactly as returned by the City of Chicago API on 2026-12-26.

- `trips/<day>.csv`: dataset `wrvz-psew`, trips starting on that day, ordered by `trip_id`, first 222 rows. Trip IDs are hashes, so this is close to a random sample.
- `community_areas.csv`: dataset `igwz-8jzy`, columns `area_numbe` and `community`.
- `manifest.json`: expected number of trips per day.
