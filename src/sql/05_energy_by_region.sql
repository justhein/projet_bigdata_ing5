-- 05 - Seismic energy released per region (final dataset answering the second question).
CREATE OR REPLACE TABLE energy_by_region AS
WITH scoped AS (
    SELECT CAST(year AS VARCHAR) AS scope, * FROM clean
    UNION ALL SELECT '2023-2024', * FROM clean),
agg AS (
    SELECT scope, region,
           count(*)                         AS n_events,
           count(*) FILTER (WHERE mag >= 6) AS n_events_m6,
           max(mag_raw)                     AS max_mag,
           arg_max(place, mag_raw)          AS max_event_place,
           arg_max(event_time_utc, mag_raw) AS max_event_time_utc,
           sum(energy_j)                    AS energy_j
    FROM scoped GROUP BY ALL)
SELECT scope, region, n_events, n_events_m6, max_mag, max_event_place, max_event_time_utc, energy_j,
       100 * energy_j / sum(energy_j) OVER (PARTITION BY scope)  AS energy_share_pct,
       100 * n_events / sum(n_events) OVER (PARTITION BY scope)  AS events_share_pct,
       rank() OVER (PARTITION BY scope ORDER BY energy_j DESC)    AS rank_energy,
       rank() OVER (PARTITION BY scope ORDER BY n_events DESC)   AS rank_events
FROM agg
ORDER BY scope, rank_energy;
