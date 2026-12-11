-- 03 - Clean dataset: one row per earthquake, typed, UTC dates, normalised region, energy.
CREATE OR REPLACE TABLE clean AS
SELECT
    r.id                                        AS event_id,
    r.time AT TIME ZONE 'UTC'                   AS event_time_utc,
    year(r.time AT TIME ZONE 'UTC')             AS year,
    r.latitude, r.longitude,
    r.depth                                     AS depth_km,
    r.mag                                       AS mag_raw,
    CAST(round(CAST(r.mag AS DECIMAL(9, 4)), 1) AS DOUBLE) AS mag,  -- 0.1 bins, exact half-up rounding
    r.magType                                   AS mag_type,
    r.net,
    r.net <> 'us'                               AS is_regional_network,
    r.place,
    coalesce(a.canonical, region_label(r.place)) AS region,
    power(10, 1.5 * r.mag + 4.8)                AS energy_j,     -- Gutenberg-Richter energy relation
    r.nst, r.gap, r.dmin, r.rms, r.horizontalError AS horizontal_error_km,
    r.depthError AS depth_error_km, r.magError AS mag_error, r.magNst AS mag_nst,
    r.status, r.updated AT TIME ZONE 'UTC'      AS updated_utc
FROM raw r
LEFT JOIN region_aliases a ON a.alias = region_label(r.place)
WHERE r.type = 'earthquake'
  AND r.mag IS NOT NULL AND r.magType IS NOT NULL
  AND r.depth BETWEEN 0 AND 700
  AND abs(r.latitude) <= 90 AND abs(r.longitude) <= 180
QUALIFY row_number() OVER (PARTITION BY r.id ORDER BY r.updated DESC) = 1
ORDER BY event_time_utc;
