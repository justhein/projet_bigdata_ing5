-- 02 - Data quality audit on the raw table (counts are real numbers of affected rows).
CREATE OR REPLACE TABLE quality_report AS
WITH lbl AS (SELECT *, region_label(place) AS region_label FROM raw)
SELECT * FROM (
    SELECT 'Q01' AS check_id, 'Non-earthquake events (type <> earthquake)' AS issue,
           count(*) FILTER (WHERE type <> 'earthquake') AS rows_affected,
           'excluded from the clean dataset' AS action,
           any_value(type || ' - ' || place) FILTER (WHERE type <> 'earthquake') AS example
    FROM raw
    UNION ALL
    SELECT 'Q02', 'Duplicate event id',
           count(*) - count(DISTINCT id), 'deduplicated (latest "updated" kept)', NULL
    FROM raw
    UNION ALL
    SELECT 'Q03', 'Missing magnitude or magnitude type',
           count(*) FILTER (WHERE mag IS NULL OR magType IS NULL), 'excluded', NULL
    FROM raw
    UNION ALL
    SELECT 'Q04', 'Heterogeneous magnitude scales (rows not in mb)',
           count(*) FILTER (WHERE magType <> 'mb'),
           'kept (USGS preferred magnitude); sensitivity b-value on mb only',
           string_agg(DISTINCT magType, ' ')
    FROM raw
    UNION ALL
    SELECT 'Q05', 'Magnitude with more than one decimal',
           count(*) FILTER (WHERE round(mag, 1) <> mag),
           'rounded half-up on the decimal value to 0.1 bins (raw value kept)',
           count(*) FILTER (WHERE round(mag, 1) <> round(CAST(mag AS DECIMAL(9, 4)), 1))
             || ' rows where float rounding differs, e.g. '
             || any_value(mag || ' -> ' || round(mag, 1) || ' (float) vs ' || round(CAST(mag AS DECIMAL(9, 4)), 1))
                FILTER (WHERE round(mag, 1) <> round(CAST(mag AS DECIMAL(9, 4)), 1))
    FROM raw
    UNION ALL
    SELECT 'Q06', 'Missing station/quality metadata (nst, gap, dmin, magError, horizontalError, magNst)',
           count(*) FILTER (WHERE nst IS NULL OR gap IS NULL OR dmin IS NULL OR magError IS NULL
                                 OR horizontalError IS NULL OR magNst IS NULL),
           'kept (columns not used by the analysis), left NULL',
           'nst=' || count(*) FILTER (WHERE nst IS NULL) || ' gap=' || count(*) FILTER (WHERE gap IS NULL)
             || ' dmin=' || count(*) FILTER (WHERE dmin IS NULL) || ' magError=' || count(*) FILTER (WHERE magError IS NULL)
             || ' horizontalError=' || count(*) FILTER (WHERE horizontalError IS NULL)
             || ' magNst=' || count(*) FILTER (WHERE magNst IS NULL)
    FROM raw
    UNION ALL
    SELECT 'Q07', 'Event year differs between UTC and Europe/Paris local time',
           count(*) FILTER (WHERE year(time AT TIME ZONE 'UTC') <> year(time AT TIME ZONE 'Europe/Paris')),
           'all dates computed in UTC',
           any_value(id || ' ' || strftime(time AT TIME ZONE 'UTC', '%Y-%m-%d %H:%M UTC'))
             FILTER (WHERE year(time AT TIME ZONE 'UTC') <> year(time AT TIME ZONE 'Europe/Paris'))
    FROM raw
    UNION ALL
    SELECT 'Q08', '"place" without the standard "<d> km <dir> of <city>, <country>" pattern',
           count(*) FILTER (WHERE NOT regexp_matches(place, '^[0-9.]+ ?km [NSEW]{1,3} of .+')),
           'region parsed with Flinn-Engdahl rules', any_value(place) FILTER (WHERE NOT regexp_matches(place, '^[0-9.]+ ?km [NSEW]{1,3} of .+'))
    FROM raw
    UNION ALL
    SELECT 'Q09', 'Inconsistent region labels (synonyms, sub-areas, states, abbreviations)',
           count(*) FILTER (WHERE region <> naive_label),
           'normalised with regex rules + src/reference/region_aliases.csv',
           count(DISTINCT naive_label) || ' raw labels -> ' || count(DISTINCT region) || ' regions'
    FROM (SELECT coalesce(a.canonical, l.region_label) AS region,
                 split_part(regexp_replace(l.place, '^[0-9.]+ ?km [NSEW]{1,3} of ', ''), ', ', -1) AS naive_label
          FROM lbl l LEFT JOIN region_aliases a ON a.alias = l.region_label)
    UNION ALL
    SELECT 'Q10', 'Events not reported by the global "us" network (local ml/md scales)',
           count(*) FILTER (WHERE net <> 'us'), 'kept, flagged in column is_regional_network',
           string_agg(DISTINCT net, ' ') FILTER (WHERE net <> 'us')
    FROM raw
    UNION ALL
    SELECT 'Q11', 'Out-of-range values (depth < 0 or > 700 km, |lat| > 90, |lon| > 180)',
           count(*) FILTER (WHERE depth < 0 OR depth > 700 OR abs(latitude) > 90 OR abs(longitude) > 180),
           'would be excluded', NULL
    FROM raw
    UNION ALL
    SELECT 'Q12', 'Status not "reviewed" (automatic solutions)',
           count(*) FILTER (WHERE status <> 'reviewed'), 'would be flagged', NULL
    FROM raw
)
ORDER BY check_id;
