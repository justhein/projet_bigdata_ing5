-- 04 - Gutenberg-Richter law: frequency-magnitude distribution and b-value.
--   log10 N(>=M) = a - b*M
--   b (Aki-Utsu maximum likelihood) = log10(e) / (mean(M) - (Mc - dM/2)),  dM = 0.1
--   sigma_b (Shi & Bolt 1982) = 2.3 * b^2 * sqrt(sum((M - mean)^2) / (n (n - 1)))
CREATE OR REPLACE TABLE scoped AS
SELECT CAST(year AS VARCHAR) AS scope, mag, mag_type FROM clean
UNION ALL SELECT '2023-2024', mag, mag_type FROM clean
UNION ALL SELECT '2023-2024 mb only', mag, mag_type FROM clean WHERE mag_type = 'mb';

-- Frequency-magnitude distribution (non-cumulative and cumulative counts per 0.1 bin)
CREATE OR REPLACE TABLE gr_fmd AS
SELECT scope, mag_bin, n,
       sum(n) OVER (PARTITION BY scope ORDER BY mag_bin DESC) AS n_cum,
       log10(sum(n) OVER (PARTITION BY scope ORDER BY mag_bin DESC)) AS log10_n_cum
FROM (SELECT scope, mag AS mag_bin, count(*) AS n FROM scoped GROUP BY ALL)
ORDER BY scope, mag_bin;

-- Magnitude of completeness: maximum curvature (mode of the FMD) + 0.2 (Woessner & Wiemer 2005)
CREATE OR REPLACE TABLE mc_maxc AS
SELECT scope, CAST(round(arg_max(mag_bin, n) + 0.2, 1) AS DOUBLE) AS mc_selected FROM gr_fmd GROUP BY scope;

-- b-value for a grid of Mc (stability analysis) - the selected Mc is flagged
CREATE OR REPLACE TABLE b_value AS
WITH grid AS (SELECT CAST(round(4.5 + 0.1 * i, 1) AS DOUBLE) AS mc FROM range(0, 8) t(i)),
     stats AS (
        SELECT s.scope, g.mc, count(*) AS n, avg(s.mag) AS mean_mag, var_samp(s.mag) AS var_mag
        FROM scoped s JOIN grid g ON s.mag >= g.mc - 1e-9
        GROUP BY ALL),
     b AS (SELECT *, log10(exp(1)) / (mean_mag - (mc - 0.05)) AS b_value FROM stats)
SELECT b.scope, b.mc, b.n, b.mean_mag, b.b_value,
       2.3 * power(b.b_value, 2) * sqrt(b.var_mag / b.n) AS b_sigma,
       log10(b.n) + b.b_value * b.mc                     AS a_value,
       abs(b.mc - mm.mc_selected) < 1e-9                 AS is_selected_mc
FROM b JOIN mc_maxc mm USING (scope)
ORDER BY scope, mc;
