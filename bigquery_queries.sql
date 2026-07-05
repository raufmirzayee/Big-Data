-- ============================================================================
-- bigquery_queries.sql
-- Google BigQuery Standard SQL queries against the dataset registered via
-- Dataplex / Data Catalog over gs://mes-smart-meter-data/raw/
--
-- Assumed BigQuery table: mes_smartmeter_ds.london_smart_meters
-- Columns: series_name (STRING), timestamp (TIMESTAMP), electricity_consumption_kwh (FLOAT64)
--
-- NOTE: This can be a native BigQuery table (loaded via `bq load`) or a
-- BigLake / external table pointing directly at the GCS CSV — the SQL below
-- is identical either way.
-- ============================================================================

-- 1. Sanity check: row count and date range covered by the dataset
SELECT
    COUNT(*)                            AS total_readings,
    COUNT(DISTINCT series_name)         AS total_households,
    MIN(timestamp)                      AS earliest_reading,
    MAX(timestamp)                      AS latest_reading
FROM `mes_smartmeter_ds.london_smart_meters`;


-- 2. Daily electricity consumption (aggregated across all households)
SELECT
    DATE(timestamp)                            AS reading_date,
    SUM(electricity_consumption_kwh)           AS total_kwh
FROM `mes_smartmeter_ds.london_smart_meters`
GROUP BY reading_date
ORDER BY reading_date;


-- 3. Monthly electricity consumption (aggregated across all households)
SELECT
    DATE_TRUNC(DATE(timestamp), MONTH)          AS reading_month,
    SUM(electricity_consumption_kwh)            AS total_kwh
FROM `mes_smartmeter_ds.london_smart_meters`
GROUP BY reading_month
ORDER BY reading_month;


-- 4. Peak usage hours: average consumption by hour of day
SELECT
    EXTRACT(HOUR FROM timestamp)                AS hour_of_day,
    AVG(electricity_consumption_kwh)            AS avg_kwh
FROM `mes_smartmeter_ds.london_smart_meters`
GROUP BY hour_of_day
ORDER BY hour_of_day;


-- 5. Household comparison: top 15 households by total consumption
SELECT
    series_name,
    SUM(electricity_consumption_kwh)            AS total_kwh,
    AVG(electricity_consumption_kwh)            AS avg_kwh_per_reading,
    COUNT(*)                                     AS num_readings
FROM `mes_smartmeter_ds.london_smart_meters`
GROUP BY series_name
ORDER BY total_kwh DESC
LIMIT 15;


-- 6. Summary statistics (APPROX_QUANTILES gives an array of cut points —
--    OFFSET(n) selects the nth of 100 quantiles, i.e. the percentile)
SELECT
    COUNT(*)                                                        AS count,
    AVG(electricity_consumption_kwh)                                AS mean_kwh,
    STDDEV(electricity_consumption_kwh)                             AS stddev_kwh,
    MIN(electricity_consumption_kwh)                                AS min_kwh,
    APPROX_QUANTILES(electricity_consumption_kwh, 100)[OFFSET(25)]  AS p25_kwh,
    APPROX_QUANTILES(electricity_consumption_kwh, 100)[OFFSET(50)]  AS median_kwh,
    APPROX_QUANTILES(electricity_consumption_kwh, 100)[OFFSET(75)]  AS p75_kwh,
    MAX(electricity_consumption_kwh)                                AS max_kwh
FROM `mes_smartmeter_ds.london_smart_meters`;


-- 7. Seasonal comparison: average consumption per reading by season
--    (useful for Looker Studio seasonal-pattern visuals)
SELECT
    CASE
        WHEN EXTRACT(MONTH FROM timestamp) IN (12, 1, 2) THEN 'Winter'
        WHEN EXTRACT(MONTH FROM timestamp) IN (3, 4, 5)  THEN 'Spring'
        WHEN EXTRACT(MONTH FROM timestamp) IN (6, 7, 8)  THEN 'Summer'
        ELSE 'Autumn'
    END                                          AS season,
    AVG(electricity_consumption_kwh)             AS avg_kwh
FROM `mes_smartmeter_ds.london_smart_meters`
GROUP BY season
ORDER BY avg_kwh DESC;
