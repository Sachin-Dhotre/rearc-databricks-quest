-- ============================================================
-- GOLD LAYER
-- Rearc Data Quest
-- ============================================================


-- ============================================================
-- Q1: US Population Statistics (2013–2018)
-- ============================================================

CREATE OR REFRESH MATERIALIZED VIEW
    ${dataquest.catalog}.gold.population_statistics
(
    CONSTRAINT complete_years
    EXPECT (year_count = 6 AND record_count = 6)
    ON VIOLATION FAIL UPDATE
)
COMMENT 'US population mean and standard deviation from 2013 to 2018'
AS
SELECT
    MIN(year) AS start_year,
    MAX(year) AS end_year,
    COUNT(DISTINCT year) AS year_count,
    COUNT(*) AS record_count,
    ROUND(AVG(population), 2) AS mean_population,
    ROUND(STDDEV_POP(population), 2) AS stddev_population
FROM ${dataquest.catalog}.silver.fact_population
WHERE nation_id = '01000US'
  AND year BETWEEN 2013 AND 2018;


-- ============================================================
-- Q2: Best Year for Each BLS Series
-- ============================================================

CREATE OR REFRESH MATERIALIZED VIEW
    ${dataquest.catalog}.gold.best_year_by_series
(
    CONSTRAINT labelled_series
    EXPECT (series_id IS NOT NULL AND series_title IS NOT NULL AND TRIM(series_title) <> '')
    ON VIOLATION FAIL UPDATE
)
COMMENT 'Year with highest quarterly value sum for each BLS series'
AS

WITH yearly_totals AS (
    SELECT
        f.series_id,
        f.year,
        SUM(f.value) AS annual_sum,
        COUNT(DISTINCT f.period) AS quarter_count
    FROM ${dataquest.catalog}.silver.fact_bls_observations f
    INNER JOIN ${dataquest.catalog}.silver.dim_period p
        ON f.period = p.period
    WHERE p.is_quarterly = TRUE
    GROUP BY
        f.series_id,
        f.year
),

ranked_years AS (
    SELECT
        series_id,
        year,
        annual_sum,
        quarter_count,
        ROW_NUMBER() OVER (
            PARTITION BY series_id
            ORDER BY annual_sum DESC, year ASC
        ) AS year_rank
    FROM yearly_totals
)

SELECT
    s.series_id,
    s.series_title,
    s.sector_name,
    s.measure_name,
    s.duration_name,
    r.year AS best_year,
    r.annual_sum AS best_year_value,
    r.quarter_count,
    CASE
        WHEN r.series_id IS NULL THEN 'NO_QUARTERLY_DATA'
        WHEN r.quarter_count = 4 THEN 'COMPLETE_YEAR'
        ELSE 'PARTIAL_YEAR'
    END AS data_status
FROM ${dataquest.catalog}.silver.dim_series s
LEFT JOIN ranked_years r
    ON s.series_id = r.series_id
    AND r.year_rank = 1;


-- ============================================================
-- Q3: Manufacturing Hours Worked and US Population
-- ============================================================

CREATE OR REFRESH MATERIALIZED VIEW
    ${dataquest.catalog}.gold.manufacturing_hours_population
(
    CONSTRAINT valid_observation
    EXPECT (year IS NOT NULL AND hours_worked_pct_change IS NOT NULL)
    ON VIOLATION FAIL UPDATE
)
COMMENT 'First-quarter manufacturing hours worked percentage change with annual US population'
AS

SELECT
    f.series_id,
    s.series_title,
    f.year,
    f.period,
    f.value AS hours_worked_pct_change,
    p.population
FROM ${dataquest.catalog}.silver.fact_bls_observations f

INNER JOIN ${dataquest.catalog}.silver.dim_series s
    ON f.series_id = s.series_id

LEFT JOIN ${dataquest.catalog}.silver.fact_population p
    ON f.year = p.year
    AND p.nation_id = '01000US'

WHERE f.series_id = 'PRS30006032'
  AND f.period = 'Q01';