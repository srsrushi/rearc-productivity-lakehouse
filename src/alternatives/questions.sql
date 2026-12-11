-- Databricks notebook source
-- Question 1: Population statistics, 2013-2018

CREATE OR REPLACE TEMP VIEW alt_q1 AS
SELECT
    2013 AS start_year,
    2018 AS end_year,
    COUNT(*) AS year_count,
    ROUND(AVG(population), 3) AS mean_population,
    ROUND(STDDEV_POP(population), 3) AS stddev_population,
    ROUND(STDDEV_SAMP(population), 3) AS stddev_sample
FROM rearc_productivity.silver.us_population
WHERE year BETWEEN 2013 AND 2018;

-- COMMAND ----------

-- Question 2: Best year for every observed BLS series

CREATE OR REPLACE TEMP VIEW alt_q2 AS
WITH annual_totals AS (
    SELECT
        series_id,
        year,
        SUM(value) AS total_value,
        COUNT(DISTINCT period) AS quarter_count
    FROM rearc_productivity.silver.bls_observations
    WHERE period IN ('Q01', 'Q02', 'Q03', 'Q04')
    GROUP BY series_id, year
),
ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY series_id
            ORDER BY total_value DESC, year ASC
        ) AS rn
    FROM annual_totals
),
all_series AS (
    SELECT DISTINCT series_id
    FROM rearc_productivity.silver.bls_observations
)
SELECT
    a.series_id,
    s.series_title,
    r.year AS best_year,
    r.total_value,
    COALESCE(r.quarter_count, 0) AS quarter_count,
    CASE
        WHEN r.year IS NULL THEN 'NO_QUARTERLY_DATA'
        ELSE 'AVAILABLE'
    END AS result_status
FROM all_series a
LEFT JOIN rearc_productivity.silver.bls_series s
    ON a.series_id = s.series_id
LEFT JOIN ranked r
    ON a.series_id = r.series_id
    AND r.rn = 1;

-- COMMAND ----------

-- Question 3: Manufacturing hours and population

CREATE OR REPLACE TEMP VIEW alt_q3 AS
SELECT
    b.series_id,
    b.year,
    b.period,
    b.value,
    p.population
FROM rearc_productivity.silver.bls_observations b
LEFT JOIN rearc_productivity.silver.us_population p
    ON b.year = p.year
WHERE b.series_id = 'PRS30006032'
  AND b.period = 'Q01';

-- COMMAND ----------

-- SQL alternative output: Question 1

SELECT * FROM alt_q1;

-- COMMAND ----------

-- SQL alternative output: Question 2

SELECT *
FROM alt_q2
ORDER BY series_id;

-- COMMAND ----------

-- SQL alternative output: Question 3

SELECT *
FROM alt_q3
ORDER BY year;

-- COMMAND ----------

-- SQL versus PySpark parity.
-- All six difference counts must be zero.

SELECT 'Q1 SQL minus PySpark' AS validation, COUNT(*) AS differences
FROM (
    SELECT * FROM alt_q1
    EXCEPT ALL
    SELECT * FROM rearc_productivity.gold.population_statistics
)

UNION ALL

SELECT 'Q1 PySpark minus SQL', COUNT(*)
FROM (
    SELECT * FROM rearc_productivity.gold.population_statistics
    EXCEPT ALL
    SELECT * FROM alt_q1
)

UNION ALL

SELECT 'Q2 SQL minus PySpark', COUNT(*)
FROM (
    SELECT * FROM alt_q2
    EXCEPT ALL
    SELECT * FROM rearc_productivity.gold.bls_best_year
)

UNION ALL

SELECT 'Q2 PySpark minus SQL', COUNT(*)
FROM (
    SELECT * FROM rearc_productivity.gold.bls_best_year
    EXCEPT ALL
    SELECT * FROM alt_q2
)

UNION ALL

SELECT 'Q3 SQL minus PySpark', COUNT(*)
FROM (
    SELECT * FROM alt_q3
    EXCEPT ALL
    SELECT * FROM rearc_productivity.gold.manufacturing_hours_population
)

UNION ALL

SELECT 'Q3 PySpark minus SQL', COUNT(*)
FROM (
    SELECT * FROM rearc_productivity.gold.manufacturing_hours_population
    EXCEPT ALL
    SELECT * FROM alt_q3
);
