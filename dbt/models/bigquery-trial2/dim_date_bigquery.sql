WITH dates AS (
  SELECT
    day AS d
  FROM
    UNNEST(GENERATE_DATE_ARRAY('2000-01-01', '2023-01-01', INTERVAL 1 DAY)) AS day
)
SELECT
  d AS id,
  d AS full_date,
  EXTRACT(YEAR FROM d) AS year,
  EXTRACT(WEEK FROM d) AS year_week,
  EXTRACT(DAYOFYEAR FROM d) AS year_day,
  EXTRACT(YEAR FROM d) AS fiscal_year,
  EXTRACT(QUARTER FROM d) AS fiscal_qtr,
  EXTRACT(MONTH FROM d) AS month,
  FORMAT_DATE('%B', d) AS month_name,
  EXTRACT(DAYOFWEEK FROM d) AS week_day,
  FORMAT_DATE('%A', d) AS day_name,
  CASE WHEN EXTRACT(DAYOFWEEK FROM d) NOT IN (1, 7) THEN 1 ELSE 0 END AS day_is_weekday
FROM dates