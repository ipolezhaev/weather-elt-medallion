{{
  config(
    materialized='table'
  )
}}

SELECT
    city,
    -- Группируем по дням
    toStartOfDay(observation_time) as report_date,
    -- Агрегаты
    round(avg(temp), 1) as avg_temp,
    max(temp) as max_temp,
    min(temp) as min_temp,
    -- Берем самое частое состояние погоды за день
    any(weather_main) as weather_condition,
    count() as readings_count
FROM {{ ref('weather_cleaned') }}
GROUP BY 
    city, 
    report_date
